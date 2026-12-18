"""Tiered discovery (top / bulk proposer), API-equivalent costs, cost caps, the usage summary and
incremental re-analysis. Offline: FakeBackend only."""

import json
import logging
import re
import sqlite3
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest

from apab.config import Settings
from apab.discovery import llm as llm_mod
from apab.discovery.candidates import TIER_BULK, TIER_TOP, candidate_groups, tiered_candidate_groups
from apab.discovery.llm import (
    AnthropicAPIBackend,
    ClaudeCLIBackend,
    FakeBackend,
    LLMError,
    estimate_cost,
    model_prices,
)
from apab.discovery.pipeline import (
    DAY_CAP,
    PROPOSER_MODEL,
    PROPOSER_TIER,
    RUN_CAP,
    TOP_REPLY_KV,
    estimate_group_cost,
    fallback_group_cost,
    llm_usage_summary,
    recent_group_costs,
    run_discovery,
)
from apab.discovery.prompts import PROPOSAL_SCHEMA
from apab.models import Event, Market, RelationshipStatus
from apab.storage.db import Database

SONNET, HAIKU, OPUS = "claude-sonnet-5-5", "claude-haiku-5-5", "claude-opus-5-5"


@pytest.fixture
def db(tmp_path):
    d = Database(tmp_path / "tiers.db")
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
    s.discovery.min_event_liquidity_usd = 1e15  # intra-event groups only: a ranking set by liquidity
    for k, v in kw.items():
        setattr(s.discovery, k, v)
    return s


def mk(cid, question, event, **kw):
    kw.setdefault("end_date", "2026-12-31T00:00:00Z")
    kw.setdefault("description", f"This market resolves YES if {question.lower()} Otherwise NO.")
    return Market(condition_id=cid, question=question, yes_token_id=f"{cid}y", no_token_id=f"{cid}n",
                  event_id=event, event_title=f"Event {event}", **kw)


def ladder_markets(event, asset, levels=(150, 120)):
    # condition ids sort from the highest threshold down: M1 -> M2 -> ... is the right implication
    return [mk(f"{event}{i}", f"Will {asset} reach {lv}k by Dec 31?", event) for i, lv in enumerate(levels)]


def add(db, event_id, markets, liquidity):
    db.upsert_events([Event(event_id, event_id, f"{event_id} thresholds", liquidity=liquidity,
                            market_condition_ids=tuple(m.condition_id for m in markets))])
    db.upsert_markets(markets)


@pytest.fixture
def three(db):
    """Three one-event groups ranked a (most liquid) > b > c."""
    add(db, "a", ladder_markets("a", "Bitcoin"), 1e7)
    add(db, "b", ladder_markets("b", "Ethereum"), 1e5)
    add(db, "c", ladder_markets("c", "Solana"), 1e3)
    return db


def refs(prompt):
    return re.findall(r"### (M\d+)\n", prompt)


def implication(system, prompt, schema):
    """Proposes "HI -> LO" over the group's first two markets."""
    m = refs(prompt)
    return {"relationships": [{
        "title": "higher implies lower", "markets": [{"ref": m[0], "alias": "HI"}, {"ref": m[1], "alias": "LO"}],
        "constraints": ["HI -> LO"], "reasoning": "nested thresholds", "edge_cases": [], "risks": [],
        "confidence": "high"}], "notes": ""}


def nothing(system, prompt, schema):
    return {"relationships": [], "notes": ""}


def verdict(v="valid"):
    return {"verdict": v, "counterexample": "" if v == "valid" else "a world", "issues": [],
            "suggested_constraints": [], "confidence": "high", "failure_category": "none" if v == "valid" else "other"}


def rows(db):
    return [dict(r) for r in db.conn.execute("SELECT * FROM llm_calls ORDER BY id")]


# ====================================================================== tiers


async def test_top_groups_get_the_top_proposer_and_the_rest_the_bulk_proposer(three):
    be = FakeBackend({"propose": implication, "verify": [verdict()] * 6})
    rep = await run_discovery(three, settings(top_groups=1), be)
    proposer_calls = [c for c in be.calls if c["purpose"].startswith("propose")]
    assert [(c["purpose"], c["model"], c["effort"]) for c in proposer_calls] == [
        ("propose:top", SONNET, "high"), ("propose:bulk", HAIKU, "medium"), ("propose:bulk", HAIKU, "medium")]
    assert ["Bitcoin" in c["prompt"] for c in proposer_calls] == [True, False, False]  # best first
    assert all(c["schema"] is PROPOSAL_SCHEMA for c in proposer_calls)  # same schema for both tiers
    # verifiers unchanged: verifier_model for every proposal, whatever its tier
    assert {c["model"] for c in be.calls if c["purpose"] == "verify"} == {OPUS}
    assert rep.groups_by_tier == {TIER_TOP: 1, TIER_BULK: 2} and rep.verified == 3
    by_asset = {r.markets[0].condition_id[0]: r for r in three.list_relationships()}
    assert (by_asset["a"].verification[PROPOSER_TIER], by_asset["a"].verification[PROPOSER_MODEL]) == (TIER_TOP, SONNET)
    assert (by_asset["c"].verification[PROPOSER_TIER], by_asset["c"].verification[PROPOSER_MODEL]) == (TIER_BULK, HAIKU)
    assert by_asset["c"].source == f"llm:{HAIKU}"
    assert [r["purpose"] for r in rows(three)] == ["propose:top", "verify", "verify", "propose:bulk", "verify",
                                                   "verify", "propose:bulk", "verify", "verify"]


async def test_tiers_rank_seen_groups_too(three):
    best = candidate_groups(three, settings(), limit=1)[0]
    three.mark_seen(best.key, "analysed earlier")
    groups = tiered_candidate_groups(three, settings(top_groups=1), limit=10)
    # "b" is now the best UNSEEN group, but the second best of the catalog: bulk, not promoted
    assert [(g.rank, g.tier) for g in groups] == [(2, TIER_BULK), (3, TIER_BULK)]
    assert [(g.rank, g.tier) for g in tiered_candidate_groups(three, settings(top_groups=2), limit=10)] == [
        (2, TIER_TOP), (3, TIER_BULK)]
    assert {g.tier for g in tiered_candidate_groups(three, settings(top_groups=0), limit=10)} == {TIER_BULK}


async def test_bulk_effort_can_be_left_out(three):
    be = FakeBackend({"propose": nothing})
    await run_discovery(three, settings(top_groups=0, bulk_proposer_effort=""), be)
    assert {(c["model"], c["effort"]) for c in be.calls} == {(HAIKU, "")}
    cli = ClaudeCLIBackend(runner=lambda *a: None)
    cmd = cli.build_command(system="s", model=HAIKU, effort="medium", schema=PROPOSAL_SCHEMA)
    assert cmd[cmd.index("--model") + 1] == HAIKU and cmd[cmd.index("--effort") + 1] == "medium"
    assert "--effort" not in cli.build_command(system="s", model=HAIKU, effort="", schema=PROPOSAL_SCHEMA)


async def test_bulk_reply_is_validated_like_the_top_one_and_the_group_retried(three):
    bad = {"relationships": [{"title": "missing fields"}], "notes": ""}
    be = FakeBackend({"propose:top": [nothing(0, 0, 0)], "propose:bulk": [bad, bad]})
    rep = await run_discovery(three, settings(top_groups=1), be)
    assert rep.groups_by_tier == {TIER_TOP: 1, TIER_BULK: 2} and rep.proposed == 0
    assert len(rep.errors) == 2 and all("does not match schema" in e for e in rep.errors)
    assert [(r["purpose"], r["ok"]) for r in rows(three)] == [("propose:top", 1), ("propose:bulk", 0),
                                                              ("propose:bulk", 0)]
    be2 = FakeBackend({"propose": nothing})
    rep2 = await run_discovery(three, settings(top_groups=1), be2)  # not marked seen: retried, same tier
    assert rep2.groups_by_tier == {TIER_BULK: 2} and {c["model"] for c in be2.calls} == {HAIKU}


# ====================================================================== incremental


async def test_second_run_on_an_unchanged_catalog_proposes_nothing(three):
    await run_discovery(three, settings(top_groups=1), FakeBackend({"propose": nothing}))
    be = FakeBackend({"propose": nothing})
    rep = await run_discovery(three, settings(top_groups=1), be)
    assert rep.groups_examined == 0 and be.calls == [] and rep.cost_usd == 0


async def test_changed_groups_are_proposed_again_by_their_tiers_model(three):
    await run_discovery(three, settings(top_groups=1), FakeBackend({"propose": nothing}))
    # rules text of a bulk-tier market changed
    (m,) = [x for x in three.markets_for_event("c") if x.condition_id == "c1"]
    three.upsert_markets([replace(m, description=m.description + " Source: Coinbase.")])
    be = FakeBackend({"propose": nothing})
    rep = await run_discovery(three, settings(top_groups=1), be)
    assert rep.groups_by_tier == {TIER_BULK: 1} and [(c["purpose"], c["model"]) for c in be.calls] == [
        ("propose:bulk", HAIKU)] and "Solana" in be.calls[0]["prompt"]
    # a member added to the top-tier event
    add(three, "a", [*three.markets_for_event("a"), *ladder_markets("a", "Bitcoin", (150, 120, 100))[2:]], 1e7)
    be = FakeBackend({"propose": nothing})
    rep = await run_discovery(three, settings(top_groups=1), be)
    assert [(c["purpose"], c["model"]) for c in be.calls] == [("propose:top", SONNET)]
    assert "100k" in be.calls[0]["prompt"]
    assert (await run_discovery(three, settings(top_groups=1), FakeBackend())).groups_examined == 0


# ====================================================================== costs


async def test_every_call_records_its_api_equivalent_cost(three):
    be = FakeBackend({"propose": implication, "verify": [verdict(), verdict("invalid")] * 3},
                     usage={"propose": (10_000, 2_000), "verify": (5_000, 1_000)})
    rep = await run_discovery(three, settings(top_groups=1), be)
    top = estimate_cost(SONNET, 10_000, 2_000)
    bulk = estimate_cost(HAIKU, 10_000, 2_000)
    verify = estimate_cost(OPUS, 5_000, 1_000)
    assert top == pytest.approx(0.04) and bulk == pytest.approx(0.002) and verify == pytest.approx(0.04)
    got = [(r["purpose"], r["cost_usd"], r["api_cost_usd"]) for r in rows(three)]
    assert got == [("propose:top", 0.0, pytest.approx(top)), ("verify", 0.0, pytest.approx(verify)),
                   ("verify", 0.0, pytest.approx(verify)), ("propose:bulk", 0.0, pytest.approx(bulk)),
                   ("verify", 0.0, pytest.approx(verify)), ("verify", 0.0, pytest.approx(verify)),
                   ("propose:bulk", 0.0, pytest.approx(bulk)), ("verify", 0.0, pytest.approx(verify)),
                   ("verify", 0.0, pytest.approx(verify))]  # billed 0 (not an API backend), priced anyway
    assert rep.cost_usd == pytest.approx(top + 2 * bulk + 6 * verify)
    assert rep.cost_by_tier == {TIER_TOP: pytest.approx(top + 2 * verify), TIER_BULK: pytest.approx(2 * bulk + 4 * verify)}
    assert rep.day_cost_usd == pytest.approx(rep.cost_usd) and rep.cost_cap == ""
    # the recent group costs per tier feed the next estimates
    assert recent_group_costs(three) == {TIER_TOP: [pytest.approx(top + 2 * verify)],
                                         TIER_BULK: [pytest.approx(bulk + 2 * verify)] * 2}
    assert estimate_group_cost(three, settings(), TIER_BULK) == pytest.approx(bulk + 2 * verify)


def test_unknown_models_cost_the_most_expensive_known_price_and_warn_once(caplog, monkeypatch):
    monkeypatch.setattr(llm_mod, "_unpriced_warned", set())
    worst = (max(p[0] for p in llm_mod.MODEL_PRICES.values()), max(p[1] for p in llm_mod.MODEL_PRICES.values()))
    with caplog.at_level(logging.WARNING, logger="apab.discovery.llm"):
        assert model_prices("claude-mystery-9") == worst
        assert model_prices("claude-mystery-9") == worst
        assert estimate_cost("sonnet", 1_000_000, 0) == worst[0]  # an alias is not a known price either
    assert sum("claude-mystery-9" in r.getMessage() for r in caplog.records) == 1
    # option and snapshot suffixes keep the model's own price
    assert model_prices("claude-sonnet-5-5[1m]") == model_prices(SONNET) == (2.0, 10.0)
    assert model_prices("claude-haiku-5-5-20261001") == (0.10, 0.50)


def test_fallback_estimates_are_conservative_constants_per_model():
    s = settings()
    top, bulk = fallback_group_cost(s, TIER_TOP), fallback_group_cost(s, TIER_BULK)
    verify = 4 * estimate_cost(OPUS, 15_000, 8_000)  # 2 proposals x 2 verifiers
    assert top == pytest.approx(estimate_cost(SONNET, 30_000, 12_000) + verify)
    assert bulk == pytest.approx(estimate_cost(HAIKU, 30_000, 12_000) + verify) and bulk < top


def test_recent_group_costs_attribute_verifier_calls_to_the_group_before_them(db):
    for purpose, ok, usd in [("verify", 1, 9.0),  # the window starts mid-group: no tier, ignored
                             ("propose:top", 1, 1.0), ("verify", 1, 0.5), ("verify", 0, 0.0),
                             ("propose:bulk", 0, 0.0), ("verify", 1, 7.0),  # failed proposer: no sample
                             ("propose:bulk", 1, 0.1), ("verify", 1, 0.2),
                             ("compare:bulk", 1, 3.0), ("verify", 1, 5.0),  # compare calls end a group
                             ("propose", 1, 4.0), ("propose:bulk", 1, 0.3)]:
        db.record_llm_call("fake", HAIKU, purpose, ok=bool(ok), api_cost_usd=usd)
    assert recent_group_costs(db) == {TIER_TOP: [1.5], TIER_BULK: [pytest.approx(0.3), 0.3]}
    db.record_llm_call("fake", OPUS, "propose:top", 1_000_000, 0, ok=True)  # legacy row: priced from tokens
    assert recent_group_costs(db)[TIER_TOP] == [1.5, 4.0]


# ====================================================================== caps


async def test_run_cap_stops_before_a_group_that_could_pass_it(three):
    be = FakeBackend({"propose": nothing}, usage={"propose": (1_000_000, 100_000)})  # 3.00 USD on Sonnet
    rep = await run_discovery(three, settings(top_groups=3, max_cost_usd_per_run=4.0), be)
    # the first group's estimate is the fallback (~1.06 USD); the second's the first's cost (3.00)
    assert rep.groups_examined == 1 and len(be.calls) == 1 and rep.cost_usd == pytest.approx(3.0)
    assert rep.cost_cap == RUN_CAP and any("max_cost_usd_per_run 4.00 USD" in e for e in rep.errors)
    assert len(tiered_candidate_groups(three, settings(top_groups=3), limit=10)) == 2  # waiting for a later run


async def test_day_cap_counts_every_run_of_the_utc_day(three):
    yesterday = (datetime.now(UTC) - timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    three.record_llm_call("claude_cli", OPUS, "verify", api_cost_usd=100.0, ts=yesterday)  # not today's
    three.record_llm_call("claude_cli", OPUS, "verify", 4_875_000, 0, 0.0)  # today, before the column: 19.50
    be = FakeBackend({"propose": nothing})
    rep = await run_discovery(three, settings(max_cost_usd_per_day=20.0), be)
    assert rep.groups_examined == 0 and be.calls == [] and rep.cost_cap == DAY_CAP
    assert any("max_cost_usd_per_day 20.00 USD: today (UTC, all runs) 19.5000" in e for e in rep.errors)
    three.record_llm_call("claude_cli", OPUS, "verify", api_cost_usd=0.5)  # the day's cap is used up
    rep = await run_discovery(three, settings(max_cost_usd_per_day=20.0), be)
    assert rep.cost_cap == DAY_CAP and rep.errors == [
        "cost cap: max_cost_usd_per_day 20.00 USD reached: today (UTC, all runs) 20.0000 USD (API-equivalent); "
        "no group analysed"] and rep.day_cost_usd == pytest.approx(20.0)
    rep = await run_discovery(three, settings(max_cost_usd_per_day=0.0, max_cost_usd_per_run=0.0), be)
    assert rep.groups_examined == 3 and rep.cost_cap == ""  # 0 = no cap


async def test_no_call_once_a_cap_is_reached_mid_group(db):
    add(db, "a", ladder_markets("a", "Bitcoin", (150, 120, 100)), 1e7)

    def three_proposals(system, prompt, schema):
        m = refs(prompt)
        rel = implication(system, prompt, schema)["relationships"][0]
        pairs = [(m[0], m[1]), (m[1], m[2]), (m[0], m[2])]
        return {"relationships": [{**rel, "markets": [{"ref": hi, "alias": "HI"}, {"ref": lo, "alias": "LO"}]}
                                  for hi, lo in pairs], "notes": ""}

    be = FakeBackend({"propose": three_proposals, "verify": [verdict()] * 6}, usage={"verify": (1_000_000, 0)})
    rep = await run_discovery(db, settings(max_cost_usd_per_run=5.0), be)
    # 4.00 USD per verifier call: the second one passes the cap, the third is never made
    assert [c["purpose"] for c in be.calls] == ["propose:top", "verify", "verify"]
    assert rep.cost_usd == pytest.approx(8.0) and rep.cost_cap == RUN_CAP and rep.verified == 1
    assert any("max_cost_usd_per_run 5.00 USD reached" in e for e in rep.errors)
    assert len(tiered_candidate_groups(db, settings(), limit=5)) == 1  # not marked seen: retried later


async def test_call_budget_stays_a_backstop(three):
    be = FakeBackend({"propose": nothing})
    rep = await run_discovery(three, settings(max_llm_calls_per_run=4, max_cost_usd_per_run=0.0), be)
    assert rep.groups_examined == 2 and rep.budget_exhausted and rep.cost_cap == ""


# ====================================================================== storage and summary


def test_old_llm_calls_tables_get_the_api_cost_column(tmp_path):
    path = tmp_path / "old.db"
    con = sqlite3.connect(path)
    con.execute("CREATE TABLE llm_calls (id INTEGER PRIMARY KEY AUTOINCREMENT, ts TEXT NOT NULL, backend TEXT NOT "
                "NULL, model TEXT NOT NULL, purpose TEXT NOT NULL, input_tokens INTEGER NOT NULL DEFAULT 0, "
                "output_tokens INTEGER NOT NULL DEFAULT 0, cost_usd REAL NOT NULL DEFAULT 0, ok INTEGER NOT NULL, "
                "error TEXT)")
    con.execute("INSERT INTO llm_calls(ts, backend, model, purpose, input_tokens, output_tokens, cost_usd, ok) "
                "VALUES ('2026-01-01T00:00:00.000000Z', 'claude_cli', 'claude-opus-5-5', 'propose', 1000000, 0, 0, 1)")
    con.commit()
    con.close()
    db = Database(path)
    try:
        (row,) = rows(db)
        assert row["api_cost_usd"] is None  # unknown: priced from its tokens when read
        db.record_llm_call("claude_cli", HAIKU, "propose:bulk", 1000, 100, api_cost_usd=0.5)
        total = llm_usage_summary(db)["total"]
        assert total["api_cost_usd"] == pytest.approx(4.0 + 0.5) and total["calls"] == 2
    finally:
        db.close()
    Database(path).close()  # opening an upgraded database again is a no-op


def test_llm_usage_summary_by_purpose_tier_and_model(db):
    now = datetime(2026, 11, 8, 15, tzinfo=UTC)
    now_ms = int(now.timestamp() * 1000)
    db.record_llm_call("claude_cli", SONNET, "propose:top", 1000, 100, api_cost_usd=0.003,
                       ts="2026-11-08T01:00:00.000000Z")
    db.record_llm_call("claude_cli", HAIKU, "propose:bulk", 2000, 200, api_cost_usd=0.0003,
                       ts="2026-11-08T02:00:00.000000Z")
    db.record_llm_call("claude_cli", OPUS, "verify", 0, 0, ok=False, error="x", api_cost_usd=0.0,
                       ts="2026-11-08T03:00:00.000000Z")
    db.record_llm_call("anthropic_api", OPUS, "verify", 1000, 0, 0.004, api_cost_usd=0.004,
                       ts="2026-11-07T23:59:59.999999Z")  # yesterday
    s = llm_usage_summary(db, now_ms)
    assert s["today"]["since"] == "2026-11-08T00:00:00.000000Z" and s["total"]["since"] is None
    assert [(r["purpose"], r["tier"], r["model"], r["calls"], r["failures"]) for r in s["today"]["rows"]] == [
        ("propose", "bulk", HAIKU, 1, 0), ("propose", "top", SONNET, 1, 0), ("verify", "", OPUS, 1, 1)]
    assert (s["today"]["calls"], s["today"]["input_tokens"], s["today"]["output_tokens"]) == (3, 3000, 300)
    assert s["today"]["api_cost_usd"] == pytest.approx(0.0033) and s["today"]["cost_usd"] == 0.0
    assert s["total"]["calls"] == 4 and s["total"]["api_cost_usd"] == pytest.approx(0.0073)
    assert s["total"]["cost_usd"] == pytest.approx(0.004)  # billed: the API call only


# ====================================================================== backends


class _Stream:
    def __init__(self, message):
        self.message = message

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def get_final_message(self):
        return self.message


class _Messages:
    def __init__(self, message):
        self.message, self.kwargs = message, None

    def stream(self, **kwargs):
        self.kwargs = kwargs
        return _Stream(self.message)


VALID = {"verdict": "valid", "issues": []}
SCHEMA = {"type": "object", "properties": {"verdict": {"type": "string"}, "issues": {"type": "array"}},
          "required": ["verdict", "issues"]}


async def test_api_backend_haiku_has_no_fallbacks_and_effort_is_optional():
    usage = SimpleNamespace(input_tokens=1000, cache_read_input_tokens=0, cache_creation_input_tokens=0,
                            output_tokens=200)
    msgs = _Messages(SimpleNamespace(content=[SimpleNamespace(type="text", text=json.dumps(VALID))],
                                     stop_reason="end_turn", usage=usage, model=HAIKU, stop_details=None))
    client = SimpleNamespace(beta=SimpleNamespace(messages=msgs))
    res = await AnthropicAPIBackend(client=client).complete_json(
        system="s", prompt="p", schema=SCHEMA, model=HAIKU, effort="medium", purpose="propose:bulk")
    assert "fallbacks" not in msgs.kwargs and "betas" not in msgs.kwargs  # Haiku 5.5 has no server-side fallback
    assert msgs.kwargs["output_config"]["effort"] == "medium" and msgs.kwargs["model"] == HAIKU
    assert res.cost_usd == pytest.approx(estimate_cost(HAIKU, 1000, 200))
    await AnthropicAPIBackend(client=client).complete_json(
        system="s", prompt="p", schema=SCHEMA, model=HAIKU, effort="", purpose="propose:bulk")
    assert "effort" not in msgs.kwargs["output_config"] and "format" in msgs.kwargs["output_config"]


@pytest.mark.parametrize(("model_usage", "served"), [
    ({"claude-haiku-5-5": {"inputTokens": 10}, "claude-sonnet-5-5": {"inputTokens": 9000}}, SONNET),  # requested
    ({"claude-haiku-5-5": {"inputTokens": 10}, "claude-opus-5-5": {"outputTokens": 900}}, OPUS),  # most tokens
    ({"claude-haiku-5-5": {"inputTokens": 10}}, HAIKU),
    ({}, SONNET),
])
async def test_cli_backend_prices_the_model_that_answered(model_usage, served):
    payload = {"type": "result", "subtype": "success", "is_error": False, "result": json.dumps(VALID),
               "usage": {"input_tokens": 100, "output_tokens": 10}, "modelUsage": model_usage}

    async def runner(cmd, stdin_text, env):
        return 0, json.dumps(payload), ""

    res = await ClaudeCLIBackend(runner=runner).complete_json(
        system="s", prompt="p", schema=SCHEMA, model=SONNET, effort="high", purpose="propose:top")
    assert res.model == served and res.cost_usd == 0.0


async def test_fake_backend_tier_purposes_fall_back_to_their_base():
    fb = FakeBackend({"propose": [{"a": 1}], "verify:x": [{"b": 2}]}, usage={"propose": (5, 6)})
    res = await fb.complete_json(system="s", prompt="p", schema={"type": "object"}, model="m", effort="",
                                 purpose="propose:bulk")
    assert res.data == {"a": 1} and (res.input_tokens, res.output_tokens) == (5, 6)
    with pytest.raises(LLMError, match="no response"):
        await fb.complete_json(system="s", prompt="p", schema={}, model="m", effort="", purpose="verify")


async def test_top_reply_is_recorded_for_top_tier_groups_only(three):
    await run_discovery(three, settings(top_groups=1), FakeBackend({"propose": implication, "verify": [verdict()] * 6}))
    recorded = [r["key"] for r in three.conn.execute("SELECT key FROM kv WHERE key LIKE ?", (TOP_REPLY_KV + "%",))]
    assert len(recorded) == 1
    (top_rel,) = [r for r in three.list_relationships() if r.verification[PROPOSER_TIER] == TIER_TOP]
    assert recorded[0] == TOP_REPLY_KV + top_rel.verification["group_key"]
    assert top_rel.status is RelationshipStatus.VERIFIED


async def test_a_call_without_token_counts_is_priced_at_the_conservative_constant(three):
    class Blind(FakeBackend):
        async def complete_json(self, **kw):
            res = await super().complete_json(**kw)
            res.usage_known = False
            return res

    rep = await run_discovery(three, settings(top_groups=1), Blind({"propose": nothing}))
    assert rep.cost_usd == pytest.approx(estimate_cost(SONNET, 30_000, 12_000) + 2 * estimate_cost(HAIKU, 30_000, 12_000))
    # the CLI backend says so when its JSON carries no token counts
    for usage, known in (({"input_tokens": 5, "output_tokens": 1}, True), (None, False), ({"other": 1}, False)):
        payload = {"type": "result", "subtype": "success", "is_error": False, "result": json.dumps(VALID)}
        if usage is not None:
            payload["usage"] = usage

        async def runner(cmd, stdin_text, env, payload=payload):
            return 0, json.dumps(payload), ""

        res = await ClaudeCLIBackend(runner=runner).complete_json(
            system="s", prompt="p", schema=SCHEMA, model=HAIKU, effort="", purpose="propose:bulk")
        assert res.usage_known is known
