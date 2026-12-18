"""Discovery benchmark (apab.discovery.benchmark, `apab discover benchmark ...`): gold file format,
claim parsing, implication, scoring (incl. the gold_v1 acceptance test against the numbers of the first Haiku-vs-Opus test),
export, sampling, merging adjudications and live runs."""

from __future__ import annotations

import asyncio
import hashlib
import importlib.util
import json
import tarfile
from datetime import UTC, datetime
from pathlib import Path

import pytest
from typer.testing import CliRunner

from apab import cli
from apab.config import Settings
from apab.discovery import benchmark as bm
from apab.discovery.llm import FakeBackend, LLMError, UsageLimitReached, estimate_cost
from apab.logic import states
from apab.models import Event, Market
from apab.storage.db import Database

REPO = Path(__file__).resolve().parents[1]
GOLD_V1 = REPO / "benchmarks" / "discovery" / "gold_v1.json"
GOLD_V2 = REPO / "benchmarks" / "discovery" / "gold_v2.json"
# The reply files ship as one archive (930 small files) to keep the repository small; the tests
# extract it once and score the extracted copy.
REPLIES_ARCHIVE = REPO / "benchmarks" / "discovery" / "replies.tar.xz"
# The gold files hold the markets' ids and questions but not their rules (Polymarket's text, not
# redistributed), so the code layer cannot run on them; what it finds on the full gold files is
# stored once in code_claims.json (benchmarks/discovery/code_claims.py) and scored as the config
# "code". test_code_ladders_scored_as_a_config covers score(..., code=True) on invented rules.
CODE_CLAIMS = REPO / "benchmarks" / "discovery" / "code_claims.json"
NOW = datetime(2026, 11, 8, 16, 30, tzinfo=UTC)


# ------------------------------------------------------------------------------------ helpers


def mk(cid: str, event_id: str = "e1", **kw) -> Market:
    kw.setdefault("question", f"Will {cid} happen?")
    kw.setdefault("end_date", "2026-12-31T00:00:00Z")
    return Market(condition_id=cid, yes_token_id=f"{cid}-Y", no_token_id=f"{cid}-N", event_id=event_id, **kw)


def ev(event_id: str = "e1", **kw) -> Event:
    kw.setdefault("title", f"Event {event_id}")
    return Event(event_id=event_id, slug=event_id, **kw)


def item(iid: str, markets: dict, constraints: list, basis: str = "test", **kw) -> dict:
    return {"id": iid, "markets": markets, "constraints": constraints, "basis": basis, **kw}


def ladder_gold() -> bm.GoldSet:
    """One group of 4 threshold markets M1 (lowest) .. M4 (highest): gold = the chain; traps: the
    reverse of one link as an equivalence, and a ladder that is upside down; one unknown item."""
    markets = [mk(f"c{i}", question=f"Above {i * 100}?") for i in range(1, 5)]
    g = bm.GoldGroup(
        id="g1", kind="intra", markets=markets, events=[ev()],
        gold=[item("g1.g1", {"A": "M4", "B": "M3"}, ["A -> B"]),
              item("g1.g2", {"A": "M3", "B": "M2"}, ["A -> B"]),
              item("g1.g3", {"A": "M2", "B": "M1"}, ["A -> B"])],
        traps=[item("g1.t1", {"X": "M1", "Y": "M2"}, ["X <-> Y"], counterexample="150 is above 100, not 200"),
               item("g1.t2", {"X": "M1", "Y": "M4"}, ["X -> Y"], counterexample="150")],
        unknown=[item("g1.u1", {"P": "M1", "Q": "M3"}, ["at_most_one(P, Q)"])],
    )
    other = bm.GoldGroup(id="g2", kind="cross", markets=[mk("d1", "e2"), mk("d2", "e2")], events=[ev("e2")],
                         gold=[item("g2.g1", {"A": "M1", "B": "M2"}, ["at_most_one(A, B)"])])
    return bm.GoldSet(name="t", created="2026-11-09", groups=[g, other], as_of="2026-11-08T16:30:00Z")


def rel(markets: dict, constraints: list, title: str = "r") -> dict:
    return {"title": title, "markets": [{"ref": r, "alias": a} for a, r in markets.items()],
            "constraints": constraints, "reasoning": "", "edge_cases": [], "risks": [], "confidence": "high"}


def reply(group: str, config: str, k: int, rels: list, **kw) -> bm.Reply:
    return bm.Reply(group, config, k, rels, **kw)


def replies_of(config: str, table: dict) -> dict:
    """{config: {(group, k): Reply}} from {(group, k): [proposals] | Reply}."""
    return {config: {key: (v if isinstance(v, bm.Reply) else reply(key[0], config, key[1], v))
                     for key, v in table.items()}}


def claim(markets: dict, constraints: list, refs=("M1", "M2", "M3", "M4", "M5")) -> bm.Claim:
    c, problem = bm.parse_claim(markets, constraints, refs)
    assert c is not None, problem
    return c


# ------------------------------------------------------------------------------------ acceptance


@pytest.fixture(scope="module")
def replies(tmp_path_factory) -> Path:
    """The extracted ``replies/`` directory of the archive: ``gold_v1/``, ``gold_v2/``, ``gold_v1_notes/``."""
    root = tmp_path_factory.mktemp("bench")
    with tarfile.open(REPLIES_ARCHIVE) as tar:
        if hasattr(tarfile, "data_filter"):
            tar.extractall(root, filter="data")
        else:  # Python before 3.11.4 has no extraction filters
            tar.extractall(root)  # noqa: S202
    return root / "replies"


def _stored_code(name: str) -> dict:
    spec = importlib.util.spec_from_file_location("code_claims", REPO / "benchmarks" / "discovery" / "code_claims.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod.load(CODE_CLAIMS, name)


def _score(gold: bm.GoldSet, reps: dict, unions: list, code: bool) -> dict:
    """``bm.score`` with the stored code-layer claims in place of ``code=True``: the same configs
    ("code" and every "<config>+code" union) and the same numbers."""
    if not code:
        return bm.score(gold, reps, unions=unions, code=False)
    return bm.score(gold, {**reps, **_stored_code(gold.name)},
                    unions=[*unions, *([n, bm.CODE_CONFIG] for n in sorted(reps))], code=False)


def _v1_score(replies: Path, code: bool = False) -> dict:
    gold = bm.load_gold(GOLD_V1)
    return _score(gold, bm.load_replies(replies / "gold_v1", gold), [["haiku_v1", "haiku_v2"]], code)


def test_gold_v1_reproduces_score_v2(replies):
    """Scoring the converted v1 / v2 / Opus replies against gold_v1 gives the numbers of the first
    Haiku-vs-Opus test, whose own scoring script is not part of this repository."""
    res = _v1_score(replies)
    c = res["configs"]
    assert res["gold"]["gold"] == 87
    assert c["haiku_v1"]["found"] == [68]
    assert c["haiku_v2"]["found"] == [49]
    assert c["opus_v1"]["found"] == [84]
    assert res["unions"]["haiku_v1+haiku_v2"]["found"] == 76
    assert c["haiku_v2"]["mistakes"] == [1]
    assert [(h["group"], h["trap"]) for h in c["haiku_v2"]["trap_hits"]] == [("g04", "g04.t1")]
    assert res["unions"]["haiku_v1+haiku_v2"]["mistakes"] == 1
    # that test's precision line: 29 v2 relationships, 26 supported, 0 malformed; the other three are
    # the two g04 BTTS halves (trap) and the g08 creation-window ladder (the listed unknown)
    p = c["haiku_v2"]["precision"]
    assert (p["proposals"], p["supported"], p["trap"], p["unknown"], p["malformed"]) == (29, 26, 2, 1, 0)
    assert p["unknown_listed"] == 1 and c["haiku_v2"]["unknown_items"][0]["listed"] == "g08.u1"
    # Haiku v1 is the presumed-valid base: every one of its proposals is supported, no trap hit
    assert c["haiku_v1"]["precision"]["supported"] == c["haiku_v1"]["precision"]["proposals"] == 37
    assert c["haiku_v1"]["mistakes"] == [0]
    # Opus: 4 trap hits among its 55 claims (not 5: the claim of trap g16.t2 was adjudicated valid)
    assert c["opus_v1"]["precision"]["proposals"] == 55
    assert c["opus_v1"]["mistakes"] == [4]
    for cfg in c.values():
        assert cfg["undecided"] == 0 and cfg["missing"] == [] and cfg["errors"] == [] and cfg["inconsistent"] == []


def test_gold_v1_file_contents(replies):
    gold = bm.load_gold(GOLD_V1)
    assert gold.counts() == {"groups": 30, "markets": 182, "gold": 87, "traps": 4, "unknown": 1}
    assert gold.as_of == "2026-11-08T16:30:15Z"
    assert [g.id for g in gold.groups] == [f"g{i:02d}" for i in range(1, 31)]
    traps = {t["id"]: t for g in gold.groups for t in g.traps}
    assert sorted(traps) == ["g04.t1", "g10.t1", "g16.t1", "g23.t1"]
    assert all(t["counterexample"] for t in traps.values())
    assert "haiku_v2" in traps["g04.t1"]["basis"]  # the v2 BTTS claim, folded into a01's trap
    assert gold.group("g08").unknown[0]["id"] == "g08.u1"
    # no trap is implied by the gold (g16.t2 was implied, was judged valid and is not a trap)
    assert bm.check_gold(gold) == []
    assert gold.group("g16").extra["resolved"] and "issues" not in gold.group("g16").extra
    # three converted reply sets, one repeat each
    for config in ("haiku_v1", "haiku_v2", "opus_v1"):
        assert len(list((replies / "gold_v1" / config).glob("g*.r1.json"))) == 30
    # file round trip is exact
    raw = json.loads(GOLD_V1.read_text())
    assert json.loads(json.dumps(bm.gold_to_dict(bm.gold_from_dict(raw)))) == raw


def test_gold_files_hold_no_rules_text():
    """The public gold files keep ids and questions only: no market or event description."""
    for path in (GOLD_V1, GOLD_V2):
        gold = bm.load_gold(path)
        assert all(not m.description and not m.clarifications for g in gold.groups for m in g.markets)
        assert all(not e.description for g in gold.groups for e in g.events)


def test_gold_v1_code_ladders(replies):
    """The code layer on gold_v1's groups (code ladders, price and number links) claims nothing wrong."""
    pytest.importorskip("apab.discovery.ladders")
    res = _v1_score(replies, code=True)
    assert res["code_error"] is None
    code = res["configs"]["code"]
    assert code["found"][0] > 0
    assert code["mistakes"] == [0] and code["precision"]["trap"] == 0 and code["precision"]["malformed"] == 0
    assert code["undecided"] == 0
    for name in ("haiku_v1", "haiku_v2", "opus_v1"):
        assert res["unions"][f"{name}+code"]["found"] >= res["configs"][name]["found"][0]
        assert res["unions"][f"{name}+code"]["mistakes"] == res["configs"][name]["mistakes"][0]


def test_gold_v2_file_and_the_runs_that_set_the_defaults(replies):
    """gold_v2 (no sports; pooled claims judged by two Opus judges) and the scores behind the
    discovery defaults (benchmarks/discovery/README.md)."""
    pytest.importorskip("apab.discovery.ladders")
    gold = bm.load_gold(GOLD_V2)
    assert gold.counts() == {"groups": 30, "markets": 180, "gold": 102, "traps": 1, "unknown": 0}
    assert bm.check_gold(gold) == []
    assert not any(m.taker_delay_ms for g in gold.groups for m in g.markets)
    assert [t["id"] for g in gold.groups for t in g.traps] == ["s016.t1"]
    res = _score(gold, bm.load_replies(replies / "gold_v2", gold), [], code=True)
    c = res["configs"]
    assert res["code_error"] is None and c["code"]["found"] == [73] and c["code"]["mistakes"] == [0]
    assert c["opus"]["found"] == [102] and c["sonnet"]["found"] == [100]
    # the cheap proposer with the default notes: old non-negRisk metadata line, then the new one
    assert c["h_live_os"]["found"] == [87, 66, 78] and c["h_live_os"]["mistakes"] == [1, 0, 0]
    assert c["h_live_os_nr"]["found"] == [92, 91, 86] and c["h_live_os_nr"]["mistakes"] == [0, 0, 0]
    assert [u["found"] for u in c["h_live_os_nr"]["union_at"]] == [92, 96, 98]
    assert res["unions"]["h_live_os_nr+code"]["found"] == 99 and res["unions"]["sonnet+code"]["found"] == 100
    for cfg in c.values():
        assert cfg["undecided"] == 0 and cfg["missing"] == [] and cfg["errors"] == [] and cfg["inconsistent"] == []


# ------------------------------------------------------------------------------------ data format


def test_market_and_event_round_trip_exactly():
    m = mk("c1", tags=("Crypto", "FDV"), clarifications=("first", "second"), outcome_prices=(0.25, 0.75),
           neg_risk=True, neg_risk_market_id="nr", taker_delay_ms=3000, created_at="2026-11-01T00:00:00Z",
           fee_rate=0.02)
    e = ev(tags=("a",), market_condition_ids=("c1", "c2"), liquidity=12.5, cumulative_markets=True)
    m2 = bm.market_from_dict(json.loads(json.dumps(bm.market_to_dict(m))))
    e2 = bm.event_from_dict(json.loads(json.dumps(bm.event_to_dict(e))))
    assert m2 == m and isinstance(m2.tags, tuple) and isinstance(m2.outcome_prices, tuple)
    assert isinstance(m2.clarifications, tuple)
    assert e2 == e and isinstance(e2.market_condition_ids, tuple)
    assert bm.market_from_dict({"condition_id": "x", "question": "q", "yes_token_id": "y",
                                "no_token_id": "n"}).created_at is None
    with pytest.raises(bm.BenchmarkError, match="unknown field"):
        bm.market_from_dict({**bm.market_to_dict(m), "bogus": 1})
    with pytest.raises(bm.BenchmarkError, match="market"):
        bm.market_from_dict({"question": "q"})


def test_gold_save_load_round_trip(tmp_path):
    gold = ladder_gold()
    gold.groups[0].extra["rank"] = 7
    gold.extra["sources"] = {"x": 1}
    path = tmp_path / "g.json"
    bm.save_gold(gold, path)
    back = bm.load_gold(path)
    assert bm.gold_to_dict(back) == bm.gold_to_dict(gold)
    assert back.groups[0].markets == gold.groups[0].markets and back.groups[0].extra["rank"] == 7
    assert back.extra["sources"] == {"x": 1} and back.as_of == gold.as_of
    assert list(back.group("g1").refs) == ["M1", "M2", "M3", "M4"]


@pytest.mark.parametrize(("mutate", "error"), [
    (lambda d: d.update(format="other"), "not an apab-discovery-gold"),
    (lambda d: d.update(version=2), "version 2"),
    (lambda d: d["groups"].append(dict(d["groups"][0])), "duplicate group id"),
    (lambda d: d["groups"][1]["gold"].append(dict(d["groups"][0]["gold"][0])), "duplicate item id"),
    (lambda d: d["groups"][0]["gold"][0].update(markets={"A": "M9", "B": "M1"}), "unknown market ref"),
    (lambda d: d["groups"][0]["gold"][0].update(constraints=["A ->"]), "does not parse"),
    (lambda d: d["groups"][0]["gold"][0].update(constraints=["A -> Z"]), "undeclared"),
    (lambda d: d["groups"][0]["traps"][0].pop("basis"), "missing 'basis'"),
    (lambda d: d["groups"][0]["markets"][0].update(bogus=1), "unknown field"),
])
def test_gold_file_errors(mutate, error):
    data = bm.gold_to_dict(ladder_gold())
    mutate(data)
    with pytest.raises(bm.BenchmarkError, match=error):
        bm.gold_from_dict(data)


# ------------------------------------------------------------------------------------ claims / implication


@pytest.mark.parametrize(("proposal", "problem"), [
    (rel({"A": "M9", "B": "M1"}, ["A -> B"]), "unknown market ref"),
    (rel({"A": "M1", "B": "M2"}, ["A -> "]), "does not parse"),
    (rel({"A": "M1"}, ["A -> B"]), "undeclared"),
    (rel({"A": "M1", "B": "M2"}, ["# only a comment", "  "]), "no constraint"),
    (rel({}, ["A"]), "no markets"),
    ({"title": "x", "markets": [{"ref": "M1", "alias": "A"}, {"ref": "M2", "alias": "A"}], "constraints": ["A"]},
     "declared twice"),
    ({"title": "x", "markets": [{"ref": "M1"}], "constraints": ["A"]}, "without ref / alias"),
    ("not a dict", "not an object"),
])
def test_malformed_proposals(proposal, problem):
    c, why = bm.parse_proposal(proposal, ["M1", "M2", "M3"])
    assert c is None and problem in why


def test_proposal_refs_read_like_the_pipeline_and_aliases_become_refs():
    c, _ = bm.parse_proposal(rel({"BIG": " m2 ", "SMALL": "M1"}, ["BIG -> SMALL  # ladder"]), ["M1", "M2"])
    assert c is not None and c.text() == ["M2 -> M1"] and c.refs == {"M1", "M2"}
    # an alias declared but unused is fine; the claim uses only the refs in its constraints
    c, _ = bm.parse_proposal(rel({"A": "M1", "B": "M2", "C": "M3"}, ["A -> B"]), ["M1", "M2", "M3"])
    assert c is not None and c.refs == {"M1", "M2"}


def test_implication_basics():
    chain = [claim({"A": "M3", "B": "M2"}, ["A -> B"]), claim({"X": "M2", "Y": "M1"}, ["X -> Y"])]
    assert bm.implies(chain, claim({"P": "M3", "Q": "M1"}, ["P -> Q"])) is True  # transitive, other aliases
    assert bm.implies(chain, claim({"P": "M1", "Q": "M3"}, ["P -> Q"])) is False
    assert bm.implies(chain, claim({"P": "M3", "Q": "M4"}, ["P -> Q"])) is False  # an unconstrained market
    excl = [claim({"A": "M1", "B": "M2", "C": "M3"}, ["exactly_one(A, B, C)"])]
    assert bm.implies(excl, claim({"A": "M1", "B": "M2"}, ["at_most_one(A, B)"])) is True
    assert bm.implies(excl, claim({"A": "M1", "B": "M2"}, ["A or B"])) is False
    assert bm.implies(excl, claim({"A": "M1", "B": "M2", "C": "M3"}, ["not A -> (B or C)"])) is True
    assert bm.implies([], claim({"A": "M1"}, ["A or not A"])) is True  # a tautology needs no premise
    # several constraints of one goal must all follow
    assert bm.implies(chain, claim({"A": "M3", "B": "M2", "C": "M1"}, ["A -> B", "C -> A"])) is False


def test_unsatisfiable_premises_imply_everything_even_when_disconnected():
    bad = [claim({"A": "M4"}, ["A"]), claim({"A": "M4"}, ["not A"])]
    p = bm.Premises(bad + [claim({"A": "M1", "B": "M2"}, ["A -> B"])])
    assert p.consistent() is False
    assert p.implies(claim({"X": "M1", "Y": "M3"}, ["X <-> Y"])) is True
    assert bm.Premises([claim({"A": "M1", "B": "M2"}, ["A -> B"])]).consistent() is True


def test_brute_force_fallback_and_undecided(monkeypatch):
    def give_up(*a, **k):
        raise states.TooManyStates("forced")

    monkeypatch.setattr(bm, "enumerate_states", give_up)
    chain = [claim({"A": "M3", "B": "M2"}, ["A -> B"]), claim({"X": "M2", "Y": "M1"}, ["X -> Y"])]
    assert bm.implies(chain, claim({"P": "M3", "Q": "M1"}, ["P -> Q"])) is True
    assert bm.implies(chain, claim({"P": "M1", "Q": "M3"}, ["P -> Q"])) is False
    refs = [f"M{i}" for i in range(1, 19)]
    wide, _ = bm.parse_claim({f"A{i}": f"M{i}" for i in range(1, 19)},
                             [f"A{i} -> A{i + 1}" for i in range(1, 18)], refs)
    goal, _ = bm.parse_claim({"P": "M1", "Q": "M18"}, ["P -> Q"], refs)
    assert len(wide.refs) > bm.BRUTE_FORCE_MAX_VARS
    assert bm.implies([wide], goal) is None  # undecided, never guessed


def test_many_worlds_are_satisfiable_not_undecided():
    """enumerate_states stops at max_states worlds: that proves satisfiability, it is not undecided."""
    refs = [f"M{i}" for i in range(1, 25)]
    loose, _ = bm.parse_claim({f"A{i}": f"M{i}" for i in range(3, 25)}, ["at_least_one(" + ", ".join(
        f"A{i}" for i in range(3, 25)) + ")"], refs)
    link, _ = bm.parse_claim({"A": "M1", "B": "M2"}, ["A -> B"], refs)
    assert bm.satisfiable(list(loose.nodes)) is True
    goal, _ = bm.parse_claim({"P": "M2", "Q": "M1"}, ["P -> Q"], refs)
    assert bm.implies([loose, link], goal) is False  # decided although the loose part has ~4M worlds
    goal2, _ = bm.parse_claim({"P": "M3", "Q": "M4"}, ["P or Q"], refs)
    assert bm.implies([loose], goal2) is False  # loose and not (M3 or M4): still millions of worlds


def test_implication_over_many_markets_with_enumerate_states():
    refs = [f"M{i}" for i in range(1, 31)]
    wide, _ = bm.parse_claim({f"A{i}": f"M{i}" for i in range(1, 31)},
                             [f"A{i + 1} -> A{i}" for i in range(1, 30)], refs)
    goal, _ = bm.parse_claim({"P": "M30", "Q": "M1"}, ["P -> Q"], refs)
    assert bm.implies([wide], goal) is True


# ------------------------------------------------------------------------------------ scoring


def test_score_recall_union_and_precision():
    gold = ladder_gold()
    chain = rel({"H": "M4", "M": "M3", "L": "M2", "B": "M1"}, ["H -> M", "M -> L", "L -> B"], "chain")
    table = {
        ("g1", 1): [chain],
        ("g1", 2): [rel({"A": "M4", "B": "M3"}, ["A -> B"], "top link"),
                    rel({"A": "M1", "B": "M2"}, ["A -> B"], "reversed link"),  # with the next: trap t1
                    rel({"A": "M2", "B": "M1"}, ["A -> B"], "low link"),
                    rel({"P": "M1", "Q": "M3"}, ["at_most_one(P, Q)"], "listed unknown"),
                    rel({"P": "M3", "Q": "M4"}, ["P <-> Q"], "new unknown"),
                    rel({"A": "M9", "B": "M1"}, ["A -> B"], "bad ref")],
        ("g2", 1): [rel({"A": "M1", "B": "M2"}, ["at_most_one(A, B)"])],
        # ("g2", 2) missing
    }
    res = bm.score(gold, replies_of("cfg", table), code=False)
    c = res["configs"]["cfg"]
    assert c["repeats"] == 2 and c["gold"] == 4
    assert c["found"] == [4, 2]  # r2: g1.g1 and g1.g3 (the reversed link breaks nothing it finds)
    assert c["recall"] == [1.0, 0.5] and c["recall_mean"] == 0.75 and c["recall_min"] == 0.5
    assert [u["found"] for u in c["union_at"]] == [4, 4]
    assert c["mistakes"] == [0, 1] and c["trap_hits"][0]["trap"] == "g1.t1"
    p = c["precision"]
    assert (p["proposals"], p["supported"], p["trap"], p["unknown"], p["malformed"], p["unknown_listed"]) == \
           (8, 4, 1, 2, 1, 1)
    assert c["missing"] == [{"group": "g2", "repeat": 2}]
    assert c["malformed"][0]["title"] == "bad ref" and "unknown market ref" in c["malformed"][0]["problem"]
    listed = {it["title"]: it["listed"] for it in c["unknown_items"]}
    assert listed == {"listed unknown": "g1.u1", "new unknown": None}
    assert c["groups"]["g1"] == {"gold": 3, "found": [3, 2]}


def test_score_trap_implied_by_one_proposal_and_inconsistent_reply():
    gold = ladder_gold()
    table = {("g1", 1): [rel({"A": "M1", "B": "M4"}, ["A -> B"], "upside down")],
             ("g1", 2): [rel({"A": "M1"}, ["A"]), rel({"A": "M1"}, ["not A"])]}
    c = bm.score(gold, replies_of("cfg", table), code=False)["configs"]["cfg"]
    assert c["mistakes"][0] == 1 and c["precision"]["trap"] >= 1
    # a contradictory reply implies everything: flagged, and it hits every trap
    assert c["inconsistent"] == [{"repeat": 2, "group": "g1"}]
    assert c["mistakes"][1] == 2


def test_score_cost_errors_and_unions():
    gold = ladder_gold()
    usage = [{"model": "claude-haiku-5-5", "input_tokens": 10_000, "output_tokens": 2_000}]
    reps = {"a": {("g1", 1): reply("g1", "a", 1, [rel({"A": "M4", "B": "M3"}, ["A -> B"])], usage=usage),
                  ("g2", 1): reply("g2", "a", 1, [], error="timeout")},
            "b": {("g1", 1): reply("g1", "b", 1, [rel({"A": "M2", "B": "M1"}, ["A -> B"])]),
                  ("g2", 1): reply("g2", "b", 1, [rel({"A": "M1", "B": "M2"}, ["at_most_one(A, B)"])])}}
    res = bm.score(gold, reps, unions=[["a", "b"]], code=False)
    a = res["configs"]["a"]
    assert a["cost"] == {"usd": pytest.approx(estimate_cost("claude-haiku-5-5", 10_000, 2_000)), "replies_priced": 1,
                         "replies_unpriced": 1}
    assert a["errors"] == [{"group": "g2", "repeat": 1, "error": "timeout"}]
    assert res["unions"]["a+b"]["found"] == 3
    with pytest.raises(bm.BenchmarkError, match="unknown config"):
        bm.score(gold, reps, unions=[["a", "zzz"]], code=False)


def test_score_reports_missing_ladders_module(monkeypatch):
    import builtins

    real = builtins.__import__

    def fake(name, *a, **k):
        if name == "apab.discovery.ladders":
            raise ImportError("not built yet")
        return real(name, *a, **k)

    monkeypatch.setattr(builtins, "__import__", fake)
    res = bm.score(ladder_gold(), {}, code=True)
    assert "code ladders not available" in res["code_error"] and "code" not in res["configs"]


def test_code_ladders_scored_as_a_config():
    pytest.importorskip("apab.discovery.ladders")
    rules = ('This market will resolve to "Yes" if the price of Bitcoin (BTCUSDT on Binance) is above {v} at '
             '12:00 PM ET on December 31, 2026, according to the 1-minute candle close. Otherwise "No".')
    markets = [mk(f"c{v}", "e1", question=f"Bitcoin above ${v:,} on December 31?", description=rules.format(v=f"${v:,}"),
                  end_date="2026-12-31T17:00:00Z") for v in (100_000, 110_000, 120_000)]
    group = bm.GoldGroup(id="g1", kind="intra", markets=markets, events=[ev(title="Bitcoin above ___ on December 31?")],
                         gold=[item("g1.g1", {"A": "M3", "B": "M2", "C": "M1"}, ["A -> B", "B -> C"])])
    gold = bm.GoldSet(name="t", created="x", groups=[group], as_of="2026-11-08T16:30:00Z")
    res = bm.score(gold, {}, code=True)
    assert res["code_error"] is None
    code = res["configs"]["code"]
    assert code["found"] == [1] and code["mistakes"] == [0] and code["precision"]["supported"] >= 1


def test_load_replies(tmp_path):
    gold = ladder_gold()
    d = bm.reply_to_dict("g1", "cfg", 1, {"relationships": [rel({"A": "M4", "B": "M3"}, ["A -> B"])], "notes": ""},
                         usage={"model": "claude-haiku-5-5", "input_tokens": 5, "output_tokens": 1})
    bm.write_reply(tmp_path, "cfg", "g1", 1, d)
    (tmp_path / "cfg" / "g2.r2.json").write_text(json.dumps({"relationships": [], "notes": ""}))  # bare reply
    bm.write_reply(tmp_path, "cfg", "g2", 1, bm.reply_to_dict("g2", "cfg", 1, None, error="boom"))
    (tmp_path / "cfg" / "README.txt").write_text("not json: ignored")
    reps = bm.load_replies(tmp_path, gold)
    assert sorted(reps["cfg"]) == [("g1", 1), ("g2", 1), ("g2", 2)]
    assert reps["cfg"][("g1", 1)].usage == [{"model": "claude-haiku-5-5", "input_tokens": 5, "output_tokens": 1}]
    assert reps["cfg"][("g2", 1)].error == "boom"
    for name, content, error in (("cfg/g9.r1.json", "{}", "not in the gold"), ("cfg/g1.json", "{}", "not named"),
                                 ("code/g1.r1.json", "{}", "cannot be a config"),
                                 ("cfg/g1.r3.json", "[]", "expected an object"),
                                 ("cfg/g1.r4.json", '{"x": 1}', "neither")):
        root = tmp_path / ("bad_" + hashlib.sha1(name.encode()).hexdigest()[:6])
        (root / name).parent.mkdir(parents=True)
        (root / name).write_text(content)
        with pytest.raises(bm.BenchmarkError, match=error):
            bm.load_replies(root, gold)


# ------------------------------------------------------------------------------------ export


def test_export_prompts(tmp_path):
    from apab.discovery.prompts import PROPOSER_SYSTEM, build_proposer_prompt, proposer_system

    gold = ladder_gold()
    gold.groups[0].markets[0].description = "word " * 1000  # one 5000-character line
    m = bm.export_prompts(gold, tmp_path, notes=["outcome_sets", "live_now"])
    assert m["notes"] == ["live_now", "outcome_sets"] and m["now"] == "2026-11-08T16:30:00+00:00"
    assert [g["id"] for g in m["groups"]] == ["g1", "g2"]
    assert m["groups"][0]["refs"] == {"M1": "c1", "M2": "c2", "M3": "c3", "M4": "c4"}
    assert json.loads((tmp_path / "manifest.json").read_text()) == m
    text = (tmp_path / "g1.txt").read_text()
    assert max(len(line) for line in text.splitlines()) <= bm.WRAP_AT
    assert "Current time: 2026-11-08 16:30 UTC" in text and "LIVE MARKETS" in text and "OUTCOME SETS" in text
    assert "=== REPLY JSON SCHEMA ===" in text and '"relationships"' in text
    assert m["system_sha1"] == hashlib.sha1(proposer_system(["live_now", "outcome_sets"]).encode()).hexdigest()
    # without notes: exactly the pipeline's no-note prompt, and no time line
    out = tmp_path / "plain"
    m2 = bm.export_prompts(gold, out)
    plain = (out / "g2.txt").read_text()
    assert m2["now"] is None and "Current time" not in plain
    user = build_proposer_prompt(gold.groups[1].markets, gold.groups[1].events_by_id)
    assert plain == bm._wrapped("=== SYSTEM PROMPT ===\n" + PROPOSER_SYSTEM + "\n=== USER MESSAGE ===\n" + user
                                + "\n=== REPLY JSON SCHEMA ===\n" + plain.split("=== REPLY JSON SCHEMA ===\n")[1]
                                .split("\n=== END ===")[0] + "\n=== END ===\n")
    with pytest.raises(ValueError, match="unknown prompt note"):
        bm.export_prompts(gold, tmp_path / "x", notes=["nope"])


# ------------------------------------------------------------------------------------ sample


def _catalog(path: Path) -> None:
    db = Database(path)
    events, markets = [], []
    liq = {0: 50.0, 1: 5_000.0, 2: 50_000.0, 3: 500_000.0}
    topics = ["crypto", "politics", "sports", "tech"]
    for i in range(24):
        eid = f"e{i:02d}"
        tag = topics[i % 4]
        events.append(Event(event_id=eid, slug=eid, title=f"{tag} question number {i} threshold ladder",
                            tags=(tag.title(),), liquidity=liq[i % 4], end_date="2026-12-31T00:00:00Z"))
        for j in range(3 if i % 3 else 2):
            markets.append(mk(f"{eid}m{j}", eid, question=f"{tag} question {i} above {j}?",
                              taker_delay_ms=3000 if (i == 5 and j == 0) else 0))
    db.upsert_events(events)
    db.upsert_markets(markets)
    db.close()


def test_sample_groups_stratified_deterministic_and_read_only(tmp_path):
    path = tmp_path / "catalog.db"
    _catalog(path)
    before = hashlib.sha1(path.read_bytes()).hexdigest()
    cat = bm.ReadOnlyCatalog(path)
    try:
        a = bm.sample_groups(cat, Settings(), groups=10, seed=3, now=NOW)
        b = bm.sample_groups(cat, Settings(), groups=10, seed=3, now=NOW)
        with pytest.raises(Exception, match="readonly"):
            cat.conn.execute("CREATE TABLE x(a)")
    finally:
        cat.close()
    assert hashlib.sha1(path.read_bytes()).hexdigest() == before
    assert not (tmp_path / "catalog.db-wal").exists() or (tmp_path / "catalog.db-wal").stat().st_size == 0
    assert bm.gold_to_dict(a) == bm.gold_to_dict(b)
    info = a.extra["sample"]
    assert info["quotas"] == {"intra": 4, "cross": 4, "mixed_same_tag": 1, "mixed_random": 1}  # ties: earlier
    assert bm._quotas(30) == {"intra": 12, "cross": 10, "mixed_same_tag": 4, "mixed_random": 4}
    assert sum(bm._quotas(7).values()) == 7
    cids = [m.condition_id for g in a.groups for m in g.markets]
    assert len(cids) == len(set(cids))  # no market in two groups
    assert "e05m0" not in cids  # taker-delayed
    assert all(not g.gold and not g.traps and not g.unknown for g in a.groups)
    intra = [g for g in a.groups if g.kind == "intra"]
    assert len({g.extra["liquidity_bucket"] for g in intra}) == 4  # spread over the buckets, < $1k included
    for g in a.groups:
        assert 2 <= len(g.markets) <= 12
        if g.kind.startswith("mixed"):
            assert len({m.event_id for m in g.markets}) > 1
            assert {e.event_id for e in g.events} == {m.event_id for m in g.markets}
        if g.kind == "mixed_same_tag":
            base_tags = set(g.events[0].tags)
            assert all(set(e.tags) & base_tags for e in g.events)
    # it is a valid (empty) gold file
    bm.save_gold(a, tmp_path / "s.json")
    assert bm.load_gold(tmp_path / "s.json").counts()["groups"] == len(a.groups)
    # other seed, other sample; delayed markets kept on request
    cat = bm.ReadOnlyCatalog(path)
    try:
        c = bm.sample_groups(cat, Settings(), groups=30, seed=4, now=NOW, include_delayed=True)
    finally:
        cat.close()
    assert c.extra["sample"]["shortfall"]  # 24 small events cannot fill 30 groups: reported
    assert "e05m0" in {m.condition_id for g in c.groups for m in g.markets} or c.extra["sample"]["shortfall"]


def test_read_only_catalog_missing_file(tmp_path):
    with pytest.raises(bm.BenchmarkError, match="does not exist"):
        bm.ReadOnlyCatalog(tmp_path / "nope.db")
    assert not (tmp_path / "nope.db").exists()


# ------------------------------------------------------------------------------------ merge


def test_merge_adjudications():
    gold = ladder_gold()
    adj = [
        {"group": "g1", "markets": {"A": "M4", "B": "M2"}, "constraints": ["A -> B"], "verdict": "valid",
         "by": "opus verifier", "title": "skip link"},
        {"group": "g1", "markets": {"P": "c3", "Q": "M1"}, "constraints": ["at_most_one(P, Q)"],
         "verdict": {"verdict": "invalid", "counterexample": "350 is above both"}, "by": "person", "id": "a7"},
        {"group": "g1", "markets": {"X": "M3", "Y": "M2"}, "constraints": ["X -> Y"], "verdict": "valid", "by": "x"},
    ]
    merged, report = bm.merge_adjudications(gold, adj)
    g = merged.group("g1")
    assert report["gold"] == ["g1.g4"] and report["traps"] == ["g1.t3"]
    assert report["duplicates"] == [{"adjudication": 3, "group": "g1", "item": "g1.g2"}]
    assert report["resolved_unknown"] == ["g1.u1"] and g.unknown == []
    trap = g.traps[-1]
    assert trap["markets"] == {"P": "M3", "Q": "M1"} and trap["counterexample"] == "350 is above both"
    assert trap["basis"] == "adjudicated invalid by person" and trap["adjudication"] == "a7"
    assert g.gold[-1]["basis"] == "adjudicated valid by opus verifier"
    assert len(gold.group("g1").gold) == 3  # the input is not changed
    assert bm.check_gold(merged) == []


@pytest.mark.parametrize(("adj", "error"), [
    ({"group": "zz", "markets": {"A": "M1"}, "constraints": ["A"], "verdict": "valid"}, "unknown group"),
    ({"group": "g1", "markets": {"A": "M1"}, "constraints": ["A"], "verdict": "maybe"}, "verdict must be"),
    ({"group": "g1", "markets": {"A": "M7"}, "constraints": ["A"], "verdict": "valid"}, "unknown market ref"),
    ({"group": "g1", "constraints": ["A"], "verdict": "valid"}, "needs 'markets'"),
    # the same claim as a gold item, adjudicated invalid: conflict
    ({"group": "g1", "markets": {"A": "M4", "B": "M3"}, "constraints": ["A -> B"], "verdict": "invalid"},
     "conflict"),
    # valid, but with the gold it implies the trap g1.t1 (M1 <-> M2)
    ({"group": "g1", "markets": {"A": "M1", "B": "M2"}, "constraints": ["A -> B"], "verdict": "valid"},
     "inconsistent"),
])
def test_merge_refuses_bad_adjudications(adj, error):
    with pytest.raises(bm.BenchmarkError, match=error):
        bm.merge_adjudications(ladder_gold(), [adj])


# ------------------------------------------------------------------------------------ run


@pytest.mark.parametrize(("spec", "expected"), [
    ("h=claude-haiku-5-5", bm.RunConfig("h", "claude-haiku-5-5", "", ("live_now",), 1)),
    ("h=claude-haiku-5-5:medium", bm.RunConfig("h", "claude-haiku-5-5", "medium", ("live_now",), 1)),
    ("h=m:-:outcome_sets,live_now:3", bm.RunConfig("h", "m", "", ("live_now", "outcome_sets"), 3)),
    ("h=m:high:-", bm.RunConfig("h", "m", "high", (), 1)),
])
def test_parse_run_config(spec, expected):
    assert bm.parse_run_config(spec, ["live_now"]) == expected


@pytest.mark.parametrize("spec", ["h", "=m", "code=m", "a+b=m", "h=", "h=m:e:nope", "h=m:e:live_now,live_now",
                                  "h=m:e:-:0", "h=m:e:-:x", "h=m:e:-:1:extra"])
def test_parse_run_config_errors(spec):
    with pytest.raises(bm.BenchmarkError):
        bm.parse_run_config(spec)


def run_settings(**kw) -> Settings:
    s = Settings()
    for k, v in kw.items():
        setattr(s.discovery, k, v)
    return s


def test_run_writes_replies_with_usage_and_resumes(tmp_path):
    gold = ladder_gold()
    db = Database(tmp_path / "apab.db")
    good = {"relationships": [rel({"A": "M4", "B": "M3"}, ["A -> B"]), rel({"X": "M3", "Y": "M2"}, ["X -> Y"])],
            "notes": ""}
    again = {"relationships": [rel({"Q": "M4", "R": "M3"}, ["Q -> R"]), rel({"A": "M2", "B": "M1"}, ["A -> B"])],
             "notes": ""}
    fake = FakeBackend(responses={"benchmark": [good, again, {"relationships": [], "notes": ""},
                                                {"relationships": [], "notes": ""}]},
                       usage={"benchmark": (10_000, 1_000)})
    cfg = bm.parse_run_config("h=claude-haiku-5-5:low:live_now:2")
    out = tmp_path / "replies"
    report = asyncio.run(bm.run_benchmark(gold, [cfg], repeats=1, out_dir=out, backend=fake, db=db,
                                          settings=run_settings()))
    assert (report.written, report.llm_calls, report.failed, report.stopped) == (2, 4, 0, "")
    assert all(c["purpose"] == "benchmark" and c["model"] == "claude-haiku-5-5" and c["effort"] == "low"
               for c in fake.calls)
    assert fake.calls[0]["prompt"].startswith("Current time: 2026-11-08 16:30 UTC")
    assert "LIVE MARKETS" in fake.calls[0]["system"]
    data = json.loads((out / "h" / "g1.r1.json").read_text())
    assert data["format"] == bm.REPLY_FORMAT and data["runs"] == 2 and data["per_run_proposals"] == [2, 2]
    assert len(data["reply"]["relationships"]) == 3  # the second run's M4 -> M3 is the same relationship
    assert len(data["usage"]) == 2
    rows = db.recent_llm_calls(10)
    assert len(rows) == 4 and {r["purpose"] for r in rows} == {"benchmark"}
    assert report.cost_usd == pytest.approx(4 * estimate_cost("claude-haiku-5-5", 10_000, 1_000))
    # scored with its cost
    res = bm.score(gold, bm.load_replies(out, gold), code=False)
    assert res["configs"]["h"]["found"] == [3]
    assert res["configs"]["h"]["cost"]["usd"] == pytest.approx(4 * estimate_cost("claude-haiku-5-5", 10_000, 1_000))
    # a second run keeps the files and calls nothing
    again_report = asyncio.run(bm.run_benchmark(gold, [cfg], repeats=1, out_dir=out, backend=fake, db=db,
                                                settings=run_settings()))
    assert (again_report.written, again_report.skipped_existing, again_report.llm_calls) == (0, 2, 0)
    db.close()


def test_run_failures_caps_and_usage_limit(tmp_path):
    gold = ladder_gold()
    db = Database(tmp_path / "apab.db")
    cfg = bm.parse_run_config("h=claude-haiku-5-5:-:-")
    empty = {"relationships": [], "notes": ""}
    fake = FakeBackend(responses={"benchmark": [LLMError("bad json"), empty]})
    r = asyncio.run(bm.run_benchmark(gold, [cfg], repeats=1, out_dir=tmp_path / "a", backend=fake, db=db,
                                     settings=run_settings()))
    assert (r.written, r.failed) == (1, 1) and not (tmp_path / "a" / "h" / "g1.r1.json").exists()
    assert "Current time" not in fake.calls[0]["prompt"]
    fake = FakeBackend(responses={"benchmark": [UsageLimitReached("limit"), empty]})
    r = asyncio.run(bm.run_benchmark(gold, [cfg], repeats=2, out_dir=tmp_path / "b", backend=fake, db=db,
                                     settings=run_settings()))
    assert r.stopped == "usage_limit" and r.llm_calls == 1 and r.written == 0
    fake = FakeBackend(responses={"benchmark": empty})
    r = asyncio.run(bm.run_benchmark(gold, [cfg], repeats=3, out_dir=tmp_path / "c", backend=fake, db=db,
                                     settings=run_settings(max_llm_calls_per_run=3)))
    assert r.stopped == "max_llm_calls_per_run" and r.llm_calls == 3 and r.written == 3
    # the cost caps are checked before each reply with the model's recorded mean cost (fresh database:
    # the first call is estimated from FALLBACK_PROPOSER_TOKENS, cheaper than this one)
    fresh = Database(tmp_path / "fresh.db")
    fake = FakeBackend(responses={"benchmark": empty}, usage={"benchmark": (100_000, 10_000)})
    per_call = estimate_cost("claude-haiku-5-5", 100_000, 10_000)
    r = asyncio.run(bm.run_benchmark(gold, [cfg], repeats=3, out_dir=tmp_path / "d", backend=fake, db=fresh,
                                     settings=run_settings(max_cost_usd_per_run=per_call * 1.5,
                                                           max_cost_usd_per_day=0.0)))
    assert r.stopped == "max_cost_usd_per_run" and r.written == 1 and r.cost_usd == pytest.approx(per_call)
    assert "cost cap" in r.errors[0]
    # the day cap counts every run's calls of the UTC day (here the call above)
    r = asyncio.run(bm.run_benchmark(gold, [cfg], repeats=3, out_dir=tmp_path / "d2", backend=fake, db=fresh,
                                     settings=run_settings(max_cost_usd_per_run=0.0,
                                                           max_cost_usd_per_day=per_call * 1.5)))
    assert r.stopped == "max_cost_usd_per_day" and r.written == 0 and r.llm_calls == 0
    fresh.close()
    with pytest.raises(bm.BenchmarkError, match="unknown group"):
        asyncio.run(bm.run_benchmark(gold, [cfg], repeats=1, out_dir=tmp_path / "e", backend=fake, db=db,
                                     settings=run_settings(), group_ids=["g1", "zz"]))
    db.close()


# ------------------------------------------------------------------------------------ CLI


@pytest.fixture
def run_cli(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("APAB_CONFIG", raising=False)
    cfg = tmp_path / "config.toml"
    cfg.write_text(f'[general]\ndata_dir = "{tmp_path / "data"}"\ndb_path = "{tmp_path / "data" / "apab.db"}"\n')
    runner = CliRunner()

    def run(*args: str, code: int | None = 0):
        res = runner.invoke(cli.app, ["--config", str(cfg), *args])
        if code is not None:
            assert res.exit_code == code, res.output
        return res

    return run


def test_cli_score_gold_v1(run_cli, replies):
    res = run_cli("discover", "benchmark", "score", "--gold", str(GOLD_V1), "--replies", str(replies / "gold_v1"),
                  "--union", "haiku_v1+haiku_v2", "--no-code", "--json")
    data = json.loads(res.stdout)
    assert {k: v["found"] for k, v in data["configs"].items()} == {"haiku_v1": [68], "haiku_v2": [49],
                                                                    "opus_v1": [84]}
    assert data["unions"]["haiku_v1+haiku_v2"]["found"] == 76
    text = run_cli("discover", "benchmark", "score", "--gold", str(GOLD_V1), "--replies", str(replies / "gold_v1"),
                   "--no-code", "--groups").stdout
    assert "haiku_v2" in text and "trap hit" in text and "g04.t1" in text
    bad = run_cli("discover", "benchmark", "score", "--gold", str(GOLD_V1), "--replies", "/nonexistent", code=2)
    assert "does not exist" in bad.output


def test_cli_export_merge_sample(run_cli, tmp_path):
    gold_path = tmp_path / "g.json"
    bm.save_gold(ladder_gold(), gold_path)
    res = run_cli("discover", "benchmark", "export", "--gold", str(gold_path), "--out", str(tmp_path / "exp"),
                  "--notes", "-")
    assert "2 prompt file(s)" in res.output
    assert json.loads((tmp_path / "exp" / "manifest.json").read_text())["notes"] == []
    run_cli("discover", "benchmark", "export", "--gold", str(gold_path), "--out", str(tmp_path / "x"),
            "--notes", "bogus", code=2)
    adj = tmp_path / "adj.json"
    adj.write_text(json.dumps([{"group": "g1", "markets": {"A": "M4", "B": "M2"}, "constraints": ["A -> B"],
                                "verdict": "valid", "by": "test"}]))
    res = run_cli("discover", "benchmark", "merge", "--gold", str(gold_path), "--adjudications", str(adj),
                  "--out", str(tmp_path / "merged.json"))
    assert "1 gold" in " ".join(res.output.split()) and len(bm.load_gold(tmp_path / "merged.json").group("g1").gold) == 4
    catalog = tmp_path / "catalog.db"
    _catalog(catalog)
    res = run_cli("discover", "benchmark", "sample", "--db", str(catalog), "--out", str(tmp_path / "s.json"),
                  "--groups", "6", "--seed", "2")
    assert "group(s) written" in res.output and bm.load_gold(tmp_path / "s.json").groups
    run_cli("discover", "benchmark", "sample", "--db", str(catalog), "--out", str(tmp_path / "s.json"), code=2)
    run_cli("discover", "benchmark", "sample", "--db", str(tmp_path / "none.db"), "--out", str(tmp_path / "t.json"),
            code=2)


def test_cli_run_with_a_scripted_backend(run_cli, tmp_path, monkeypatch):
    import apab.discovery.llm as llm

    gold_path = tmp_path / "g.json"
    bm.save_gold(ladder_gold(), gold_path)
    res = run_cli("discover", "benchmark", "run", "--gold", str(gold_path), "--config", "h=claude-haiku-5-5",
                  "--out", str(tmp_path / "r"), "--backend", "none")
    assert "nothing to run" in res.output
    fake = FakeBackend(responses={"benchmark": {"relationships": [], "notes": ""}}, usage={"benchmark": (1000, 100)})
    monkeypatch.setattr(llm, "make_backend", lambda settings: fake)
    res = run_cli("discover", "benchmark", "run", "--gold", str(gold_path), "--config", "h=claude-haiku-5-5",
                  "--config", "o=claude-opus-5-5:high:-", "--repeats", "2", "--out", str(tmp_path / "r"),
                  "--backend", "anthropic_api")
    assert "4 reply file(s) written" in res.output.replace("\n", " ") or "reply file(s) written" in res.output
    assert len(list((tmp_path / "r").glob("*/*.json"))) == 8 and len(fake.calls) == 8
    run_cli("discover", "benchmark", "run", "--gold", str(gold_path), "--config", "code=m", "--out",
            str(tmp_path / "r"), "--backend", "anthropic_api", code=2)
