"""``apab discover import-seed``: a small benchmark-layout fixture -> relationships labelled
import:<name>, judged-invalid and dead atoms skipped and reported, idempotent, the import label
kept when a production pass proposes the same relationship later, and the panel's provenance
group of imported relationships. Offline: fake backends only."""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest
from typer.testing import CliRunner

from apab import cli
from apab.config import Settings
from apab.discovery.benchmark import GoldGroup, GoldSet, save_gold
from apab.discovery.llm import FakeBackend
from apab.discovery.pipeline import llm_relationship_id, run_discovery
from apab.discovery.seed import IMPORT_KEY, SeedError, import_seed, load_seed
from apab.models import Event, Market, RelationshipStatus
from apab.observe.panel import provenance_group, shape_of, stratum_key, summary_label
from apab.storage.db import LLM_FINDER, Database

LABEL = "import:test_seed"


def mk(cid, question, event, **kw):
    kw.setdefault("end_date", "2026-12-31T00:00:00Z")
    kw.setdefault("description", f"This market resolves YES if {question.lower()} Otherwise NO.")
    return Market(condition_id=cid, question=question, yes_token_id=f"{cid}y", no_token_id=f"{cid}n",
                  event_id=event, event_title=f"Event {event}", **kw)


def add(db, event_id, levels=(150, 120, 100)):
    markets = [mk(f"{event_id}{i}", f"Will {event_id} reach {lv}k by Dec 31?", event_id) for i, lv in enumerate(levels)]
    db.upsert_events([Event(event_id, event_id, f"{event_id} thresholds", liquidity=1e6,
                            market_condition_ids=tuple(m.condition_id for m in markets))])
    db.upsert_markets(markets)
    return markets


def write_seed(root: Path, markets: list[Market], lost: list[list], verdicts: dict[str, str], *,
               sample="s1", score="score_pairs.json", index_extra=None) -> None:
    """One benchmark sample: pairs/gold.json (group g001 over ``markets``), index.json, the score
    file with ``lost`` and one judge round (claims.json + out/judge_a.output)."""
    d = root / sample
    events = sorted({m.event_id for m in markets})
    save_gold(GoldSet(name=sample, created="2026-11-16", as_of="2026-11-16T00:00:00Z",
                      groups=[GoldGroup(id="g001", kind="pair", markets=markets,
                                        events=[Event(e, e, f"{e} thresholds") for e in events])]),
              d / "pairs" / "gold.json")
    index = {"g001": {"slice": "crypto", "stratum": "random", "by": {"screen": "likely"}, "event_ids": events,
                      "titles": ["A", "B"], **(index_extra or {})}}
    (d / "pairs" / "index.json").write_text(json.dumps(index))
    (d / score).write_text(json.dumps({"lost": lost, "wrong": [], "table": {}, "raw": {}, "per_group": {}}))
    claims = [{"id": f"g001.j.c{i}", "kind": "ref_only", "constraint": c} for i, c in enumerate(verdicts, 1)]
    (d / "judge_a").mkdir(parents=True)
    (d / "judge_a" / "claims.json").write_text(json.dumps({"g001": {"slice": "crypto", "titles": [], "claims": claims}}))
    (d / "out").mkdir()
    results = [{"file": "g001.txt", "verdicts": [{"id": c["id"], "verdict": v, "issues": ["minor"], "counterexample": ""}
                                                 for c, v in zip(claims, verdicts.values(), strict=True)]}]
    (d / "out" / "judge_a.output").write_text("log line\n" + json.dumps({"result": {"results": results}}))


def lost(constraint, stratum="random"):
    return ["crypto", stratum, "proposer missed", "g001", constraint, ["A", "B"]]


@pytest.fixture
def setup(tmp_path):
    db = Database(tmp_path / "apab.db")
    ms = add(db, "a")
    gone = mk("zz", "Will zz happen?", "z")  # not in the catalog
    closed = mk("a9", "Will a reach 90k by Dec 31?", "a")
    db.upsert_markets([closed])
    db.mark_market_closed("a9")
    root = tmp_path / "tune"
    markets = [*ms, gone, closed]  # refs M1..M5
    write_seed(root, markets, [lost("M1 -> M2"), lost("M2 -> M3"), lost("M1 -> M4"), lost("M1 -> M5"),
                               lost("M3 -> M1")],
               {"M1 -> M2": "valid", "M2 -> M3": "valid", "M1 -> M4": "valid", "M1 -> M5": "valid",
                "M3 -> M1": "invalid"})
    yield db, ms, root
    db.close()


def settings(**kw) -> Settings:
    s = Settings()
    s.discovery.min_event_liquidity_usd = 1e15  # intra-event groups only
    s.discovery.top_groups = 0
    s.discovery.code_ladders = s.discovery.code_price_links = s.discovery.code_number_links = False
    for k, v in kw.items():
        setattr(s.discovery, k, v)
    return s


def rid_of(ms, i, j):
    return llm_relationship_id({"X": ms[i].condition_id, "Y": ms[j].condition_id}, ["X -> Y"])


def test_judged_valid_live_atoms_become_labelled_relationships(setup):
    db, ms, root = setup
    rep = import_seed(db, settings(), root, name="test_seed")
    assert rep.atoms == 5 and rep.judged_valid == 4 and rep.not_valid == {"invalid": 1}
    assert rep.live == 2 and rep.dead == 2 and rep.dead_by_reason == {"missing": 1, "closed": 1}
    assert rep.samples["s1"] == {"atoms": 5, "live": 2, "dead": 2, "skipped_invalid": 1}
    assert any("M1 -> M4" in x for x in rep.dead_examples)
    assert rep.imported == rep.proposed == 2 and rep.by_stratum == {"likely": 2}
    rid = rid_of(ms, 0, 1)
    assert set(rep.ids) == {rid, rid_of(ms, 1, 2)}
    rel = db.get_relationship(rid)
    assert rel.status is RelationshipStatus.PROPOSED and rel.source == LABEL
    assert {rm.condition_id for rm in rel.markets} == {ms[0].condition_id, ms[1].condition_id}
    origin = rel.verification[IMPORT_KEY]["benchmark"][0]
    assert origin["sample"] == "s1" and origin["stratum"] == "likely" and origin["sample_stratum"] == "random"
    assert origin["verdict"] == "valid" and origin["claim_id"] == "g001.j.c1" and origin["constraint_refs"] == "M1 -> M2"
    assert rel.verification["rules_fingerprints"].keys() == {ms[0].condition_id, ms[1].condition_id}
    s = db.provenance_summary()[rid]
    assert s["label"] == LABEL and s["imports"] == [LABEL] and s["state"] == "proposed"


def test_a_second_import_changes_nothing_and_says_so(setup):
    db, ms, root = setup
    import_seed(db, settings(), root, name="test_seed")
    before = {r.id: r.updated_at for r in db.list_relationships()}
    rep = import_seed(db, settings(), root, name="test_seed")
    assert rep.imported == 0 and rep.already == 2 and rep.provenance_added == 0
    assert {r.id: r.updated_at for r in db.list_relationships()} == before


def test_a_dry_run_writes_nothing(setup):
    db, _, root = setup
    rep = import_seed(db, settings(), root, name="test_seed", dry_run=True)
    assert rep.imported == 2 and db.list_relationships() == []


def test_a_relationship_failing_the_checks_is_saved_rejected(tmp_path):
    db = Database(tmp_path / "apab.db")
    ms = add(db, "a")
    root = tmp_path / "tune"
    write_seed(root, ms, [lost("M1 and M2")], {"M1 and M2": "valid"})  # forces both members YES
    rep = import_seed(db, settings(), root, name="test_seed")
    assert rep.imported == 1 and rep.rejected == 1
    rel = db.get_relationship(rep.ids[0])
    assert rel.status is RelationshipStatus.REJECTED and rel.verification["checks"]["problems"]
    db.close()


def test_both_strata_are_imported_and_stored(tmp_path):
    db = Database(tmp_path / "apab.db")
    ms = add(db, "a")
    root = tmp_path / "tune"
    write_seed(root, ms, [lost("M1 -> M2", "possible")], {"M1 -> M2": "valid"},
               index_extra={"stratum": "possible", "by": {"screen": "possible"}})
    rep = import_seed(db, settings(), root, name="test_seed")
    assert rep.by_stratum == {"possible": 1}
    assert db.get_relationship(rep.ids[0]).verification[IMPORT_KEY]["benchmark"][0]["stratum"] == "possible"
    db.close()


def test_the_current_score_file_wins_and_bad_input_is_refused(tmp_path):
    root = tmp_path / "tune"
    ms = [mk("a0", "Q0", "a"), mk("a1", "Q1", "a")]
    write_seed(root, ms, [lost("M1 -> M2")], {"M1 -> M2": "valid"}, score="score_pairs_r13p.json")
    (root / "s1" / "score_pairs.json").write_text(json.dumps({"lost": []}))  # older rules: ignored
    assert [a.constraint for a in load_seed(root)] == ["M1 -> M2"]
    with pytest.raises(SeedError):
        load_seed(tmp_path / "nothing")
    db = Database(tmp_path / "x.db")
    with pytest.raises(SeedError):
        import_seed(db, settings(), root, name="bad name")
    db.close()


def _proposer(prompt):
    m = re.findall(r"### (M\d+)\n", prompt)
    return {"relationships": [{"title": "t", "markets": [{"ref": m[0], "alias": "HI"}, {"ref": m[1], "alias": "LO"}],
                               "constraints": ["HI -> LO"], "reasoning": "nested", "edge_cases": [], "risks": [],
                               "confidence": "high"}], "notes": ""}


async def test_the_import_label_is_kept_when_production_proposes_it_later(setup):
    db, ms, root = setup
    import_seed(db, settings(), root, name="test_seed")
    rid = rid_of(ms, 0, 1)
    before = db.get_relationship(rid)
    be = FakeBackend({"propose": lambda system, prompt, schema: _proposer(prompt)})
    rep = await run_discovery(db, settings(proposer_runs=2), be)
    assert rep.duplicates == 1 and len(be.calls) == 2  # the production pass proposed the same relationship
    finders = [(r["finder"], r["run_index"]) for r in db.provenance(rid)]
    assert finders[0] == (LABEL, -1) and sorted(finders[1:]) == [(LLM_FINDER, 0), (LLM_FINDER, 1)]
    s = db.provenance_summary()[rid]
    assert s["imports"] == [LABEL] and s["llm"]  # both finders kept
    after = db.get_relationship(rid)
    assert after.source == LABEL and after.updated_at == before.updated_at  # the import row itself is untouched
    # the panel keeps it in the import group, whatever the label became
    assert summary_label(db.provenance_summary(), rid, after.source) == LABEL


def test_imported_relationships_have_their_own_panel_stratum(setup):
    db, ms, root = setup
    import_seed(db, settings(), root, name="test_seed")
    summary = db.provenance_summary()
    rel = db.get_relationship(rid_of(ms, 0, 1))
    group = summary_label(summary, rel.id, rel.source)
    assert group == LABEL and provenance_group(LABEL) == LABEL
    assert stratum_key(shape_of(rel.kind, rel.source, rel.verification, len(rel.markets)), group, "10k+") == \
        f"pair|{LABEL}|10k+"
    assert summary_label(None, rel.id, rel.source) == LABEL  # from the source alone, too
    # an import found later by a proposer too stays in the import group (its label alone would not)
    mixed = {"x": {"label": "llm_2_of_4", "imports": [LABEL]}}
    assert summary_label(mixed, "x", "") == LABEL and summary_label({"x": {"label": "llm_2_of_4"}}, "x", "") == \
        "llm_2-3of4"


def test_cli_import_seed(setup, tmp_path):
    db, _, root = setup
    cfg = tmp_path / "config.toml"
    cfg.write_text(f'[general]\ndata_dir = "{tmp_path / "data"}"\ndb_path = "{db.path}"\n')
    run = lambda *a: CliRunner().invoke(cli.app, ["--config", str(cfg), "discover", "import-seed", "--from",  # noqa: E731
                                                  str(root), "--name", "test_seed", *a])
    result = run("--dry-run", "--json")
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout)["imported"] == 2 and db.list_relationships() == []
    result = run()
    assert result.exit_code == 0, result.output
    assert "imported 2" in result.output and "dead" in result.output
    result = run()
    assert "nothing changed" in result.output
