"""Merge a fork's Opus pass into a run-2 catalog, the run-2 labels (discovery.wide_models),
the local refresh of the fork and `discover llm --strength`. Offline: fake backends only."""

from __future__ import annotations

import asyncio
import json
import os
import sqlite3
from pathlib import Path

import pytest

import apab.discovery.pipeline as pipeline
from apab.config import DiscoverySettings, Settings
from apab.discovery.candidates import pair_strength, ranked_candidate_groups
from apab.discovery.catalog import ClarificationRefresh
from apab.discovery.fork import FORK_KV, ForkError, fork_catalog, refresh_fork, strength_keys
from apab.discovery.llm import FakeBackend
from apab.discovery.merge import (
    MERGE_KEY,
    SKIP_CLOSED_MEMBER,
    MergeError,
    compare_logic,
    merge_fork,
    merge_key,
    report_lines,
)
from apab.discovery.pipeline import run_discovery
from apab.discovery.plan import discovery_plan
from apab.models import Event, Market, Relationship, RelationshipKind, RelationshipMarket, RelationshipStatus
from apab.observe.panel import (
    PROVENANCE_GROUPS,
    WIDE_ONLY_GROUP,
    provenance_group,
    stratum_key,
    summary_label,
)
from apab.observe.universe import panel_frame
from apab.observe.universe import provenance_summary as universe_summary
from apab.observe.verify_requests import sample_group
from apab.observe.verify_study import provenance_of_stratum
from apab.storage.db import LLM_FINDER, SCREEN_CALL_PREFIX, Database, is_wide_model, provenance_label

HAIKU = "claude-haiku-5-5"
OPUS = "claude-opus-5-5"
NOW_MS = 1_800_000_000_000


# ------------------------------------------------------------------------------ catalogs


def mk(cid, question, event, *, closed=False):
    return Market(condition_id=cid, question=question, yes_token_id=f"{cid}y", no_token_id=f"{cid}n",
                  event_id=event, event_title=f"Event {event}", end_date="2026-12-31T00:00:00Z", closed=closed,
                  active=not closed, description=f"This market resolves YES if {question.lower()} Otherwise NO.")


def add(db, event_id, levels=(150, 120, 100)):
    markets = [mk(f"{event_id}{i}", f"Will {event_id} reach {lv}k by Dec 31?", event_id) for i, lv in enumerate(levels)]
    db.upsert_events([Event(event_id, event_id, f"{event_id} thresholds", liquidity=10.0,
                            market_condition_ids=tuple(m.condition_id for m in markets))])
    db.upsert_markets(markets)
    return markets


def refs(prompt):
    import re

    return re.findall(r"### (M\d+)\n", prompt)


def proposer(*links):
    def respond(system, prompt, schema):
        m = refs(prompt)
        return {"relationships": [{"title": "HI implies LO", "markets": [{"ref": m[hi], "alias": "HI"},
                                                                         {"ref": m[lo], "alias": "LO"}],
                                   "constraints": ["HI -> LO"], "reasoning": "nested", "edge_cases": [], "risks": [],
                                   "confidence": "high"} for hi, lo in links], "notes": ""}
    return respond


def _no_code(s: Settings) -> Settings:
    s.discovery.code_ladders = s.discovery.code_price_links = s.discovery.code_number_links = False
    return s


def settings(profile="likely_x4", **kw) -> Settings:
    s = _no_code(Settings(discovery=DiscoverySettings(profile=profile)))
    for k, v in kw.items():
        setattr(s.discovery, k, v)
    return s


PAIRS = [("a1", "a2", "likely"), ("b1", "b2", "likely"), ("d1", "d2", "possible"), ("e1", "e2", "possible")]


def catalog(db, pairs=PAIRS):
    for a, b, strength in pairs:
        add(db, a)
        add(db, b)
        db.add_screen_pair(a, b, strength)
    db.mark_events_screened([e for a, b, _ in pairs for e in (a, b)])
    db.mark_seen(SCREEN_CALL_PREFIX + "abc", "{}")


def copy_db(src: Path, dst: Path) -> None:
    dst.parent.mkdir(parents=True, exist_ok=True)
    a, b = sqlite3.connect(src), sqlite3.connect(dst)
    a.backup(b)
    a.close()
    b.close()


def digest(path: Path) -> bytes:
    return b"".join(p.read_bytes() for p in (path, Path(f"{path}-wal")) if p.exists())


@pytest.fixture
def world(tmp_path):
    """Run 1's catalog (Haiku x4 on the likely pairs), its fork with an Opus x1 pass over every
    pair group, and run 2's copy of run 1's catalog (one more Haiku event after the fork)."""
    run = tmp_path / "run" / "apab.db"
    db = Database(run)
    catalog(db)
    asyncio.run(run_discovery(db, settings(), FakeBackend({"propose": proposer((0, 1))})))
    db.close()
    fork = tmp_path / "opus" / "data" / "apab.db"
    fork_catalog(run, fork, label="opus-1")
    fdb = Database(fork)
    asyncio.run(run_discovery(fdb, settings("opus_all_x1"), FakeBackend({"propose": proposer((0, 1), (1, 2))})))
    fdb.close()
    run_db = Database(run)  # run 1 goes on: a later Haiku event takes the fork's next event id
    run_db.start_proposer_event("later-haiku-group", kind="screened_pair", tier="bulk", model=HAIKU, runs_asked=4)
    run_db.close()
    target = tmp_path / "run2" / "data" / "apab.db"
    copy_db(run, target)
    return {"run": run, "fork": fork, "target": target, "data_dir": target.parent}


def rel_rows(db):
    return {r["id"]: dict(r) for r in db._query("SELECT * FROM relationships")}


# ------------------------------------------------------------------------------ merge


def test_merge_adds_found_too_rows_inserts_new_ones_and_remaps_events(world):
    db = Database(world["target"])
    before = rel_rows(db)
    max_event = db._query("SELECT MAX(id) AS m FROM proposer_events")[0]["m"]
    calls = db._query("SELECT COUNT(*) AS n FROM llm_calls")[0]["n"]
    rep = merge_fork(db, settings(), world["fork"], data_dir=world["data_dir"])
    fork = Database(world["fork"])
    fork_events = {r["id"]: dict(r) for r in fork._query("SELECT * FROM proposer_events")}
    baseline = json.loads(fork.get_kv(FORK_KV))["max_proposer_event"]
    assert rep.events_merged == 4 == rep.events_after_baseline and rep.events_already == 0
    # found too: the two Haiku relationships, labelled llm_4_of_4 before; their rows are unchanged
    assert rep.found_too == {"llm_4_of_4": 2}
    after = rel_rows(db)
    for rid, row in before.items():
        assert after[rid] == row
        opus = [p for p in db.provenance(rid) if p["model"] == OPUS]
        assert len(opus) == 1 and opus[0]["call_id"] is None and opus[0]["proposer_event"] > max_event
    # new: (1, 2) on the likely groups and both links on the possible ones, re-checked PROPOSED
    new = {rid: row for rid, row in after.items() if rid not in before}
    assert len(new) == rep.new == 6 and rep.new_by_status == {"proposed": 6}
    assert rep.new_by_strength == {"likely": 2, "possible": 4} and rep.skipped == {}
    for rid, row in new.items():
        assert row["status"] == "proposed" and row["source"] == f"llm:{OPUS}"
        assert json.loads(row["verification"])[MERGE_KEY]["label"] == "opus-1"
        assert [rm.condition_id for rm in db.get_relationship(rid).markets] == \
            [rm.condition_id for rm in fork.get_relationship(rid).markets]
    # events: new ids, same groups, no calls; the map in the kv record
    record = json.loads(db.get_kv(merge_key("opus-1")))
    assert set(record["events"]) == {str(i) for i in fork_events if i > baseline}
    for fid, tid in record["events"].items():
        ev = db.proposer_event(tid)
        assert int(fid) != tid and ev["group_key"] == fork_events[int(fid)]["group_key"] and ev["call_ids"] == []
        assert ev["model"] == OPUS and ev["runs_ok"] == fork_events[int(fid)]["runs_ok"]
    assert record["baseline"]["max_proposer_event"] == baseline and record["fork"] == str(world["fork"].resolve())
    assert db._query("SELECT COUNT(*) AS n FROM llm_calls")[0]["n"] == calls  # no call of the fork copied
    assert any("found too" in line for line in report_lines(rep))
    # idempotent: a second run adds nothing and says so
    rows = db._query("SELECT COUNT(*) AS n FROM relationship_provenance")[0]["n"]
    again = merge_fork(db, settings(), world["fork"], data_dir=world["data_dir"])
    assert again.events_merged == 0 and again.events_already == 4 and again.provenance_rows == 0
    assert db._query("SELECT COUNT(*) AS n FROM relationship_provenance")[0]["n"] == rows
    assert "nothing new to merge" in report_lines(again)
    fork.close()
    db.close()


def test_a_later_batch_adds_only_the_new_fork_events(world):
    db = Database(world["target"])
    merge_fork(db, settings(), world["fork"], data_dir=world["data_dir"])
    fork = Database(world["fork"])
    for d in (fork, db):  # a pair flagged later (the run's screen; the fork refreshed)
        catalog(d, [("h1", "h2", "possible")])
    asyncio.run(run_discovery(fork, settings("opus_all_x1"), FakeBackend({"propose": proposer((0, 1))})))
    fork.close()
    rep = merge_fork(db, settings(), world["fork"], data_dir=world["data_dir"], batch_events=1)
    assert rep.events_merged == 1 and rep.events_already == 4 and rep.new == 1 and rep.found_too == {}
    assert len(json.loads(db.get_kv(merge_key("opus-1")))["runs"]) == 2
    db.close()


def test_a_dry_run_writes_nothing(world):
    db = Database(world["target"])
    db.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    before = digest(world["target"])
    rep = merge_fork(db, settings(), world["fork"], dry_run=True, data_dir=world["data_dir"])
    assert rep.events_merged == 4 and rep.new == 6 and rep.found_too == {"llm_4_of_4": 2}
    assert digest(world["target"]) == before and db.get_kv(merge_key("opus-1")) is None
    db.close()


def test_a_member_closed_since_the_session_is_skipped(world):
    db = Database(world["target"])
    db.upsert_markets([mk("d10", "Will d1 reach 150k by Dec 31?", "d1", closed=True)])
    rep = merge_fork(db, settings(), world["fork"], data_dir=world["data_dir"])
    assert rep.skipped == {SKIP_CLOSED_MEMBER: 1} and rep.new == 5
    db.close()


def test_refusals(world, tmp_path):
    db = Database(world["target"])
    with pytest.raises(MergeError, match="not a fork"):
        merge_fork(db, settings(), world["run"], data_dir=world["data_dir"])
    with pytest.raises(MergeError, match="target catalog itself"):
        merge_fork(db, settings(), world["target"], data_dir=world["data_dir"])
    with pytest.raises(MergeError, match="no fork catalog"):
        merge_fork(db, settings(), tmp_path / "none.db", data_dir=world["data_dir"])
    import fcntl

    for lock in (world["data_dir"] / "monitor.lock", world["data_dir"] / "daily.lock",
                 world["data_dir"] / "observe" / "workers" / "worker-1.lock", world["fork"].parent / "discovery.lock"):
        lock.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(lock, os.O_RDWR | os.O_CREAT)
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            with pytest.raises(MergeError, match="in use|discovery run holds"):
                merge_fork(db, settings(), world["fork"], data_dir=world["data_dir"])
        finally:
            os.close(fd)
    assert db.get_kv(merge_key("opus-1")) is None
    db.close()


# ------------------------------------------------------------------------------ --implied


def _rel(rid, cids, constraints, aliases=("A", "B")):
    return Relationship(id=rid, kind=RelationshipKind.CROSS_EVENT, title=rid,
                        markets=[RelationshipMarket(a, c) for a, c in zip(aliases, cids, strict=True)],
                        constraints=constraints, status=RelationshipStatus.PROPOSED, source=f"llm:{HAIKU}")


@pytest.fixture
def implied_world(tmp_path):
    run = tmp_path / "run" / "apab.db"
    db = Database(run)
    add(db, "p")
    add(db, "q")
    db.save_relationship(_rel("t-imp", ["p0", "q0"], ["A -> B"]))
    db.add_provenance("t-imp", "code:test")
    db.close()
    fork = tmp_path / "opus" / "apab.db"
    fork_catalog(run, fork, label="o")
    f = Database(fork)
    ev = f.start_proposer_event("g", kind="screened_pair", tier="bulk", model=OPUS, runs_asked=1)
    f.finish_proposer_event(ev, runs_ok=1, call_ids=[None])
    # the same logic worded differently (other aliases, other form), and a stronger one
    f.save_relationship(_rel("f-equal", ["q0", "p0"], ["!(X & !Y)"], aliases=("Y", "X")))
    f.save_relationship(_rel("f-strong", ["p0", "q0"], ["A <-> B"]))
    for rid in ("f-equal", "f-strong"):
        f.add_provenance(rid, LLM_FINDER, model=OPUS, run_index=0, proposer_event=ev, group_key="g")
    f.close()
    target = tmp_path / "run2" / "apab.db"
    copy_db(run, target)
    return target, fork


def test_implied_matches_equal_logic_and_inserts_one_way(implied_world):
    target, fork = implied_world
    db = Database(target)
    assert compare_logic(_rel("x", ["p0", "q0"], ["A -> B"]), _rel("y", ["q0", "p0"], ["!(X & !Y)"], ("Y", "X"))) \
        == "equal"
    dry = merge_fork(db, settings(), fork, dry_run=True)
    assert dry.new == 2 and dry.found_too == {}
    rep = merge_fork(db, settings(), fork, implied=True)
    assert rep.found_too_implied == {"code": 1} and rep.implied_pairs == {"f-equal": "t-imp"}
    assert rep.new == 1 and rep.implied_one_way == 1 and rep.as_dict()["new_without_implied"] == 2
    assert db.get_relationship("f-equal") is None and db.get_relationship("f-strong") is not None
    assert {p["model"] for p in db.provenance("t-imp") if p["finder"] == LLM_FINDER} == {OPUS}
    assert json.loads(db.get_kv(merge_key("o")))["implied"] == {"f-equal": "t-imp"}
    summary = db.provenance_summary(wide_models=[OPUS])
    assert summary["t-imp"]["label"] == "code" and summary["t-imp"]["found_by"] == ["code", "wide"]
    db.close()


# ------------------------------------------------------------------------------ labels


def test_labels_without_wide_models_are_run_1s_and_with_them_run_2s(world):
    db = Database(world["target"])
    merge_fork(db, settings(), world["fork"], data_dir=world["data_dir"])
    run1 = Database(world["run"])
    haiku_ids = set(rel_rows(run1))
    s1 = run1.provenance_summary()
    plain = db.provenance_summary()
    unrelated = db.provenance_summary(wide_models=["claude-sonnet-5-5"])
    wide = db.provenance_summary(wide_models=[OPUS])
    drop = ("found_by", "wide")
    assert {k: {x: y for x, y in v.items() if x not in drop} for k, v in plain.items()} == \
        {k: {x: y for x, y in v.items() if x not in drop} for k, v in unrelated.items()}
    for rid, entry in plain.items():
        assert entry["label"] == provenance_label(entry["code"], entry["llm"], entry["imports"])["label"]
        if rid not in haiku_ids:  # today's label of an Opus-only relationship: 1 of 1 -> group llm_4of4
            assert entry["label"] == "llm_1_of_1" and provenance_group(entry["label"]) == "llm_4of4"
            assert entry["found_by"] == ["llm"]
            assert wide[rid]["label"] == WIDE_ONLY_GROUP and wide[rid]["found_by"] == ["wide"]
            assert (wide[rid]["k"], wide[rid]["n"]) == (None, None) and OPUS in wide[rid]["wide"]
            assert summary_label(wide, rid, "") == WIDE_ONLY_GROUP
        else:  # Haiku found it: the label and group of run 1, whatever Opus said
            assert wide[rid]["label"] == s1[rid]["label"] == "llm_4_of_4" and wide[rid]["found_by"] == ["llm", "wide"]
            assert summary_label(wide, rid, "") == summary_label(s1, rid, "")
    run1.close()
    db.close()


def test_strata_and_panel_draw_of_non_wide_relationships_are_unchanged(world):
    db = Database(world["target"])
    merge_fork(db, settings(), world["fork"], data_dir=world["data_dir"])
    run1 = Database(world["run"])
    haiku_ids = set(rel_rows(run1))
    base, run2 = Settings(), Settings()
    run2.discovery.wide_models = [OPUS]
    rows1 = {r.relationship_id: r for r in panel_frame(run1, base, NOW_MS)[0]}
    rows_plain = {r.relationship_id: r for r in panel_frame(db, base, NOW_MS)[0]}
    rows_wide = {r.relationship_id: r for r in panel_frame(db, run2, NOW_MS)[0]}
    assert set(rows1) == haiku_ids
    for rid in haiku_ids:
        assert rows_wide[rid] == rows_plain[rid] == rows1[rid]  # stratum, members, panel key
    others = set(rows_plain) - haiku_ids
    assert others and all("|llm_4of4|" in rows_plain[r].stratum for r in others)
    assert all(f"|{WIDE_ONLY_GROUP}|" in rows_wide[r].stratum for r in others)
    # the observer's call is the old one while the setting is empty (a fake catalog without kwargs)
    fake = type("Cat", (), {"provenance_summary": staticmethod(lambda: {"x": {"label": "code"}})})()
    assert universe_summary(fake) == {"x": {"label": "code"}} and universe_summary(fake, ()) == {"x": {"label": "code"}}
    run1.close()
    db.close()


def test_the_wide_group_everywhere_groups_are_listed():
    assert WIDE_ONLY_GROUP in PROVENANCE_GROUPS and provenance_group("llm_wide_only") == WIDE_ONLY_GROUP
    s = stratum_key("pair", WIDE_ONLY_GROUP, "<1k")
    assert provenance_of_stratum(s) == WIDE_ONLY_GROUP and sample_group(s) == WIDE_ONLY_GROUP
    from apab.observe.panel import PanelRates

    rates = PanelRates({f"*|{WIDE_ONLY_GROUP}|*": 0.3, "default": 0.1})
    assert rates.rate(s) == 0.3 and rates.rate("pair|llm_4of4|<1k") == 0.1
    assert is_wide_model("claude-opus-5-5-20261001", [OPUS]) and not is_wide_model(HAIKU, [OPUS])
    assert provenance_label([], {}, [], {OPUS: {}})["label"] == WIDE_ONLY_GROUP
    assert provenance_label(["code:x"], {}, [], {OPUS: {}})["label"] == "code"
    assert provenance_label([], {}, ["import:s"], {OPUS: {}})["label"] == "import:s"


# ------------------------------------------------------------------------------ refresh, strength


def test_the_refresh_brings_the_catalog_side_only_and_never_writes_the_source(world):
    run = Database(world["run"])
    catalog(run, [("h1", "h2", "possible")])  # the run's sync and screen of later nights
    run.upsert_markets([mk("a10", "Will a1 reach 150k by Dec 31? (edited)", "a1")])
    run.set_clarification_checks({"a10": NOW_MS, "h10": NOW_MS})
    run.save_relationship(_rel("run-only", ["a10", "a11"], ["A -> B"]))
    run.set_kv("run.only", "1")
    run.mark_seen("run-group", "{}")
    run.close()
    src_before = digest(world["run"])
    fork = Database(world["fork"])
    rels, kv = rel_rows(fork), fork._query("SELECT key, value FROM kv ORDER BY key")
    seen = {r["key"] for r in fork._query("SELECT key FROM discovery_seen")}
    fork.close()
    res = refresh_fork(world["fork"], world["run"])
    rows = res["rows"]
    assert rows["markets"] >= 7 and rows["events"] >= 2 and rows["screen_pairs"] == 1 and rows["screen_events"] == 2
    assert rows["market_clarification_checks"] == 2 and rows["discovery_seen (screen:)"] == 0
    fork = Database(world["fork"])
    assert fork.get_market("a10").question.endswith("(edited)") and fork.get_market("h12") is not None
    assert ("h1", "h2") in {(p["event_a"], p["event_b"]) for p in fork.screen_pairs()}
    assert fork.clarification_checks(["a10"]) == {"a10": NOW_MS}
    assert rel_rows(fork) == rels and fork._query("SELECT key, value FROM kv ORDER BY key") == kv
    assert {r["key"] for r in fork._query("SELECT key FROM discovery_seen")} == seen
    fork.close()
    assert digest(world["run"]) == src_before
    again = refresh_fork(world["fork"], world["run"])
    assert again["rows"]["markets"] == 0 and again["rows"]["screen_pairs"] == 0
    with pytest.raises(ForkError, match="made from"):
        refresh_fork(world["fork"], world["target"])
    assert refresh_fork(world["fork"], world["target"], any_source=True)["rows"]["screen_pairs"] == 0
    with pytest.raises(ForkError, match="not a fork"):
        refresh_fork(world["target"], world["run"])


async def test_a_session_after_a_refresh_fetches_no_rule_text(world, monkeypatch):
    asked: list[list[str]] = []

    async def record(db, gamma, ids, **kw):
        asked.append(list(ids))
        return ClarificationRefresh()

    monkeypatch.setattr(pipeline, "refresh_clarifications", record)
    run = Database(world["run"])
    members = pipeline.rules_checked_members(run)
    run.set_clarification_checks({cid: NOW_MS - 20 * 3_600_000 for cid in members})  # last night's sync
    run.close()
    refresh_fork(world["fork"], world["run"])
    fork = Database(world["fork"])
    monkeypatch.setattr(pipeline.time, "time", lambda: NOW_MS / 1000.0)
    be = FakeBackend({"propose": proposer()})
    s = settings("opus_all_x1", clarifications_fresh_h=24.0)
    rep = await run_discovery(fork, s, be, gamma=object(), only_keys=set())
    # the run's members are fresh by the copied check times; the fork's Opus-only members are not
    opus_only = set(pipeline.rules_checked_members(fork)) - set(members)
    assert rep.members_refresh["fresh"] == len(members) and set(asked[0]) == opus_only
    asked.clear()
    s = settings("opus_all_x1", skip_members_refresh=True)
    rep = await run_discovery(fork, s, be, gamma=object(), only_keys=set())
    assert asked == [] and rep.members_refresh == {"skipped": "discovery.skip_members_refresh"}
    fork.close()


async def test_strength_filter_and_the_plan_per_strength(tmp_path):
    db = Database(tmp_path / "c" / "apab.db")
    catalog(db)
    s = settings("opus_all_x1")
    plan = discovery_plan(db, s)
    assert plan["groups_unseen"] == {"screened_pair:likely": 2, "screened_pair:possible": 2}
    keys = strength_keys(db, s, "possible")
    by_key = {g.key: pair_strength(g) for g in ranked_candidate_groups(db, s)}
    assert len(keys) == 2 and {by_key[k] for k in keys} == {"possible"}
    be = FakeBackend({"propose": proposer()})
    rep = await run_discovery(db, s, be, only_keys=keys, max_groups=1)
    assert rep.groups_examined == 1
    rep = await run_discovery(db, s, be, only_keys=strength_keys(db, s, "possible"))
    assert rep.groups_examined == 1 and strength_keys(db, s, "possible") == set()
    assert discovery_plan(db, s)["groups_unseen"] == {"screened_pair:likely": 2}
    with pytest.raises(ForkError):
        strength_keys(db, s, "maybe")
    db.close()


def test_cli_merge_refresh_and_strength(world, tmp_path, monkeypatch):
    import httpx
    from typer.testing import CliRunner

    import apab.cli as cli

    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("APAB_CONFIG", raising=False)
    monkeypatch.setattr(cli, "HTTP_TRANSPORT", httpx.MockTransport(lambda r: httpx.Response(500)))
    run2 = tmp_path / "run2.toml"
    run2.write_text(f'[general]\ndata_dir = "{world["data_dir"]}"\ndb_path = "{world["target"]}"\n'
                    f'[discovery]\nwide_models = ["{OPUS}"]\n')
    opus = tmp_path / "opus.toml"
    opus.write_text(f'[general]\ndata_dir = "{world["fork"].parent}"\ndb_path = "{world["fork"]}"\n'
                    '[discovery]\nprofile = "opus_all_x1"\n')
    runner = CliRunner()

    def run(cfg, *args, code=0):
        res = runner.invoke(cli.app, ["--config", str(cfg), *args], env={"COLUMNS": "250"})
        assert res.exit_code == code, res.output
        return res

    refreshed = json.loads(run(opus, "discover", "fork-refresh", "--from", str(world["run"]), "--json").stdout)
    assert set(refreshed["rows"]) >= {"markets", "screen_pairs", "market_clarification_checks"}
    assert "not a fork" in run(run2, "discover", "fork-refresh", "--from", str(world["run"]), code=1).output
    dry = json.loads(run(run2, "discover", "merge-fork", "--fork", str(world["fork"]), "--dry-run", "--json").stdout)
    assert dry["dry_run"] and dry["new"] == 6 and dry["found_too"] == {"llm_4_of_4": 2}
    assert "found too" in run(run2, "discover", "merge-fork", "--fork", str(world["fork"])).output
    assert "nothing new" in run(run2, "discover", "merge-fork", "--fork", str(world["fork"])).output
    assert "not a fork" in run(run2, "discover", "merge-fork", "--fork", str(world["run"]), code=1).output
    assert "likely or possible" in run(opus, "discover", "llm", "--strength", "maybe", code=2).output
