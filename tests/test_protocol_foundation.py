"""Discovery protocol, phase 1 (foundation): settings, Market.created_at, the verdict_templates
table, taker-delayed markets out of candidate groups, the lower anchor-liquidity floor and the
observe statuses default."""

from __future__ import annotations

import copy
import json
import sqlite3
import time
import tomllib
from datetime import UTC, datetime
from pathlib import Path

import pytest
from pydantic import ValidationError
from test_observe_runtime_universe import NOW_MS, FakeCatalog, by_stratum

from apab import cli
from apab.config import PROMPT_NOTES, DiscoverySettings, ObserveSettings, Settings
from apab.discovery.candidates import (
    candidate_groups,
    candidate_market,
    group_key,
    ranked_candidate_groups,
    rules_fingerprint,
    rules_text,
)
from apab.models import Event, Market, RelationshipStatus
from apab.observe.universe import select_universe
from apab.polymarket.gamma import parse_event, parse_market
from apab.storage.db import VERDICT_TEMPLATE_VERDICTS, Database

FIXTURES = Path(__file__).parent / "fixtures"
NOW = datetime(2026, 11, 3, tzinfo=UTC)
# From the live Gamma payload (GET /events?limit=2&active=true&closed=false, 2026-11-09), market 678876.
LIVE_CREATED = "2025-11-12T19:15:58.849459Z"
LIVE_START = "2025-11-12T19:19:58.313791Z"


@pytest.fixture
def db(tmp_path):
    d = Database(tmp_path / "foundation.db")
    yield d
    d.close()


# --------------------------------------------------------------------------------------
# settings
# --------------------------------------------------------------------------------------


def test_new_discovery_defaults():
    d = Settings().discovery
    assert d.verify_mode == "on_demand"
    assert (d.proposer_runs, d.top_proposer_runs) == (4, 1)
    assert d.prompt_notes == ["live_now", "outcome_sets"] and d.verifier_notes == ["live_now"]
    assert (d.code_ladders, d.max_ladder_size) == (True, 60)
    assert d.skip_taker_delayed is True
    assert (d.template_reuse, d.template_audit_share) == (True, 0.05)
    assert d.min_event_liquidity_usd == 0.0
    assert Settings().observe.statuses == ["proposed", "verified", "active"]
    # list defaults are fresh per instance
    a, b = DiscoverySettings(), DiscoverySettings()
    a.prompt_notes.append("shared_5050")
    assert b.prompt_notes == ["live_now", "outcome_sets"]


@pytest.mark.parametrize(("field", "value"), [
    ("verify_mode", "lazy"),
    ("proposer_runs", 0),
    ("top_proposer_runs", 0),
    ("max_ladder_size", 1),
    ("template_audit_share", -0.01),
    ("template_audit_share", 1.01),
    ("prompt_notes", ["live_now", "live_now"]),
    ("verifier_notes", ["outcome_sets", "outcome_sets"]),
    ("prompt_notes", ["livenow"]),
    ("verifier_notes", ["live_now", "everything"]),
])
def test_invalid_discovery_settings_are_rejected(field, value):
    with pytest.raises(ValidationError, match=field):
        DiscoverySettings(**{field: value})


def test_valid_discovery_settings():
    d = DiscoverySettings(verify_mode="inline", proposer_runs=3, top_proposer_runs=2, max_ladder_size=2,
                          template_audit_share=1.0, prompt_notes=list(PROMPT_NOTES), verifier_notes=[],
                          template_reuse=False, code_ladders=False, skip_taker_delayed=False)
    assert d.prompt_notes == list(PROMPT_NOTES) and d.verifier_notes == []
    assert DiscoverySettings(template_audit_share=0.0).template_audit_share == 0.0
    assert PROMPT_NOTES == ("live_now", "outcome_sets", "shared_5050", "deadlines", "number_lists", "one_way",
                            "part_of_whole", "who_and_when", "after_the_event", "arrow_test", "cases")


def test_unknown_note_errors_name_positions_not_values():
    secret = "0x" + "ab" * 32  # e.g. a wallet key typed into the wrong place
    with pytest.raises(ValidationError) as exc:
        Settings.model_validate({"discovery": {"prompt_notes": ["live_now", secret]}})
    text = str(exc.value)
    assert secret not in text and "position(s) 1" in text and "live_now, outcome_sets, shared_5050" in text


def test_observe_statuses_accept_proposed_only_among_the_new_values():
    assert ObserveSettings(statuses=["proposed"]).statuses == ["proposed"]
    assert ObserveSettings(statuses=[]).statuses == []
    with pytest.raises(ValidationError):
        ObserveSettings(statuses=["rejected"])


def test_example_config_lists_every_new_setting_at_its_default():
    raw = tomllib.loads(cli.EXAMPLE_CONFIG.read_text())
    loaded = Settings.model_validate(raw)
    for section in ("discovery", "observe"):
        model = getattr(Settings(), section)
        assert set(raw[section]) == set(type(model).model_fields), section  # every field, nothing else
        assert getattr(loaded, section).model_dump() == model.model_dump(), section


def test_old_config_files_still_load_with_the_new_defaults(tmp_path):
    from apab.config import load_settings

    cfg = tmp_path / "config.toml"
    cfg.write_text('[discovery]\nmin_event_liquidity_usd = 1000.0\n[observe]\nstatuses = ["verified", "active"]\n')
    s = load_settings(cfg)
    assert s.discovery.min_event_liquidity_usd == 1000.0 and s.observe.statuses == ["verified", "active"]
    assert s.discovery.verify_mode == "on_demand"


# --------------------------------------------------------------------------------------
# Market.created_at
# --------------------------------------------------------------------------------------


def raw_event() -> dict:
    return json.loads((FIXTURES / "gamma_event_v2_fees.json").read_text())


def test_created_at_comes_from_created_at_then_start_date():
    ev = raw_event()
    m0 = ev["markets"][0]
    assert parse_market(m0, ev).created_at is None  # neither field: unknown
    assert parse_market({**m0, "createdAt": LIVE_CREATED, "startDate": LIVE_START}, ev).created_at == LIVE_CREATED
    assert parse_market({**m0, "startDate": LIVE_START}, ev).created_at == LIVE_START
    assert parse_market({**m0, "createdAt": "", "startDate": LIVE_START}, ev).created_at == LIVE_START
    assert parse_market({**m0, "createdAt": None, "startDate": LIVE_START}, ev).created_at == LIVE_START
    assert parse_market({**m0, "createdAt": f"  {LIVE_CREATED} "}, ev).created_at == LIVE_CREATED
    assert parse_market({**m0, "createdAt": 1731440158, "startDate": 5}, ev).created_at is None  # not ISO text


def test_parse_event_carries_each_markets_creation_time():
    ev = raw_event()
    ev["createdAt"] = "2020-01-01T00:00:00Z"  # the event's own creation time is not the markets'
    ev["markets"][0]["createdAt"] = LIVE_CREATED
    ev["markets"][1]["startDate"] = LIVE_START
    _, markets = parse_event(ev)
    assert [m.created_at for m in markets] == [LIVE_CREATED, LIVE_START]


def market(cid: str = "c1", **kw) -> Market:
    kw.setdefault("question", f"Will {cid} happen?")
    return Market(condition_id=cid, yes_token_id=f"{cid}y", no_token_id=f"{cid}n",
                  event_id=kw.pop("event_id", "e1"), end_date="2026-12-31T00:00:00Z", **kw)


def test_created_at_round_trips_and_old_rows_load(db):
    db.upsert_markets([market("c1", created_at=LIVE_CREATED), market("c2")])
    assert db.get_market("c1").created_at == LIVE_CREATED and db.get_market("c2").created_at is None
    # a row stored before the field existed (no key in its JSON), or with junk in it
    for junk in (None, 17, ""):
        data = json.loads(db.conn.execute("SELECT data FROM markets WHERE condition_id = 'c1'").fetchone()[0])
        if junk is None:
            data.pop("created_at")
        else:
            data["created_at"] = junk
        db.conn.execute("UPDATE markets SET data = ? WHERE condition_id = 'c1'", (json.dumps(data),))
        assert db.get_market("c1").created_at is None
        assert db.list_markets(active_only=False)[0].created_at is None


def test_catalog_upserts_keep_the_creation_time(db):
    db.upsert_markets([market("c1", created_at=LIVE_CREATED)])
    db.set_market_clarifications("c1", ["2026-11-05: a note"])
    db.upsert_markets([market("c1", question="Will c1 happen at all?")])  # a copy without one keeps it
    m = db.get_market("c1")
    assert (m.created_at, m.question, m.clarifications) == (LIVE_CREATED, "Will c1 happen at all?",
                                                           ("2026-11-05: a note",))
    db.upsert_markets([market("c1", created_at=LIVE_START)])  # a copy with one replaces it
    assert db.get_market("c1").created_at == LIVE_START
    assert db.mark_market_closed("c1")
    db.upsert_markets([market("c1")])
    m = db.get_market("c1")
    assert m.closed and m.created_at == LIVE_START and m.clarifications == ("2026-11-05: a note",)
    db.upsert_markets([market("c9")])  # a new market without one: None
    assert db.get_market("c9").created_at is None


def test_created_at_is_not_part_of_rules_fingerprints_or_group_keys():
    a, b = market("c1", created_at=LIVE_CREATED), market("c1", created_at=LIVE_START)
    other = market("c2")
    assert rules_text(a, "desc") == rules_text(b, "desc") == rules_text(market("c1"), "desc")
    assert rules_fingerprint(a) == rules_fingerprint(b)
    assert group_key([a, other]) == group_key([b, other]) == group_key([market("c1"), other])


# --------------------------------------------------------------------------------------
# verdict_templates
# --------------------------------------------------------------------------------------


def test_verdict_templates_table_schema(db):
    cols = {r["name"]: (r["type"], r["notnull"], r["dflt_value"], r["pk"])
            for r in db.conn.execute("PRAGMA table_info(verdict_templates)")}
    assert cols == {
        "template_key": ("TEXT", 0, None, 1), "verdict": ("TEXT", 1, None, 0),
        "relationship_id": ("TEXT", 1, None, 0), "verifiers": ("INTEGER", 1, None, 0),
        "data": ("TEXT", 1, None, 0), "created_at": ("TEXT", 1, None, 0), "updated_at": ("TEXT", 1, None, 0),
        "conflict": ("INTEGER", 1, "0", 0),
    }


def test_an_existing_database_gets_the_table(tmp_path):
    path = tmp_path / "old.db"
    Database(path).close()
    conn = sqlite3.connect(path)
    conn.execute("DROP TABLE verdict_templates")  # as created before the table existed
    conn.commit()
    conn.close()
    d = Database(path)
    try:
        assert d.get_verdict_template("k") is None and d.verdict_template_stats()["total"] == 0
        d.put_verdict_template("k", "valid", "r1", 2, {})
    finally:
        d.close()
    d2 = Database(path)  # opening again is idempotent and keeps the rows
    try:
        assert d2.get_verdict_template("k")["relationship_id"] == "r1"
        assert d2.conn.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
    finally:
        d2.close()


def test_put_and_get_verdict_templates(db):
    assert db.get_verdict_template("k1") is None
    data = {"verdicts": [{"verdict": "valid", "model": "m"}], "models": ["m", "m"], "notes": "n"}
    db.put_verdict_template("k1", "valid", "rel-1", 2, data)
    t = db.get_verdict_template("k1")
    assert {k: t[k] for k in ("template_key", "verdict", "relationship_id", "verifiers", "data", "conflict")} == {
        "template_key": "k1", "verdict": "valid", "relationship_id": "rel-1", "verifiers": 2, "data": data,
        "conflict": False}
    assert t["created_at"] == t["updated_at"] and t["created_at"].endswith("Z")
    time.sleep(0.002)
    db.put_verdict_template("k1", "invalid", "rel-2", 1, {"verdicts": []})  # replace: keeps created_at
    t2 = db.get_verdict_template("k1")
    assert (t2["verdict"], t2["relationship_id"], t2["verifiers"], t2["data"]) == ("invalid", "rel-2", 1,
                                                                                  {"verdicts": []})
    assert t2["created_at"] == t["created_at"] and t2["updated_at"] > t["updated_at"]
    assert VERDICT_TEMPLATE_VERDICTS == ("valid", "invalid")


@pytest.mark.parametrize(("verdict", "verifiers"), [("uncertain", 2), ("VALID", 2), ("", 2), ("valid", -1),
                                                    ("valid", True), ("valid", 1.5)])
def test_put_verdict_template_validates_and_writes_nothing(db, verdict, verifiers):
    with pytest.raises(ValueError):
        db.put_verdict_template("k", verdict, "rel", verifiers, {})
    assert db.get_verdict_template("k") is None


def test_conflicts_stop_reuse_for_good(db):
    assert db.mark_verdict_template_conflict("nope", "x") is False
    db.put_verdict_template("k", "valid", "rel-1", 2, {"models": ["m"]})
    assert db.mark_verdict_template_conflict("k", "audit of rel-9 disagreed") is True
    t = db.get_verdict_template("k")
    assert t["conflict"] is True and t["data"]["models"] == ["m"]
    assert [c["note"] for c in t["data"]["conflicts"]] == ["audit of rel-9 disagreed"]
    assert db.mark_verdict_template_conflict("k", "second") is True
    assert [c["note"] for c in db.get_verdict_template("k")["data"]["conflicts"]] == ["audit of rel-9 disagreed",
                                                                                    "second"]
    # a later complete verification refreshes the verdict but cannot clear the conflict
    db.put_verdict_template("k", "valid", "rel-3", 2, {"models": ["m"]})
    t = db.get_verdict_template("k")
    assert t["conflict"] is True and t["relationship_id"] == "rel-3"


def test_conflict_on_non_dict_data_keeps_it(db):
    db.put_verdict_template("k", "invalid", "rel", 1, ["odd"])  # type: ignore[arg-type]
    assert db.mark_verdict_template_conflict("k", "n")
    data = db.get_verdict_template("k")["data"]
    assert data["data"] == ["odd"] and data["conflicts"][0]["note"] == "n"


def test_verdict_template_stats(db):
    assert db.verdict_template_stats() == {"total": 0, "valid": 0, "invalid": 0, "conflict": 0, "usable": 0}
    db.put_verdict_template("a", "valid", "r", 2, {})
    db.put_verdict_template("b", "valid", "r", 2, {})
    db.put_verdict_template("c", "invalid", "r", 1, {})
    db.mark_verdict_template_conflict("b", "audit")
    assert db.verdict_template_stats() == {"total": 3, "valid": 2, "invalid": 1, "conflict": 1, "usable": 2}


# --------------------------------------------------------------------------------------
# candidate groups: taker-delayed markets, anchor floor
# --------------------------------------------------------------------------------------


def mk(cid, question, event, **kw):
    kw.setdefault("end_date", "2026-12-31T00:00:00Z")
    kw.setdefault("description", f"Rules for {question}")
    return Market(condition_id=cid, question=question, yes_token_id=f"{cid}y", no_token_id=f"{cid}n",
                  event_id=event, **kw)


def add(db, event_id, title, markets, **kw):
    kw.setdefault("liquidity", 50_000.0)
    db.upsert_events([Event(event_id, event_id, title, market_condition_ids=tuple(m.condition_id for m in markets),
                            **kw)])
    db.upsert_markets(markets)


def settings(**discovery) -> Settings:
    s = Settings()
    s.discovery.cross_event_groups = True  # these tests cover the "most similar events" groups (off by default)
    for k, v in discovery.items():
        setattr(s.discovery, k, v)
    return s


def groups(db, s=None):
    return {(g.kind, tuple(g.event_ids)): g for g in candidate_groups(db, s or settings(), limit=50, now=NOW)}


def test_candidate_market():
    on, off = settings(), settings(skip_taker_delayed=False)
    plain, delayed = mk("a", "q", "e"), mk("b", "q", "e", taker_delay_ms=3000)
    closed = mk("c", "q", "e", taker_delay_ms=0, closed=True)
    assert candidate_market(plain, on) and not candidate_market(delayed, on) and not candidate_market(closed, on)
    assert candidate_market(delayed, off) and not candidate_market(closed, off)


def test_taker_delayed_markets_leave_intra_event_groups(db):
    add(db, "game", "Lakers vs Celtics", [mk("g1", "Lakers win?", "game"), mk("g2", "Over 215.5?", "game"),
                                          mk("g3", "Lakers -5.5?", "game", taker_delay_ms=3000)])
    add(db, "match", "Real vs Barca", [mk("m1", "Real wins?", "match"),
                                       mk("m2", "Barca wins?", "match", taker_delay_ms=1000)])
    on = groups(db)
    assert on[("intra_event", ("game",))].condition_ids == ["g1", "g2"]
    assert ("intra_event", ("match",)) not in on  # one market left: no group
    off = groups(db, settings(skip_taker_delayed=False))
    assert off[("intra_event", ("game",))].condition_ids == ["g1", "g2", "g3"]
    assert off[("intra_event", ("match",))].condition_ids == ["m1", "m2"]
    # the key of a group that lost a delayed member changes (once)
    assert off[("intra_event", ("game",))].key != on[("intra_event", ("game",))].key


def test_taker_delayed_markets_leave_cross_event_groups(db):
    add(db, "btc-a", "Bitcoin price thresholds 2026", [mk("a1", "Will Bitcoin reach $150k in 2026?", "btc-a"),
                                                         mk("a2", "Will Bitcoin reach $200k in 2026?", "btc-a")])
    add(db, "btc-b", "Bitcoin price targets 2026", [mk("b1", "Will Bitcoin reach $150k in 2026?", "btc-b",
                                                       taker_delay_ms=500),
                                                    mk("b2", "Will Bitcoin reach $200k in 2026?", "btc-b",
                                                       taker_delay_ms=500)])
    add(db, "btc-c", "Bitcoin price targets 2026", [mk("c1", "Will Bitcoin reach $150k in 2026?", "btc-c"),
                                                    mk("c2", "Will Bitcoin dip to $50k in 2026?", "btc-c",
                                                       taker_delay_ms=500)])
    on = groups(db)
    members = {c for g in on.values() for c in g.condition_ids}
    assert members == {"a1", "a2", "c1"}  # no delayed market anywhere
    assert all("btc-b" not in g.event_ids for g in on.values())  # an event left without markets is gone
    cross = [g for g in on.values() if g.kind == "cross_event"]
    assert cross and all(set(g.event_ids) == {"btc-a", "btc-c"} for g in cross)
    off = groups(db, settings(skip_taker_delayed=False))
    assert {c for g in off.values() for c in g.condition_ids} == {"a1", "a2", "b1", "b2", "c1", "c2"}


def test_small_events_anchor_cross_event_groups_by_default(db):
    add(db, "eth-a", "Ethereum price targets 2026", [mk("a1", "Will Ethereum reach $8k in 2026?", "eth-a")],
        liquidity=50.0)
    add(db, "eth-b", "Ethereum price thresholds 2026", [mk("b1", "Will Ethereum reach $9k in 2026?", "eth-b")],
        liquidity=80.0)
    got = groups(db)  # one market per event: no intra-event group, so only small anchors can form these
    assert got and all(g.kind == "cross_event" and set(g.event_ids) == {"eth-a", "eth-b"} for g in got.values())
    assert groups(db, settings(min_event_liquidity_usd=1000.0)) == {}  # the old floor: no anchor


def test_ranked_groups_and_seen_keys_ignore_created_at(db):
    ms = [mk("a1", "Will Bitcoin reach $150k in 2026?", "btc"), mk("a2", "Will Bitcoin reach $200k in 2026?", "btc")]
    add(db, "btc", "Bitcoin price thresholds 2026", ms)
    (before,) = ranked_candidate_groups(db, settings(), now=NOW)
    db.mark_seen(before.key)
    stamped = [copy.copy(m) for m in ms]
    for m in stamped:
        m.created_at = LIVE_CREATED
    db.upsert_markets(stamped)
    (after,) = ranked_candidate_groups(db, settings(), now=NOW)
    assert after.key == before.key and candidate_groups(db, settings(), limit=10, now=NOW) == []


# --------------------------------------------------------------------------------------
# observe statuses
# --------------------------------------------------------------------------------------


def test_observe_watches_proposed_relationships_by_default():
    cat = FakeCatalog()
    cat.partition("A", 3, liquidity=10_000)
    cat.partition("P", 3, liquidity=20_000, status=RelationshipStatus.PROPOSED)
    cat.partition("R", 3, liquidity=30_000, status=RelationshipStatus.REJECTED)
    u = select_universe(cat, Settings(), NOW_MS)
    assert sorted(by_stratum(u)["top"]) == ["nr-A", "nr-P"]  # never the rejected one
    old = select_universe(cat, Settings(observe={"statuses": ["verified", "active"]}), NOW_MS)
    assert by_stratum(old)["top"] == ["nr-A"]


def test_groups_spanning_events_get_the_cross_event_notes():
    from apab.discovery.candidates import KIND_CROSS, KIND_INTRA, KIND_PAIR
    from apab.discovery.pipeline import proposer_notes

    d = DiscoverySettings()
    assert d.cross_event_notes == ["deadlines", "number_lists", "part_of_whole", "who_and_when", "after_the_event"]
    assert proposer_notes(d, KIND_INTRA) == ["live_now", "outcome_sets"]
    assert proposer_notes(d, KIND_PAIR) == proposer_notes(d, KIND_CROSS) == [
        "live_now", "outcome_sets", "deadlines", "number_lists", "part_of_whole", "who_and_when", "after_the_event"]
    both = DiscoverySettings(prompt_notes=["live_now", "deadlines"], cross_event_notes=["deadlines"])
    assert proposer_notes(both, KIND_PAIR) == ["live_now", "deadlines"]
    with pytest.raises(ValidationError):
        DiscoverySettings(cross_event_notes=["no_such_note"])
