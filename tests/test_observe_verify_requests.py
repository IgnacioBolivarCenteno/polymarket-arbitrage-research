"""Verification requests written by the observer (apab.observe.verify_requests): the per-stratum
panel sample (stable, growing, code needs none), one request per relationship and trigger (and
definition), the Observer's near / open hooks, the runtime's universe hook, and the observe.db
migration from schema 4. Offline: no network, no model."""

import sqlite3
from types import SimpleNamespace

from test_observe_core_recorder import make as make_env
from test_observe_core_recorder import observe as observe_env
from test_observe_core_recorder import set_c

from apab.config import ObserveSettings, Settings
from apab.models import Relationship, RelationshipKind, RelationshipMarket
from apab.observe.gap import Gap
from apab.observe.runtime import ObserveRuntime
from apab.observe.store import SCHEMA, SCHEMA_VERSION, ObservationStore
from apab.observe.verify_requests import (
    NEAR,
    OPEN,
    SAMPLE,
    UID_KEY,
    VerifyRequests,
    definition_hash,
    load_sample_rates,
    sample_u,
    set_sample_rate,
)

NOW = 1_790_000_000_000


def rel(rid, members=("A", "B"), constraints=("A -> B",), source="llm:m"):
    return Relationship(id=rid, kind=RelationshipKind.CROSS_EVENT, title=rid,
                        markets=[RelationshipMarket(alias=a, condition_id=f"{rid}-{a}") for a in members],
                        constraints=list(constraints), source=source)


def entry(r, stratum, key=None, provenance="llm_4of4", panel=True, pi=0.5):
    return SimpleNamespace(relationship=r, panel=panel, panel_key=key or f"k:{r.id}", panel_stratum=stratum,
                           stratum="sample", pi=pi, provenance=provenance)


def make(tmp_path, **observe):
    store = ObservationStore(tmp_path / "observe.db")
    settings = Settings(observe=ObserveSettings(**observe))
    return store, VerifyRequests(settings, store, session_id=1)


def requests(store):
    store.flush()
    return [dict(r) for r in store.query("SELECT * FROM obs_verify_requests ORDER BY req_id")]


def evaluator(r):
    return SimpleNamespace(rel=r)


def test_sample_is_a_poisson_sample_per_provenance_group_with_a_fixed_rate(tmp_path):
    store, vr = make(tmp_path, verify_sample_per_group=3)
    p = [rel(f"p{i}") for i in range(6)]  # group llm_4of4, two strata: still one sample group
    q = [rel(f"q{i}") for i in range(2)]  # group llm_1of4: fewer keys than the target -> a census
    entries = ([entry(r, "pair|llm_4of4|10k+") for r in p[:3]] + [entry(r, "other|llm_4of4|<1k") for r in p[3:]]
               + [entry(r, "pair|llm_1of4|<1k", provenance="llm_1of4") for r in q]
               + [entry(rel("x"), "pair|llm_4of4|10k+", panel=False)])  # not a panel member: never sampled
    vr.set_definitions({e.relationship.id: evaluator(e.relationship) for e in entries})
    made = vr.on_universe(entries, NOW)
    got = requests(store)
    rates = {r["grp"]: r for r in store.query("SELECT * FROM obs_verify_sample_rates")}
    assert rates["llm_4of4"]["q"] == 0.5 and rates["llm_4of4"]["keys"] == 6 and rates["llm_1of4"]["q"] == 1.0
    assert all(r["reason"] == "first_seen" and r["set_ms"] == NOW for r in rates.values())
    want = {f"k:{r.id}" for r in p if sample_u(vr.seed, f"k:{r.id}") < 0.5} | {f"k:{r.id}" for r in q}
    assert {g["panel_key"] for g in got} == want and made == len(want)
    for g in got:  # each row: the panel pi, the group's q and the draw u (inclusion = pi x q)
        assert g["trigger"] == SAMPLE and g["window_id"] is None and g["pi"] == 0.5
        assert g["u"] == sample_u(vr.seed, g["panel_key"]) < g["q"]
        assert g["q"] == rates[g["sample_group"]]["q"]
    # a restart draws the same sample with the stored rates, whatever the setting says now
    vr2 = VerifyRequests(Settings(observe=ObserveSettings(verify_sample_per_group=1)), store, session_id=2)
    vr2.set_definitions({e.relationship.id: evaluator(e.relationship) for e in entries})
    assert vr2.rates == {"llm_4of4": 0.5, "llm_1of4": 1.0} and vr2.on_universe(entries, NOW + 1) == 0
    # the group grows: q does not change (a key is drawn iff its own u < q, whenever it arrives)
    more = [rel(f"n{i}") for i in range(40)]
    extra = [entry(r, "pair|llm_4of4|10k+") for r in more]
    n = vr2.on_universe([*entries, *extra], NOW + 2)
    assert n == sum(sample_u(vr.seed, f"k:{r.id}") < 0.5 for r in more)
    assert len(store.query("SELECT * FROM obs_verify_sample_rates")) == 2  # no new rate row
    # an explicit command changes it, as an appended row in force from then on
    set_sample_rate(store, "llm_4of4", 0.75, NOW + 3)
    assert load_sample_rates(store)["llm_4of4"] == 0.75
    assert [r["reason"] for r in store.query("SELECT reason FROM obs_verify_sample_rates ORDER BY id")][-1] == "command"


def test_code_layer_relationships_are_requested_and_partitions_are_exempt(tmp_path):
    store, vr = make(tmp_path)
    ladder = rel("ladder", source="code:ladder")  # code layer, not exchange-defined: requested
    part = Relationship(id="part", kind=RelationshipKind.NEGRISK_PARTITION, title="part", source="auto:negrisk",
                        markets=[RelationshipMarket(alias=a, condition_id=f"part-{a}") for a in "AB"],
                        constraints=["at_most_one(A, B)"])
    vr.set_definitions({"ladder": evaluator(ladder), "part": evaluator(part)})
    for rid in ("ladder", "part"):
        vr.on_near(rid, Gap(0.01, (), 1.0), NOW)
        vr.on_window_open(rid, 1, -0.01, 1.0, NOW + 1)
    vr.on_universe([entry(ladder, "ladder|code|10k+", provenance="code"),
                    entry(part, "partition|code|10k+", provenance="code")], NOW + 2)
    got = requests(store)
    assert {(g["rid"], g["trigger"]) for g in got} == {("ladder", NEAR), ("ladder", OPEN), ("ladder", SAMPLE)}
    assert next(g for g in got if g["trigger"] == SAMPLE)["sample_group"] == "code"
    assert vr.counters()["panel_partitions_skipped"] == 1


def test_relationships_sharing_a_panel_key_are_drawn_together(tmp_path):
    store, vr = make(tmp_path, verify_sample_per_group=1)
    a, b = rel("a"), rel("b", constraints=("B -> A",))
    vr.on_universe([entry(a, "s|llm_1of4|<1k", key="k"), entry(b, "s|llm_1of4|<1k", key="k")], NOW)
    assert sorted(r["rid"] for r in requests(store)) == ["a", "b"]


def test_one_request_per_relationship_and_trigger_unless_the_definition_changes(tmp_path):
    store, vr = make(tmp_path)
    r = rel("r")
    vr.set_definitions({"r": evaluator(r)})
    gap = Gap(0.01, ("t",), 12.0)
    vr.on_near("r", gap, NOW)
    vr.on_near("r", Gap(-0.02, ("t",), 5.0), NOW + 10)
    vr.on_window_open("r", 7, -0.02, 5.0, NOW + 20)
    vr.on_window_open("r", 8, -0.03, 5.0, NOW + 30)
    got = requests(store)
    assert [(g["trigger"], g["requested_ms"], g["window_id"], g["gap_at_request"], g["size_at_request"])
            for g in got] == [(NEAR, NOW, None, 0.01, 12.0), (OPEN, NOW + 20, 7, -0.02, 5.0)]
    assert got[0]["def_hash"] == definition_hash(r) and got[0]["session_id"] == 1
    # an unchanged evaluator keeps the hash; a re-saved relationship with new constraints asks again
    vr.set_definitions({"r": evaluator(rel("r"))})
    vr.on_near("r", gap, NOW + 40)
    assert len(requests(store)) == 2
    changed = rel("r", constraints=("B -> A",))
    vr.set_definitions({"r": evaluator(changed)})
    vr.on_near("r", gap, NOW + 50)
    vr.on_window_open("r", 9, -0.01, 1.0, NOW + 60)
    got = requests(store)
    assert [(g["trigger"], g["def_hash"]) for g in got[2:]] == [(NEAR, definition_hash(changed)),
                                                                 (OPEN, definition_hash(changed))]
    # a restart remembers what was requested
    vr2 = VerifyRequests(Settings(), store, session_id=2)
    vr2.set_definitions({"r": evaluator(changed)})
    vr2.on_near("r", gap, NOW + 70)
    assert len(requests(store)) == 4 and vr2.uid == vr.uid
    assert store.query("SELECT value FROM obs_meta WHERE key = ?", (UID_KEY,))[0][0] == vr.uid
    # an exchange-defined negRisk partition is never requested (a code ladder is: see below)
    code = Relationship(id="code", kind=RelationshipKind.NEGRISK_PARTITION, title="p", source="auto:negrisk",
                        markets=[RelationshipMarket(alias=a, condition_id=f"code-{a}") for a in "AB"],
                        constraints=["at_most_one(A, B)"])
    vr2.set_definitions({"code": evaluator(code)})
    vr2.on_near("code", gap, NOW)
    vr2.on_window_open("code", 1, None, None, NOW)
    assert len(requests(store)) == 4


def test_definition_hash_ignores_order_and_title():
    a = rel("r", members=("A", "B"), constraints=("A -> B", "at_most_one(A, B)"))
    b = rel("r", members=("B", "A"), constraints=("at_most_one(A, B)", "A -> B"))
    b.title = "other wording"
    assert definition_hash(a) == definition_hash(b) != definition_hash(rel("r", constraints=("B -> A",)))


def test_requests_off(tmp_path):
    store, vr = make(tmp_path, verify_requests=False)
    vr.set_definitions({"r": evaluator(rel("r"))})
    vr.on_near("r", Gap(0.0, (), 1.0), NOW)
    assert vr.on_universe([entry(rel("r"), "s")], NOW) == 0
    assert requests(store) == []


def test_observer_writes_near_and_open_requests(tmp_path):
    env = make_env(tmp_path)
    # the environment's relationship is a negRisk partition, exempt: treat it as any other here
    assert env.obs.verify._info["rel"].code
    env.obs.verify._info["rel"].code = False
    observe_env(env)
    set_c(env, 0.25)
    observe_env(env)
    got = requests(env.store)
    triggers = [g["trigger"] for g in got]
    assert triggers.count(NEAR) == 1 and triggers.count(OPEN) == 1
    opened = next(g for g in got if g["trigger"] == OPEN)
    window = env.store.query("SELECT id, opened_ms FROM obs_windows")[0]
    assert (opened["window_id"], opened["requested_ms"]) == (window["id"], window["opened_ms"])
    assert opened["gap_at_request"] < 0
    observe_env(env)
    assert len(requests(env.store)) == 2  # once per trigger
    c = env.obs.counters()
    assert (c["requests_near"], c["requests_open"]) == (1, 1)


def test_runtime_hands_the_universe_entries_to_the_observer():
    seen = []
    fake = SimpleNamespace(observer=SimpleNamespace(on_universe_entries=lambda e, now: seen.append((e, now))),
                           _error=lambda what: seen.append(what))
    u = SimpleNamespace(entries=["a"], untracked_panel=["b"])
    ObserveRuntime._verify_universe(fake, u, 5)
    assert seen == [(["a", "b"], 5)]
    ObserveRuntime._verify_universe(SimpleNamespace(observer=object()), u, 5)  # an observer without the hook


def test_migration_from_schema_4_adds_the_tables_if_missing(tmp_path):
    path = tmp_path / "observe.db"
    conn = sqlite3.connect(path)
    conn.executescript(SCHEMA)  # the base schema (obs_vpositions without awaiting_ms)
    conn.execute("INSERT INTO obs_meta VALUES ('schema_version', '4')")
    conn.execute("INSERT INTO obs_vpositions (relationship_id, opened_ms) VALUES ('r', 1)")
    conn.commit()
    conn.close()
    store = ObservationStore(path)
    tables = {r[0] for r in store.query("SELECT name FROM sqlite_master")}
    assert {"obs_verify_requests", "obs_rel_truth", "obs_verify_requests_key"} <= tables
    assert "awaiting_ms" in {r["name"] for r in store.query("PRAGMA table_info(obs_vpositions)")}
    assert store.query("SELECT value FROM obs_meta WHERE key = 'schema_version'")[0][0] == str(SCHEMA_VERSION)
    assert store.query("SELECT relationship_id, awaiting_ms FROM obs_vpositions")[0][:] == ("r", None)
    store.close()
    again = ObservationStore(path)  # idempotent
    assert "awaiting_ms" in again.columns["obs_vpositions"]
    again.close()
