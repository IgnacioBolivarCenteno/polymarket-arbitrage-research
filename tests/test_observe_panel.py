"""The core panel (apab.observe.panel, the panel mode of select_universe), the obs_universe change
log, the schema-2 migration and `apab panel`."""

from __future__ import annotations

import dataclasses
import json
import math
import sqlite3

import pytest
from pydantic import ValidationError
from typer.testing import CliRunner

from apab.arb.detector import parse_end_ms
from apab.config import GeneralSettings, Settings
from apab.models import Event, Market, Relationship, RelationshipKind, RelationshipMarket, RelationshipStatus
from apab.observe.coverage import universe_at
from apab.observe.panel import (
    Candidate,
    FrameRow,
    PanelRates,
    PanelRatesLowered,
    PanelState,
    StickyFillPolicy,
    TrackerState,
    liquidity_tier,
    panel_key,
    panel_u,
    plan_rates,
    provenance_from_source,
    provenance_group,
    shape_of,
)
from apab.observe.store import SCHEMA_VERSION, ObservationStore
from apab.observe.universe import select_universe

NOW_MS = parse_end_ms("2026-11-08T00:00:00Z")
FAR = "2026-11-20T00:00:00Z"
SEED = "test-seed"


# ------------------------------------------------------------------------------------- hash and strata


def test_u_is_deterministic_exact_and_uniform_within_binomial_bounds():
    ids = [f"llm-{i:06d}" for i in range(20_000)]
    us = [panel_u(SEED, r) for r in ids]
    assert us == [panel_u(SEED, r) for r in ids]  # stable across calls / restarts
    assert all(0.0 <= u < 1.0 and (u * 2**52).is_integer() for u in us)  # exact multiples of 2**-52
    assert panel_u("other", ids[0]) != us[0]
    for pi in (0.01, 0.1, 0.5):
        n = sum(u < pi for u in us)
        sd = math.sqrt(len(us) * pi * (1 - pi))
        assert abs(n - len(us) * pi) < 5 * sd, (pi, n)


def test_raising_a_rate_only_adds_members():
    ids = [f"r{i}" for i in range(5000)]
    small = {r for r in ids if panel_u(SEED, r) < 0.05}
    large = {r for r in ids if panel_u(SEED, r) < 0.2}
    assert small < large and len(large) > 3 * len(small)


def test_provenance_groups_shapes_and_tiers():
    assert [provenance_group(x) for x in ("code", "code+llm", "llm_4_of_4", "llm_4of4", "llm_3_of_4", "llm_2_of_4",
                                          "llm_1_of_4", "import:opus", "", None, "llm_0_of_4", "???")] == [
        "code", "code+llm", "llm_4of4", "llm_4of4", "llm_2-3of4", "llm_2-3of4", "llm_1of4", "import:opus",
        "unknown", "unknown", "unknown", "unknown"]
    assert provenance_from_source("code:ladder") == "code" and provenance_from_source("auto:negrisk") == "code"
    assert provenance_from_source("llm:some-model") == "unknown"  # the source alone does not count the votes
    assert provenance_from_source("import:x") == "import:x"
    assert shape_of(RelationshipKind.NEGRISK_PARTITION, "auto:negrisk", {}, 5) == "partition"
    assert shape_of(RelationshipKind.INTRA_EVENT, "code:ladder", {}, 4) == "ladder"
    assert shape_of(RelationshipKind.CROSS_EVENT, "llm:m", {}, 2) == "pair"
    assert shape_of(RelationshipKind.CROSS_EVENT, "llm:m", {}, 3) == "other"
    assert [liquidity_tier(x) for x in (None, 0, 999.9, 1000, 9999, 10_000, float("nan"))] == [
        "<1k", "<1k", "<1k", "1k-10k", "1k-10k", "10k+", "<1k"]


def test_rates_match_exact_then_patterns_in_config_order_then_default():
    rates = PanelRates({"pair|code|10k+": 0.9, "*|import:*|*": 1.0, "pair|*|*": 0.2, "partition|*": 0.3,
                        "default": 0.05})
    assert rates.rate("pair|code|10k+") == 0.9  # exact
    assert rates.rate("pair|import:opus|<1k") == 1.0  # the first matching pattern wins (census of imports)
    assert rates.rate("pair|llm_4of4|<1k") == 0.2
    assert rates.rate("partition|code|1k-10k") == 0.3  # missing trailing parts are "*"
    assert rates.rate("other|unknown|<1k") == 0.05
    assert PanelRates({"pair|*|*": 0.5}).rate("ladder|code|<1k") == 0.0  # no default: no member
    for bad in ({"pair|*|*": 1.5}, {"a|b|c|d": 0.1}, {"pair||*": 0.1}, {"pair": float("nan")}):
        with pytest.raises(ValueError):
            PanelRates(bad)
    with pytest.raises(ValidationError):
        Settings(observe={"panel_rates": {"x|y|z|w": 0.1}})


def test_lowering_a_rate_or_changing_the_seed_is_refused_unless_forced():
    st = PanelState(seed=SEED)
    st.apply_config(PanelRates({"default": 0.2}), SEED)
    st.decide("r1", lambda: "pair|code|<1k", NOW_MS)
    assert st.pi("pair|code|<1k") == 0.2
    assert st.apply_config(PanelRates({"default": 0.3}), SEED) == [("pair|code|<1k", 0.2, 0.3)]  # raising: fine
    with pytest.raises(PanelRatesLowered) as exc:
        st.apply_config(PanelRates({"default": 0.1}), SEED)
    assert exc.value.lowered == [("pair|code|<1k", 0.3, 0.1)] and "--force" in str(exc.value)
    with pytest.raises(PanelRatesLowered):
        st.apply_config(PanelRates({"default": 0.3}), "another-seed")
    assert st.pi("pair|code|<1k") == 0.3  # nothing changed by the refusals
    st.apply_config(PanelRates({"default": 0.1}), SEED, force=True)
    assert st.pi("pair|code|<1k") == 0.1


# ------------------------------------------------------------------------------------- tracker policy


def test_sticky_fill_by_ascending_cost_shared_tokens_counted_once():
    pol = StickyFillPolicy()
    a = Candidate("a", frozenset({"p1", "p2", "x1", "x2"}), 0.5)  # 2 new tokens (p1, p2 are the panel's)
    b = Candidate("b", frozenset({"y1", "y2", "y3", "y4"}), 0.1)  # 4
    c = Candidate("c", frozenset({"x1", "x2"}), 0.9)  # 2, but the same as a's: free once a is in
    d = Candidate("d", frozenset({"z1", "z2", "z3"}), 0.2)  # 3
    state = TrackerState(base_tokens=frozenset({"p1", "p2"}))
    assert pol.choose([a, b, c, d], 5, state) == {"a", "c", "d"}  # 2 + 0 + 3; b (4) no longer fits
    # sticky: once chosen, b stays while it fits, even though cheaper ones arrive
    state = TrackerState(chosen={"b"}, base_tokens=frozenset({"p1", "p2"}))
    e = Candidate("e", frozenset({"w1", "w2"}), 0.0)
    assert pol.choose([a, b, e], 6, state) == {"b", "e"}  # b first (4), then e (2, lower hash than a's 2)
    assert pol.choose([a, b, e], 3, state) == {"e"}  # b no longer fits: dropped; then by cost and hash
    assert pol.choose([], 10, state) == set()


# ------------------------------------------------------------------------------------- plan


def synthetic_frame(sizes: dict[str, int], *, markets_per_rel: int = 2, shared: int = 0) -> list[FrameRow]:
    rows = []
    for s, n in sizes.items():
        for i in range(n):
            rid = f"{s}-{i}"
            cids = [f"{rid}-m{j}" for j in range(markets_per_rel)]
            if shared and i % 2:
                cids[0] = f"{s}-shared-{i % shared}"
            rows.append(FrameRow(rid, s, frozenset(cids), frozenset(f"{c}-{o}" for c in cids for o in "YN")))
    return rows


def test_plan_gives_equal_precision_and_fits_the_budget_with_the_real_hash():
    frame = synthetic_frame({"pair|code|10k+": 4000, "pair|llm_4of4|<1k": 400, "ladder|code|1k-10k": 40}, shared=50)
    plan = plan_rates(frame, 2000, SEED)
    rates = plan["rates"]
    assert plan["panel_tokens"] <= 2000
    assert plan["panel_tokens"] > 1800  # close to the budget (bisection)
    assert rates["ladder|code|1k-10k"] > rates["pair|llm_4of4|<1k"] > rates["pair|code|10k+"]  # small strata higher
    by = {s["stratum"]: s for s in plan["strata"]}
    # equal precision: about the same expected number of members per stratum (a census caps the small one)
    expected = [by[s]["expected_members"] for s in ("pair|code|10k+", "pair|llm_4of4|<1k")]
    assert abs(expected[0] - expected[1]) < 1.0 + 1e-6 * expected[0]
    assert by["ladder|code|1k-10k"]["pi"] == 1.0  # census
    assert by["pair|code|10k+"]["relationships"] == 4000 and by["pair|code|10k+"]["tokens"] < 4000 * 4
    assert all(round(p, 4) == p for p in rates.values())
    # members counted with the real hash
    for s in by.values():
        assert s["members"] == sum(1 for r in frame if r.stratum == s["stratum"] and panel_u(SEED, r.relationship_id)
                                   < s["pi"])
    assert plan["expected_panel_tokens"] > 0
    whole = plan_rates(frame, 10**9, SEED)
    assert set(whole["rates"].values()) == {1.0}


# ------------------------------------------------------------------------------------- selection


class Catalog:
    """A synthetic relationship table (the read-only Database methods the universe uses)."""

    def __init__(self):
        self.rels: dict[str, Relationship] = {}
        self.events: dict[str, Event] = {}
        self.markets: dict[str, Market] = {}

    def list_relationships(self, status=None, kind=None):
        wanted = None if status is None else {RelationshipStatus(s) for s in status}
        return [dataclasses.replace(r) for r in sorted(self.rels.values(), key=lambda r: r.id)
                if wanted is None or r.status in wanted]

    def list_events(self, active_only=True, neg_risk=None):
        return [e for e in self.events.values() if neg_risk is None or e.neg_risk == neg_risk]

    def get_event(self, event_id):
        return self.events.get(event_id)

    def get_markets(self, condition_ids):
        return {c: dataclasses.replace(self.markets[c]) for c in condition_ids if c in self.markets}

    def event(self, eid: str, liquidity: float, *, neg_risk=False, closed=False, tags=()) -> None:
        self.events[eid] = Event(event_id=eid, slug=eid, title=eid, neg_risk=neg_risk, liquidity=liquidity,
                                 volume=liquidity * 3, closed=closed, tags=tuple(tags))

    def market(self, cid: str, eid: str, **kw) -> None:
        self.markets[cid] = Market(condition_id=cid, question=cid, yes_token_id=f"{cid}-Y", no_token_id=f"{cid}-N",
                                   event_id=eid, end_date=FAR, created_at="2026-10-01T00:00:00Z", **kw)

    def pair(self, rid: str, a: str, b: str, *, source="llm:m") -> Relationship:
        rel = Relationship(id=rid, kind=RelationshipKind.CROSS_EVENT, title=rid,
                           markets=[RelationshipMarket("a", a), RelationshipMarket("b", b)],
                           constraints=["implies(a, b)"], status=RelationshipStatus.VERIFIED, source=source,
                           created_at="2026-11-01T12:00:00+00:00")
        self.rels[rid] = rel
        return rel

    def partition(self, eid: str, k: int, liquidity: float) -> Relationship:
        self.event(eid, liquidity, neg_risk=True)
        cids = [f"{eid}-m{i}" for i in range(k)]
        for c in cids:
            self.market(c, eid, neg_risk=True)
        rel = Relationship(id=f"nr-{eid}", kind=RelationshipKind.NEGRISK_PARTITION, title=eid,
                           markets=[RelationshipMarket(f"m{i}", c) for i, c in enumerate(cids)],
                           constraints=[f"exactly_one({', '.join(f'm{i}' for i in range(k))})"],
                           status=RelationshipStatus.VERIFIED, source="auto:negrisk", verification={"event_id": eid})
        self.rels[rel.id] = rel
        return rel


def world(n_pairs: int = 400, n_partitions: int = 30) -> Catalog:
    cat = Catalog()
    for i in range(60):
        cat.event(f"E{i}", [500.0, 5_000.0, 50_000.0][i % 3], tags=[f"tag{i % 4}"])
    for i in range(240):
        cat.market(f"c{i}", f"E{i % 60}")
    for i in range(n_pairs):
        cat.pair(f"llm-{i:04d}", f"c{i % 240}", f"c{(i * 7 + 1) % 240}", source="code:number" if i % 5 == 0 else "llm:m")
    for i in range(n_partitions):
        cat.partition(f"P{i}", 3, [500.0, 5_000.0, 50_000.0][i % 3])
    return cat


def panel_settings(**observe) -> Settings:
    return Settings(observe={"statuses": ["verified", "active"], "panel_seed": SEED,
                             "panel_rates": {"partition|*|*": 0.5, "pair|code|*": 1.0, "default": 0.25},
                             "max_markets": 120, **observe})


def test_panel_members_are_the_hash_sample_and_always_tracked():
    cat = world()
    settings = panel_settings()
    state = PanelState(seed=SEED)
    u = select_universe(cat, settings, NOW_MS, panel=state)
    rates = PanelRates(settings.observe.panel_rates)
    expected = {rid for rid, d in state.decisions.items() if d.u < rates.rate(d.stratum)}
    tracked_panel = {e.relationship.id for e in u.entries if e.panel}
    assert tracked_panel == expected and len(expected) > 50
    for e in u.entries:
        assert e.pi == rates.rate(e.panel_stratum)  # the inclusion probability in force, stored with the row
        assert e.stratum == ("sample" if e.panel else ("top" if e.panel_stratum.startswith("partition") else "ai"))
        assert e.markets_created_ms[0] == parse_end_ms("2026-10-01T00:00:00Z")
        assert e.rel_created_ms == (None if e.panel_stratum.startswith("partition") else
                                    parse_end_ms("2026-11-01T12:00:00Z"))
    # strata: shape x provenance x the tier of the LEAST liquid member event
    # llm-0001: c1 (event E1: 5k) and c8 (E8: 50k): the least liquid
    assert state.decisions["llm-0001"].stratum == "pair|unknown|1k-10k"
    assert state.decisions["llm-0000"].stratum.startswith("pair|code|")
    assert all(e.provenance == ("code" if "|code|" in e.panel_stratum else "unknown") for e in u.entries
               if e.panel_stratum.startswith("pair"))
    # the extended set fills what is left of 2 x max_markets tokens; the panel is counted first
    assert u.capacity_tokens == 240
    assert len(u.tradeable_markets()) * 2 <= max(u.capacity_tokens, u.panel_tokens)
    assert any(not e.panel for e in u.entries)
    assert u.skipped.get("budget", 0) > 0 and all(u.left_out[r] == "budget" for r in
                                                  set(state.decisions) - {x.relationship.id for x in u.entries})
    counts = u.counts()["panel"]
    assert counts["members"] == len(expected) and counts["tracked"] == len(expected)
    # unsaved decisions and rates for the store
    rates_new, decisions_new = state.take_unsaved()
    assert set(decisions_new) == set(state.decisions) and rates_new


def test_membership_is_stable_across_restarts_and_catalog_changes_and_new_relationships_get_the_same_rule():
    cat = world()
    settings = panel_settings()
    first = PanelState(seed=SEED)
    u1 = select_universe(cat, settings, NOW_MS, panel=first)
    members = {e.relationship.id for e in u1.entries if e.panel}
    # a restart without the recorded panel, same catalog: the same panel (pure hash)
    again = select_universe(cat, settings, NOW_MS, panel=PanelState(seed=SEED))
    assert {e.relationship.id for e in again.entries if e.panel} == members
    # the catalog changes: liquidity moves every event to another tier, new relationships appear
    stored = {"seed": SEED, "rates": dict(first.rates),
              "decisions": {r: (d.stratum, d.u, d.first_ms, d.key) for r, d in first.decisions.items()}}
    for ev in cat.events.values():
        ev.liquidity = 1e6 if ev.liquidity < 1000 else 10.0
    for i in range(400, 700):
        cat.pair(f"llm-{i:04d}", f"c{i % 240}", f"c{(i * 3 + 2) % 240}")
    restarted = PanelState.from_stored(stored, seed=SEED)
    restarted.apply_config(PanelRates(settings.observe.panel_rates), SEED)
    u2 = select_universe(cat, settings, NOW_MS + 86_400_000, panel=restarted)
    members2 = {e.relationship.id for e in u2.entries if e.panel}
    old_ids = set(first.decisions)
    assert members2 & old_ids == members  # nobody left, nobody joined among the known ones
    assert all(restarted.decisions[r].stratum == first.decisions[r].stratum for r in old_ids)  # strata frozen
    new = {r for r in restarted.decisions if r not in old_ids}
    assert len(new) == 300
    assert members2 - old_ids == {r for r in new if restarted.decisions[r].u < restarted.pi(restarted.decisions[r].stratum)}


def test_raising_a_rate_adds_members_lowering_is_refused():
    cat = world()
    state = PanelState(seed=SEED)
    u1 = select_universe(cat, panel_settings(), NOW_MS, panel=state)
    m1 = {e.relationship.id for e in u1.entries if e.panel}
    state.apply_config(PanelRates({"partition|*|*": 0.5, "pair|code|*": 1.0, "default": 0.5}), SEED)
    u2 = select_universe(cat, panel_settings(panel_rates={"partition|*|*": 0.5, "pair|code|*": 1.0, "default": 0.5}),
                         NOW_MS, panel=state)
    m2 = {e.relationship.id for e in u2.entries if e.panel}
    assert m1 < m2
    with pytest.raises(PanelRatesLowered):
        state.apply_config(PanelRates({"default": 0.1}), SEED)


def test_a_panel_larger_than_the_capacity_is_tracked_whole_and_the_extended_set_is_empty():
    cat = world()
    state = PanelState(seed=SEED)
    u = select_universe(cat, panel_settings(max_markets=5), NOW_MS, panel=state)
    assert u.panel_tokens > u.capacity_tokens == 10
    panel = {e.relationship.id for e in u.entries if e.panel}
    assert panel == {r for r in state.decisions if state.member(r)}
    panel_tokens = {t for e in u.entries if e.panel for rm in e.relationship.markets
                    for t in (f"{rm.condition_id}-Y", f"{rm.condition_id}-N")}
    for e in u.entries:  # the extended set takes only what costs no new token
        if not e.panel:
            assert {f"{rm.condition_id}-{o}" for rm in e.relationship.markets for o in "YN"} <= panel_tokens


def test_a_panel_member_that_cannot_be_tracked_is_recorded_untracked():
    cat = world(n_pairs=40, n_partitions=0)
    state = PanelState(seed=SEED)
    settings = panel_settings(panel_rates={"default": 1.0})
    for c in ("c3", "c22"):  # members of llm-0003 (c3, c22)
        cat.markets[c].closed = True
    u = select_universe(cat, settings, NOW_MS, panel=state)
    assert "llm-0003" in {e.relationship.id for e in u.untracked_panel}
    assert u.left_out["llm-0003"] == "market_closed"
    rows = {r["relationship_id"]: r for r in u.record_rows()}
    assert rows["llm-0003"]["tracked"] == 0 and rows["llm-0003"]["panel"] == 1 and rows["llm-0003"]["pi"] == 1.0
    assert rows["llm-0004"]["tracked"] == 1


def test_provenance_summary_is_used_when_the_database_has_it():
    cat = world(n_pairs=10, n_partitions=0)
    summary = {"llm-0001": {"label": "llm_3_of_4"}, "llm-0002": {"label": "code+llm"}}
    cat.provenance_summary = lambda: summary  # what discovery adds to Database
    state = PanelState(seed=SEED)
    u = select_universe(cat, panel_settings(panel_rates={"default": 1.0}), NOW_MS, panel=state)
    by = {e.relationship.id: e for e in u.entries}
    assert by["llm-0001"].provenance == "llm_2-3of4" and "|llm_2-3of4|" in by["llm-0001"].panel_stratum
    assert by["llm-0002"].provenance == "code+llm"
    assert by["llm-0003"].provenance == "unknown"  # not in the summary: from its source


def test_legacy_selection_rows_carry_the_new_columns():
    cat = world(n_pairs=5, n_partitions=2)
    u = select_universe(cat, Settings(observe={"statuses": ["verified"]}), NOW_MS)
    assert {e.stratum for e in u.entries} <= {"top", "sample", "ai"}
    row = u.record_rows()[0]
    assert row["panel"] == 0 and row["pi"] == 0.0 and row["tracked"] == 1 and row["panel_stratum"].count("|") == 2
    assert set(u.rows()[0]) == {"relationship_id", "kind", "stratum", "k", "event_id", "event_liquidity", "event_volume"}


# ------------------------------------------------------------------------------------- store: change log


def urow(rid: str, **kw) -> dict:
    return {"relationship_id": rid, "kind": "cross_event", "stratum": "ai", "k": 2, "event_id": "E", "panel": 0,
            "pi": 0.0, "panel_stratum": "pair|code|<1k", "tracked": 1, "event_liquidity": 10.0, **kw}


def test_universe_change_log_writes_only_changed_rows_and_rebuilds_the_state_at_any_time(tmp_path):
    path = tmp_path / "observe.db"
    store = ObservationStore(path)
    sid = store.start_session(apab_version="t", settings={}, started_ms=0)
    many = [urow(f"r{i}") for i in range(1000)]
    assert store.record_universe(sid, many, 100) == 1000
    assert store.record_universe(sid, [dict(r, event_liquidity=99.0) for r in many], 200) == 0  # liquidity moves
    changed = [dict(r, tracked=0) if r["relationship_id"] == "r5" else r for r in many[:-1]] + [urow("new")]
    assert store.record_universe(sid, changed, 300) == 2  # r5 changed, "new" added (r999 left: closed)
    store.flush()
    assert store.query("SELECT COUNT(*) FROM obs_universe")[0][0] == 1002
    at150 = universe_at(path, sid, 150)
    assert len(at150) == 1000 and at150["r5"]["tracked"] == 1
    at300 = universe_at(path, sid, 300)
    assert len(at300) == 1000 and "r999" not in at300 and at300["r5"]["tracked"] == 0 and "new" in at300
    store.close_universe(sid, 400)
    store.flush()
    assert universe_at(path, sid, 400) == {}
    store.close()
    # what the study reads (the latest row of each relationship) still works on the change log
    conn = sqlite3.connect(path)
    rows = dict(conn.execute("SELECT relationship_id, tracked FROM obs_universe GROUP BY relationship_id "
                             "HAVING loaded_ms = MAX(loaded_ms)").fetchall())
    conn.close()
    assert rows["r5"] == 0 and len(rows) == 1001


SCHEMA_2_UNIVERSE = """
CREATE TABLE obs_meta (key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE obs_sessions (id INTEGER PRIMARY KEY, started_ms INTEGER NOT NULL, ended_ms INTEGER, end_reason TEXT,
    apab_version TEXT, settings TEXT, universe TEXT, counters TEXT);
CREATE TABLE obs_universe (session_id INTEGER NOT NULL, relationship_id TEXT NOT NULL, kind TEXT, stratum TEXT,
    k INTEGER, event_id TEXT, event_liquidity REAL, event_volume REAL, loaded_ms INTEGER NOT NULL);
CREATE INDEX obs_universe_session ON obs_universe (session_id, loaded_ms);
INSERT INTO obs_meta VALUES ('schema_version', '2');
INSERT INTO obs_sessions (id, started_ms, ended_ms, end_reason) VALUES (1, 0, 1000, 'stopped');
INSERT INTO obs_universe VALUES (1, 'a', 'cross_event', 'ai', 2, 'E', 1.0, 2.0, 100);
INSERT INTO obs_universe VALUES (1, 'b', 'cross_event', 'ai', 2, 'E', 1.0, 2.0, 100);
INSERT INTO obs_universe VALUES (1, 'a', 'cross_event', 'top', 2, 'E', 1.0, 2.0, 500);
"""


def test_migration_from_a_schema_2_database_keeps_old_rows_readable(tmp_path):
    path = tmp_path / "observe.db"
    conn = sqlite3.connect(path)
    conn.executescript(SCHEMA_2_UNIVERSE)
    conn.close()
    for _ in range(2):  # idempotent
        store = ObservationStore(path)
        cols = {r["name"] for r in store.query("PRAGMA table_info(obs_universe)")}
        assert {"panel", "pi", "panel_stratum", "provenance", "rel_created_ms", "markets_created_first_ms",
                "markets_created_last_ms", "tracked", "valid_from_ms", "valid_to_ms"} <= cols
        tables = {r[0] for r in store.query("SELECT name FROM sqlite_master WHERE type = 'table'")}
        assert {"obs_panel", "obs_panel_rates", "obs_coverage", "obs_rel_daily"} <= tables
        assert store.query("SELECT value FROM obs_meta WHERE key = 'schema_version'")[0][0] == str(SCHEMA_VERSION)
        assert store.query("SELECT COUNT(*) FROM obs_universe")[0][0] == 3
        store.close()
    # the old session's snapshots: the last load at or before the time
    assert {r: v["stratum"] for r, v in universe_at(path, 1, 200).items()} == {"a": "ai", "b": "ai"}
    assert {r: v["stratum"] for r, v in universe_at(path, 1, 600).items()} == {"a": "top"}
    assert universe_at(path, 1, 50) == {}


def test_panel_round_trips_through_the_store(tmp_path):
    store = ObservationStore(tmp_path / "observe.db")
    st = PanelState(seed=SEED)
    st.apply_config(PanelRates({"default": 0.3}), SEED)
    st.decide("r1", lambda: "pair|code|<1k", 5)
    st.pi("pair|code|<1k")
    rates, decisions = st.take_unsaved()
    store.save_panel(seed=st.seed, rates=rates, decisions=decisions, session_id=1, now_ms=5)
    assert store.load_panel()["decisions"]["r1"][0] == "pair|code|<1k"  # buffered rows count
    store.flush()
    loaded = PanelState.from_stored(store.load_panel(), seed="ignored-when-stored")
    assert loaded.seed == SEED and loaded.rates == {"pair|code|<1k": 0.3}
    assert loaded.decisions["r1"].u == panel_u(SEED, "r1")
    store.close()


# ------------------------------------------------------------------------------------- CLI


def cli_world(tmp_path):
    from apab.storage.db import Database

    data = tmp_path / "data"
    db = Database(data / "apab.db")
    cat = world(n_pairs=120, n_partitions=6)
    db.upsert_events(cat.events.values())
    db.upsert_markets(cat.markets.values())
    for rel in cat.rels.values():
        db.save_relationship(rel)
    db.close()
    cfg = tmp_path / "config.toml"

    def write(rates: dict) -> None:
        body = ", ".join(f'"{k}" = {v}' for k, v in rates.items())
        cfg.write_text(f'[general]\ndata_dir = "{data}"\ndb_path = "{data / "apab.db"}"\n'
                       f'[observe]\nstatuses = ["verified"]\npanel_seed = "{SEED}"\npanel_rates = {{{body}}}\n')

    return cfg, write


def test_cli_plan_show_and_rates(tmp_path):
    import apab.cli as cli

    cfg, write = cli_world(tmp_path)
    write({"default": 0.2})
    run = CliRunner()
    res = run.invoke(cli.app, ["--config", str(cfg), "panel", "plan", "--budget-tokens", "200", "--json"])
    assert res.exit_code == 0, res.output
    plan = json.loads(res.output)
    assert plan["relationships"] == 126 and plan["panel_tokens"] <= 200
    assert plan["toml"].startswith("panel_rates = {")
    res = run.invoke(cli.app, ["--config", str(cfg), "panel", "plan", "--budget-tokens", "200"])
    assert res.exit_code == 0 and "proposed panel" in res.output and "panel_rates = {" in res.output
    assert "no panel recorded yet" in run.invoke(cli.app, ["--config", str(cfg), "panel", "show"]).output
    # a recorded panel: rates may go up, not down without --force
    store = ObservationStore(GeneralSettings(data_dir=str(tmp_path / "data")).data_dir + "/observe.db")
    store.save_panel(seed=SEED, rates={"pair|unknown|<1k": 0.2}, decisions={"llm-0001": ("pair|unknown|<1k",
                     panel_u(SEED, "llm-0001"), 1)}, session_id=1, now_ms=1)
    store.close()
    write({"default": 0.1})
    res = run.invoke(cli.app, ["--config", str(cfg), "panel", "rates"])
    assert res.exit_code == 1 and "--force" in res.output
    res = run.invoke(cli.app, ["--config", str(cfg), "panel", "rates", "--force"])
    assert res.exit_code == 0 and "LOWERED pair|unknown|<1k: 0.2 -> 0.1" in res.output
    write({"default": 0.5})
    res = run.invoke(cli.app, ["--config", str(cfg), "panel", "rates"])
    assert res.exit_code == 0 and "raised pair|unknown|<1k: 0.1 -> 0.5" in res.output
    show = json.loads(run.invoke(cli.app, ["--config", str(cfg), "panel", "show", "--json"]).output)
    assert show["seed"] == SEED and show["strata"][0]["pi"] == 0.5 and show["strata"][0]["relationships"] == 1


# ------------------------------------------------------------------------------------- stable panel key


def test_panel_key_is_the_event_for_partitions_and_the_market_set_otherwise():
    assert panel_key(RelationshipKind.NEGRISK_PARTITION, "E1", ["b", "a"]) == "event:E1"
    assert panel_key(RelationshipKind.CROSS_EVENT, None, ["b", "a"]) == "cross_event:a,b"
    assert panel_key(RelationshipKind.CROSS_EVENT, None, ["a", "b"]) != panel_key(RelationshipKind.INTRA_EVENT, None,
                                                                                ["a", "b"])


def _restart(state: PanelState, store: ObservationStore, settings: Settings) -> PanelState:
    rates, decisions = state.take_unsaved()
    store.save_panel(seed=state.seed, rates=rates, decisions=decisions, session_id=1, now_ms=NOW_MS)
    store.flush()
    st = PanelState.from_stored(store.load_panel(), seed=SEED)
    st.apply_config(PanelRates(settings.observe.panel_rates), SEED)
    return st


def test_a_partition_whose_event_gains_a_question_keeps_its_draw_stratum_and_membership(tmp_path):
    cat = Catalog()
    for i in range(40):
        cat.partition(f"P{i}", 3, 50_000.0)
    settings = panel_settings(panel_rates={"default": 0.5}, max_markets=1000)
    store = ObservationStore(tmp_path / "observe.db")
    state = PanelState(seed=SEED)
    u1 = select_universe(cat, settings, NOW_MS, panel=state)
    before = {e.relationship.id: e for e in u1.entries}
    assert any(e.panel for e in before.values()) and any(not e.panel for e in before.values())
    state = _restart(state, store, settings)  # the draw survives a restart through obs_panel.panel_key
    assert store.query("SELECT panel_key FROM obs_panel WHERE relationship_id = 'nr-P0'")[0][0] == "event:P0"
    for i in range(40):  # every event gains a question (and its liquidity falls a tier): new partition ids
        old = cat.rels.pop(f"nr-P{i}")
        cat.events[f"P{i}"].liquidity = 10.0
        cat.market(f"P{i}-m3", f"P{i}", neg_risk=True)
        cat.rels[f"nr2-P{i}"] = dataclasses.replace(
            old, id=f"nr2-P{i}", markets=[*old.markets, RelationshipMarket("m3", f"P{i}-m3")])
    u2 = select_universe(cat, settings, NOW_MS + 1, panel=state)
    after = {e.relationship.id: e for e in u2.entries}
    for i in range(40):
        a, b = before[f"nr-P{i}"], after[f"nr2-P{i}"]
        assert (b.panel, b.panel_stratum, b.panel_key) == (a.panel, a.panel_stratum, a.panel_key)
        assert b.panel_stratum.endswith("|10k+")  # fixed at the first sight of the KEY
        assert state.decisions[f"nr2-P{i}"].u == state.decisions[f"nr-P{i}"].u == panel_u(SEED, f"event:P{i}")
    rows = {r["relationship_id"]: r for r in u2.record_rows()}
    assert rows["nr2-P0"]["panel_key"] == "event:P0"
    store.close()


def test_an_llm_relationship_reworded_keeps_its_draw():
    cat = world(n_pairs=60, n_partitions=0)
    settings = panel_settings(panel_rates={"default": 0.5})
    state = PanelState(seed=SEED)
    u1 = select_universe(cat, settings, NOW_MS, panel=state)
    before = {e.relationship.id: e for e in u1.entries}
    for i in range(60):  # re-proposed with other wording: a new id over the same markets
        old = cat.rels.pop(f"llm-{i:04d}")
        cat.rels[f"llm-re{i:04d}"] = dataclasses.replace(old, id=f"llm-re{i:04d}", constraints=["not a or b"])
    u2 = select_universe(cat, settings, NOW_MS + 1, panel=state)
    after = {e.relationship.id: e for e in u2.entries if e.panel}
    assert {r.replace("re", "-", 1).replace("--", "-") for r in after} == {r for r, e in before.items() if e.panel}
    for i in range(60):
        assert state.decisions[f"llm-re{i:04d}"].u == state.decisions[f"llm-{i:04d}"].u
