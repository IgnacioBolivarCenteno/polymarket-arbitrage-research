"""Observe mode: universe selection (fake catalog) and the CLOB market-info cache units."""

from __future__ import annotations

import dataclasses
import math

import pytest

from apab.arb.detector import parse_end_ms
from apab.config import Settings
from apab.models import Event, Market, Relationship, RelationshipKind, RelationshipMarket, RelationshipStatus
from apab.monitor import (
    PersistentMarketInfoCache,
    apply_observed_market_infos,
    market_info_from_dict,
    market_info_to_dict,
)
from apab.observe import universe as universe_module
from apab.observe.universe import sample_key, select_universe
from apab.polymarket.clob import ClobMarketInfo
from apab.polymarket.reconcile import NOT_CHECKED

NOW_MS = parse_end_ms("2026-11-08T00:00:00Z")
DAY_MS = 86_400_000
FAR = "2026-11-20T00:00:00Z"  # 12 days out
VERY_FAR = "2027-06-01T00:00:00Z"


class FakeCatalog:
    """The read-only Database methods select_universe uses; every market load is logged."""

    def __init__(self):
        self.rels: list[Relationship] = []
        self.events: dict[str, Event] = {}
        self.markets: dict[str, Market] = {}
        self.market_loads: list[list[str]] = []
        self.event_lists = 0

    def list_relationships(self, status=None, kind=None):
        wanted = None if status is None else {RelationshipStatus(s) for s in status}
        return [r for r in self.rels if wanted is None or r.status in wanted]

    def list_events(self, active_only=True, neg_risk=None):
        self.event_lists += 1
        return [e for e in self.events.values() if neg_risk is None or e.neg_risk == neg_risk]

    def get_event(self, event_id):
        return self.events.get(event_id)

    def get_markets(self, condition_ids):
        ids = list(condition_ids)
        self.market_loads.append(ids)
        return {c: dataclasses.replace(self.markets[c]) for c in ids if c in self.markets}

    def loaded(self) -> set[str]:
        return {c for ids in self.market_loads for c in ids}

    def market(self, cid: str, eid: str, *, neg_risk=True, end_date=FAR, **kw) -> Market:
        m = Market(condition_id=cid, question=cid, yes_token_id=f"{cid}-Y", no_token_id=f"{cid}-N", event_id=eid,
                   neg_risk=neg_risk, end_date=end_date, **kw)
        self.markets[cid] = m
        return m

    def partition(self, eid: str, k: int, *, liquidity: float, volume: float = 0.0,
                  status=RelationshipStatus.VERIFIED, closed_members: int = 0, end_date=FAR,
                  event_closed: bool = False) -> Relationship:
        self.events[eid] = Event(event_id=eid, slug=eid, title=eid, neg_risk=True, liquidity=liquidity,
                                 volume=volume, closed=event_closed)
        cids = [f"{eid}-m{i}" for i in range(k)]
        for i, c in enumerate(cids):
            self.market(c, eid, end_date=end_date, closed=i < closed_members)
        aliases = [f"m{i}" for i in range(k)]
        rel = Relationship(id=f"nr-{eid}", kind=RelationshipKind.NEGRISK_PARTITION, title=eid,
                           markets=[RelationshipMarket(a, c) for a, c in zip(aliases, cids, strict=True)],
                           constraints=[f"exactly_one({', '.join(aliases)})"], status=status,
                           verification={"event_id": eid})
        self.rels.append(rel)
        return rel

    def cross(self, rid: str, cids: list[str], *, status=RelationshipStatus.ACTIVE,
              kind=RelationshipKind.CROSS_EVENT) -> Relationship:
        rel = Relationship(id=rid, kind=kind, title=rid,
                           markets=[RelationshipMarket(f"x{i}", c) for i, c in enumerate(cids)],
                           constraints=["implies(x0, x1)"], status=status)
        self.rels.append(rel)
        return rel


def observe_settings(**observe) -> Settings:
    # PROPOSED relationships are the "not in statuses" case of these tests (the pre-protocol
    # default); observe.statuses now defaults to proposed + verified + active.
    return Settings(observe={"statuses": ["verified", "active"], **observe})


def by_stratum(u) -> dict[str, list[str]]:
    out: dict[str, list[str]] = {"top": [], "sample": [], "ai": []}
    for e in u.entries:
        out[e.stratum].append(e.relationship.id)
    return out


# ------------------------------------------------------------------------------------- strata


def test_top_takes_the_most_liquid_partitions_until_its_share_is_used_and_the_rest_is_sampled():
    cat = FakeCatalog()
    cat.partition("A", 4, liquidity=900)
    cat.partition("B", 4, liquidity=800)
    cat.partition("C", 4, liquidity=700)  # does not fit the top share (8 + 4 > 10): ends the stratum
    cat.partition("D", 2, liquidity=600)
    cat.partition("E", 2, liquidity=50)  # below the sample floor
    u = select_universe(cat, observe_settings(max_markets=20, top_share=0.5, sample_min_event_liquidity_usd=100),
                        NOW_MS)
    strata = by_stratum(u)
    assert strata["top"] == ["nr-A", "nr-B"]
    assert sorted(strata["sample"]) == ["nr-C", "nr-D"]
    assert strata["ai"] == []
    assert u.budget_used == 14
    assert u.skipped == {"low_liquidity": 1}
    assert u.strata["nr-C"] == "sample"
    c = u.counts()
    assert c["strata"]["top"] == {"relationships": 2, "markets": 8}
    assert c["strata"]["sample"] == {"relationships": 2, "markets": 6}
    assert c["markets"] == 14 and c["tokens"] == 28 and c["max_markets"] == 20 and c["candidates"] == 5


def test_sample_follows_sha256_of_the_event_id_and_skips_what_does_not_fit():
    cat = FakeCatalog()
    sizes = {f"ev{i}": k for i, k in enumerate([3, 5, 2, 4, 6, 3, 2, 5])}
    for eid, k in sizes.items():
        cat.partition(eid, k, liquidity=5000)
    max_markets = 11
    u = select_universe(cat, observe_settings(max_markets=max_markets, top_share=0.0), NOW_MS)
    expected, used, skipped = [], 0, 0
    order = sorted(sizes, key=sample_key)
    for i, eid in enumerate(order):
        if max_markets - used < 2:
            skipped += len(order) - i  # the budget ran out before these were examined
            break
        if used + sizes[eid] > max_markets:
            skipped += 1
            continue
        used += sizes[eid]
        expected.append(f"nr-{eid}")
    strata = by_stratum(u)
    assert strata["top"] == []
    assert strata["sample"] == expected
    assert u.budget_used == used <= max_markets
    assert u.skipped.get("budget", 0) == skipped > 0
    # restart-stable: the same catalog gives the same universe; a new event slots in by its hash
    again = select_universe(cat, observe_settings(max_markets=max_markets, top_share=0.0), NOW_MS)
    assert again.signature() == u.signature()
    cat.partition("new-event", 2, liquidity=5000)
    grown = select_universe(cat, observe_settings(max_markets=100, top_share=0.0), NOW_MS)
    keys = [sample_key(e.event_id) for e in grown.entries]
    assert keys == sorted(keys)


def test_ai_stratum_is_outside_the_budget_and_statuses_and_kinds_filter():
    cat = FakeCatalog()
    cat.partition("A", 3, liquidity=10_000)
    cat.partition("P", 3, liquidity=20_000, status=RelationshipStatus.PROPOSED)  # not in statuses
    cat.market("x-1", "e1", neg_risk=False)
    cat.market("x-2", "e2", neg_risk=False)
    cat.events["e1"] = Event(event_id="e1", slug="e1", title="e1", liquidity=123.0, volume=7.0)
    cat.cross("ai-1", ["x-1", "x-2"])
    cat.cross("ai-proposed", ["x-1", "x-2"], status=RelationshipStatus.PROPOSED)
    u = select_universe(cat, observe_settings(max_markets=3, top_share=1.0), NOW_MS)
    assert by_stratum(u) == {"top": ["nr-A"], "sample": [], "ai": ["ai-1"]}
    assert u.budget_used == 3  # the ai relationship's 2 markets are outside the budget
    ai = u.entries[-1]
    assert (ai.k, ai.event_id, ai.event_liquidity, ai.event_volume) == (2, "e1", 123.0, 7.0)
    assert u.counts()["markets"] == 5
    # active only: the verified partition is left out without being counted as skipped
    only_active = select_universe(cat, observe_settings(statuses=["active"]), NOW_MS)
    assert by_stratum(only_active)["top"] == [] and by_stratum(only_active)["ai"] == ["ai-1"]
    # kinds filter
    partitions = select_universe(cat, observe_settings(kinds=["negrisk_partition", "bogus"]), NOW_MS)
    assert by_stratum(partitions)["ai"] == []
    assert partitions.skipped == {"kind": 1}
    assert partitions.unknown_kinds == ("bogus",)


def test_resolution_horizon_closed_events_and_too_few_tradeable_markets_are_skipped_and_counted():
    cat = FakeCatalog()
    cat.partition("near", 3, liquidity=900)
    cat.partition("far", 3, liquidity=800, end_date=VERY_FAR)
    cat.partition("undated", 3, liquidity=700, end_date=None)
    cat.partition("shut", 3, liquidity=600, event_closed=True)
    cat.partition("mostly-closed", 3, liquidity=500, closed_members=2)  # 1 tradeable member < 2
    cat.partition("one-closed", 3, liquidity=400, closed_members=1)  # 2 tradeable: observed, k = 2
    u = select_universe(cat, observe_settings(max_days_to_resolution=30), NOW_MS)
    assert by_stratum(u)["top"] == ["nr-near", "nr-one-closed"]
    assert u.entries[1].k == 2
    assert u.skipped == {"max_days": 1, "unknown_end_date": 1, "event_closed": 1, "no_tradeable": 1}
    assert "shut-m0" not in cat.loaded()  # a closed event's markets are never loaded
    # without a horizon the far and undated partitions are observed
    u2 = select_universe(cat, observe_settings(), NOW_MS)
    assert set(by_stratum(u2)["top"]) == {"nr-near", "nr-far", "nr-undated", "nr-one-closed"}
    # the horizon looks at tradeable members only
    assert parse_end_ms(FAR) - NOW_MS < 30 * DAY_MS


def test_only_markets_of_relationships_examined_are_loaded(monkeypatch):
    monkeypatch.setattr(universe_module, "LOAD_CHUNK", 2)
    cat = FakeCatalog()
    for i in range(30):
        cat.partition(f"ev{i:02d}", 3, liquidity=10_000 - i)
    u = select_universe(cat, observe_settings(max_markets=6, top_share=0.5), NOW_MS)
    assert u.budget_used == 6
    assert len(u.entries) == 2
    assert len(cat.loaded()) < 30 * 3 // 2  # the budget ran out long before the catalog did
    assert u.skipped["budget"] == 28
    assert cat.event_lists == 1  # one query for every negRisk event
    # every member of the chosen relationships is returned, as fresh objects
    assert set(u.markets) == {rm.condition_id for e in u.entries for rm in e.relationship.markets}
    assert all(u.markets[c] is not cat.markets[c] for c in u.markets)


def test_partition_without_its_event_in_the_verification_uses_its_markets_event():
    cat = FakeCatalog()
    rel = cat.partition("E1", 3, liquidity=4000)
    rel.verification = {}
    u = select_universe(cat, observe_settings(), NOW_MS)
    assert [(e.relationship.id, e.event_id, e.event_liquidity) for e in u.entries] == [("nr-E1", "E1", 4000.0)]


def test_universe_rows_are_obs_universe_columns():
    cat = FakeCatalog()
    cat.partition("A", 3, liquidity=900.5, volume=10.25)
    u = select_universe(cat, observe_settings(), NOW_MS)
    assert u.rows() == [{"relationship_id": "nr-A", "kind": "negrisk_partition", "stratum": "top", "k": 3,
                         "event_id": "A", "event_liquidity": 900.5, "event_volume": 10.25}]
    assert u.market_liquidity() == {f"A-m{i}": 900.5 for i in range(3)}
    assert "top 1 (3 markets)" in u.summary()


def test_empty_catalog_gives_an_empty_universe():
    u = select_universe(FakeCatalog(), observe_settings(), NOW_MS)
    assert u.entries == [] and u.markets == {} and u.budget_used == 0 and u.skipped == {}


# ------------------------------------------------------------------------------------- CLOB records


def clob_info(cid: str = "0xc1", *, yes: str = "11", no: str = "12", neg_risk: bool = False, rate: float = 0.0,
              exponent: float = 1.0) -> ClobMarketInfo:
    return ClobMarketInfo(condition_id=cid, tick_size=0.01, min_order_size=5.0, neg_risk=neg_risk, fee_rate=rate,
                          fee_exponent=exponent, fee_taker_only=True, accepting_orders=True,
                          tokens={"YES": yes, "NO": no}, raw={"big": "payload"})


def test_market_info_round_trips_through_a_plain_dict():
    info = clob_info(rate=0.02, exponent=2.0, neg_risk=True)
    data = market_info_to_dict(info)
    assert "raw" not in data
    import json

    back = market_info_from_dict(json.loads(json.dumps(data)))
    assert back is not None
    assert dataclasses.replace(back, raw={}) == dataclasses.replace(info, raw={})
    assert back.token_for("yes") == "11"


@pytest.mark.parametrize("broken", [
    None, [], {}, {"tokens": {}},
    {"condition_id": "c", "tick_size": 0.01, "min_order_size": 5, "neg_risk": "no", "fee_rate": 0,
     "fee_exponent": 1, "fee_taker_only": True, "accepting_orders": True, "tokens": {"YES": "1", "NO": "2"}},
    {"condition_id": "c", "tick_size": None, "min_order_size": 5, "neg_risk": False, "fee_rate": 0,
     "fee_exponent": 1, "fee_taker_only": True, "accepting_orders": True, "tokens": {"YES": "1", "NO": "2"}},
])
def test_malformed_stored_records_read_as_none(broken):
    assert market_info_from_dict(broken) is None


def test_non_finite_fee_data_is_stored_as_none_and_never_read_back():
    data = market_info_to_dict(clob_info(rate=math.nan))
    assert data["fee_rate"] is None
    assert market_info_from_dict(data) is None


class Clock:
    def __init__(self, ms: int = NOW_MS):
        self.ms = ms

    def __call__(self) -> int:
        return self.ms


class FakeClob:
    def __init__(self, records=None, fail=()):
        self.records = dict(records or {})
        self.fail = set(fail)
        self.calls: list[str] = []

    async def get_market_info(self, cid):
        self.calls.append(cid)
        if cid in self.fail:
            raise RuntimeError("clob down")
        return self.records.get(cid)


async def test_cache_fetches_never_checked_first_then_the_oldest_and_keeps_good_records_on_failure():
    clock = Clock()
    saved: dict[str, tuple] = {}
    cache = PersistentMarketInfoCache(FakeClob({"a": clob_info("a")}, fail={"b"}), wall_ms=clock, ttl_s=3600,
                                      retry_s=60, save=lambda c, at, p, e: saved.__setitem__(c, (at, p, e)))
    old, older = NOW_MS - 2 * 3600_000, NOW_MS - 3 * 3600_000
    cache.load({
        "fresh": (NOW_MS - 1000, market_info_to_dict(clob_info("fresh")), None),
        "old": (old, market_info_to_dict(clob_info("old")), None),
        "older": (older, None, None),  # "none": the CLOB had no record
        "failed": (NOW_MS - 1000, None, "RuntimeError: boom"),  # failed recently, never checked
        "garbage": (NOW_MS, {"tokens": "?"}, None),
    })
    assert cache.loaded == 3 and cache.unreadable == 1 and len(cache) == 3
    order = ["z-new", "fresh", "old", "garbage", "older", "failed", "a-new"]
    assert cache.due(order) == ["z-new", "garbage", "a-new", "older", "old"]
    # a failed fetch of a market with a record keeps that record and saves nothing
    cache._clob.fail.add("old")
    with pytest.raises(RuntimeError):
        await cache.get_market_info("old")
    assert cache.records()["old"][0] == old and "old" not in saved
    assert "old" not in cache.due(order)  # retried only after retry_s
    # a failed fetch of a market never checked is saved as an error row
    with pytest.raises(RuntimeError):
        await cache.get_market_info("b")
    assert saved["b"][1:] == (None, "RuntimeError: clob down")
    # every answer is saved, "none" included, and replaces the stale record
    assert (await cache.get_market_info("a")).condition_id == "a"
    assert await cache.get_market_info("older") is None
    assert saved["a"][0] == NOW_MS and saved["a"][1]["condition_id"] == "a"
    assert saved["older"] == (NOW_MS, None, None)
    assert (cache.answers, cache.failures) == (2, 2)
    clock.ms += 61_000
    assert "old" in cache.due(order) and "failed" in cache.due(order)


def test_observed_markets_keep_gamma_fees_until_checked_and_contradicting_records_exclude():
    def mk(cid, yes, no, **kw):
        return Market(condition_id=cid, question=cid, yes_token_id=yes, no_token_id=no, **kw)

    markets = {
        "checked": mk("checked", "11", "12"),
        "unchecked": mk("unchecked", "21", "22", fees_enabled=True, fee_rate=0.01),
        "wrong": mk("wrong", "31", "32"),
        "none": mk("none", "41", "42"),
        "closed": mk("closed", "51", "52", closed=True),
    }
    records = {
        "checked": (NOW_MS - 5, clob_info("checked", yes="11", no="12", rate=0.03)),
        "wrong": (NOW_MS - 6, clob_info("wrong", yes="99", no="32")),
        "none": (NOW_MS - 7, None),
    }
    problems, checks = apply_observed_market_infos(markets, records)
    assert set(problems) == {"wrong", "none"}
    assert NOT_CHECKED not in problems.values()
    assert not markets["wrong"].tradeable and not markets["none"].tradeable
    assert checks == {"checked": NOW_MS - 5, "unchecked": None}
    assert markets["checked"].fees_enabled and markets["checked"].fee_rate == 0.03  # CLOB fee schedule merged
    assert markets["unchecked"].tradeable and markets["unchecked"].fee_rate == 0.01  # Gamma's, untouched
