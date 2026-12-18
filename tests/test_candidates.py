from datetime import UTC, datetime

import pytest

from apab.config import Settings
from apab.discovery.candidates import (
    candidate_groups,
    cosine_neighbours,
    group_key,
    tfidf_vectors,
    tokenize,
)
from apab.models import Event, Market
from apab.storage.db import Database

NOW = datetime(2026, 11, 3, tzinfo=UTC)


@pytest.fixture
def db(tmp_path):
    d = Database(tmp_path / "cand.db")
    yield d
    d.close()


def settings(**kw):
    s = Settings()
    s.discovery.cross_event_groups = True  # these tests cover the "most similar events" groups (off by default)
    s.discovery.min_event_liquidity_usd = kw.pop("min_liq", 1000.0)
    s.discovery.max_events_per_group = kw.pop("max_events", 4)
    return s


def mk(cid, question, event, **kw):
    kw.setdefault("end_date", "2026-12-31T00:00:00Z")
    return Market(condition_id=cid, question=question, yes_token_id=f"{cid}y", no_token_id=f"{cid}n",
                  event_id=event, description=f"Rules for {question}", **kw)


def add(db, event_id, title, markets, liquidity=0.0, **kw):
    db.upsert_events([Event(event_id, event_id, title, liquidity=liquidity,
                            market_condition_ids=tuple(m.condition_id for m in markets), **kw)])
    db.upsert_markets(markets)


@pytest.fixture
def catalog(db):
    add(db, "btc-ladder", "Bitcoin price thresholds 2026", [
        mk("b1", "Will Bitcoin reach $150k in 2026?", "btc-ladder"),
        mk("b2", "Will Bitcoin reach $200k in 2026?", "btc-ladder"),
    ], liquidity=5000, cumulative_markets=True)
    add(db, "btc-eoy", "Bitcoin price on December 31 2026", [
        mk("e1", "Will Bitcoin be above $150k on December 31 2026?", "btc-eoy"),
        mk("e2", "Will Bitcoin be above $100k on December 31 2026?", "btc-eoy"),
    ], liquidity=50_000)
    add(db, "nba", "NBA Finals 2026 winner", [
        mk("n1", "Will the Lakers win the NBA Finals?", "nba", neg_risk=True),
        mk("n2", "Will the Celtics win the NBA Finals?", "nba", neg_risk=True),
    ], liquidity=90_000, neg_risk=True)
    add(db, "fed", "Fed decision December", [
        mk("f1", "Will the Fed cut rates in December?", "fed"),
        mk("f2", "Will the Fed hike rates in December?", "fed"),
        mk("f3", "Will the Fed pause in December?", "fed", closed=True),  # not tradeable
    ], liquidity=200)
    add(db, "solo", "Lone market", [mk("s1", "Will it snow in Paris?", "solo")], liquidity=10_000)
    return db


def test_tokenize_drops_stopwords_and_keeps_numbers():
    assert tokenize("Will the Fed cut rates in 2026? A $150k BTC!") == ["fed", "cut", "rates", "2026", "150k", "btc"]


def test_tfidf_cosine_basics():
    docs = {"a": ["bitcoin", "150k"], "b": ["bitcoin", "150k", "december"], "c": ["lakers", "nba"]}
    vecs = tfidf_vectors(docs)
    sims = cosine_neighbours(vecs, "a")
    assert set(sims) == {"b"} and 0.5 < sims["b"] <= 1.0
    assert tfidf_vectors({"x": []}) == {"x": {}}


def test_intra_groups_cumulative_first_and_negrisk_excluded(catalog):
    groups = candidate_groups(catalog, settings(), limit=10, now=NOW)
    assert groups[0].event_ids == ["btc-ladder"] and groups[0].kind == "intra_event"
    assert "cumulative" in groups[0].reason
    intra = {g.event_ids[0]: g for g in groups if g.kind == "intra_event"}
    assert set(intra) == {"btc-ladder", "btc-eoy", "fed"}  # nba is negRisk, solo has one market
    assert intra["fed"].condition_ids == ["f1", "f2"]  # closed f3 excluded


def test_cross_groups_link_similar_liquid_events(catalog):
    groups = candidate_groups(catalog, settings(), limit=10, now=NOW)
    cross = [g for g in groups if g.kind == "cross_event"]
    assert len(cross) == 1  # btc-ladder <-> btc-eoy found from both anchors, deduplicated by key
    g = cross[0]
    assert set(g.event_ids) == {"btc-ladder", "btc-eoy"}
    assert set(g.condition_ids) == {"b1", "b2", "e1", "e2"}
    assert g.similarity >= 0.3
    assert all("nba" not in x.event_ids for x in cross)


def test_cross_groups_need_liquid_anchor_and_threshold(catalog):
    groups = candidate_groups(catalog, settings(min_liq=10**9), limit=10, now=NOW)
    assert not [g for g in groups if g.kind == "cross_event"]
    groups = candidate_groups(catalog, settings(), limit=10, now=NOW, similarity_threshold=0.99)
    assert not [g for g in groups if g.kind == "cross_event"]


def test_deterministic_and_limited(catalog):
    a = candidate_groups(catalog, settings(), limit=10, now=NOW)
    b = candidate_groups(catalog, settings(), limit=10, now=NOW)
    assert [(g.key, g.score, g.condition_ids) for g in a] == [(g.key, g.score, g.condition_ids) for g in b]
    assert [g.score for g in a[1:]] == sorted((g.score for g in a[1:]), reverse=True)
    assert len(candidate_groups(catalog, settings(), limit=2, now=NOW)) == 2
    assert candidate_groups(catalog, settings(), limit=0, now=NOW) == []


def test_seen_keys_are_skipped(catalog):
    groups = candidate_groups(catalog, settings(), limit=10, now=NOW)
    catalog.mark_seen(groups[0].key)
    again = candidate_groups(catalog, settings(), limit=10, now=NOW)
    assert groups[0].key not in {g.key for g in again}
    assert len(again) == len(groups) - 1
    assert len(candidate_groups(catalog, settings(), limit=10, now=NOW, include_seen=True)) == len(groups)


def test_rules_change_produces_new_key(catalog):
    before = {g.event_ids[0]: g for g in candidate_groups(catalog, settings(), limit=10, now=NOW)
              if g.kind == "intra_event"}
    catalog.mark_seen(before["fed"].key)
    m = catalog.get_market("f1")
    m.description += " Clarification: an emergency cut counts."
    catalog.upsert_markets([m])
    after = {g.event_ids[0]: g for g in candidate_groups(catalog, settings(), limit=10, now=NOW)
             if g.kind == "intra_event"}
    assert after["fed"].key != before["fed"].key  # analysed again despite the old key being seen
    assert after["btc-ladder"].key == before["btc-ladder"].key


def test_group_key_is_order_independent_and_text_sensitive():
    a, b = mk("x1", "Q1?", "e"), mk("x2", "Q2?", "e")
    assert group_key([a, b]) == group_key([b, a])
    b2 = mk("x2", "Q2?", "e", resolution_source="https://example.org")
    assert group_key([a, b2]) != group_key([a, b])


def test_nearer_end_dates_rank_higher(db):
    add(db, "soon", "Soon event", [mk("a1", "Alpha one?", "soon", end_date="2026-11-10T00:00:00Z"),
                                   mk("a2", "Alpha two?", "soon", end_date="2026-11-10T00:00:00Z")])
    add(db, "late", "Late event", [mk("z1", "Zeta one?", "late", end_date="2028-11-10T00:00:00Z"),
                                   mk("z2", "Zeta two?", "late", end_date="2028-11-10T00:00:00Z")])
    groups = candidate_groups(db, settings(), limit=10, now=NOW)
    assert [g.event_ids[0] for g in groups] == ["soon", "late"]


def test_max_markets_per_group_cap(db):
    add(db, "big", "Big event", [mk(f"m{i:02d}", f"Question {i}?", "big", outcome_prices=(i / 100, 1 - i / 100))
                                 for i in range(1, 30)])
    (g,) = candidate_groups(db, settings(), limit=10, now=NOW, max_markets_per_group=5)
    # price-independent selection (same end dates, no Gamma ids: condition id order); see test_disc_candidates
    assert g.condition_ids == ["m01", "m02", "m03", "m04", "m05"]


def test_empty_catalog(db):
    assert candidate_groups(db, settings(), limit=5, now=NOW) == []
