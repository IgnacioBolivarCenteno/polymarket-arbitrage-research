"""Candidate groups: membership and keys never depend on prices, and the key covers end dates and
event descriptions."""

from datetime import UTC, datetime

import pytest

from apab.config import Settings
from apab.discovery.candidates import candidate_groups, group_key, rules_fingerprint
from apab.models import Event, Market
from apab.storage.db import Database

NOW = datetime(2026, 11, 3, tzinfo=UTC)


@pytest.fixture
def db(tmp_path):
    d = Database(tmp_path / "cand.db")
    yield d
    d.close()


def settings():
    s = Settings()
    s.discovery.cross_event_groups = True  # these tests cover the "most similar events" groups (off by default)
    s.discovery.min_event_liquidity_usd = 1000.0
    s.discovery.max_events_per_group = 4
    return s


def mk(cid, question, event, price=0.5, **kw):
    kw.setdefault("end_date", "2026-12-31T00:00:00Z")
    kw.setdefault("description", f"Rules for {question}")
    return Market(condition_id=cid, question=question, yes_token_id=f"{cid}y", no_token_id=f"{cid}n",
                  event_id=event, outcome_prices=(price, 1 - price), **kw)


def add(db, event_id, title, markets, **kw):
    kw.setdefault("liquidity", 50_000.0)
    db.upsert_events([Event(event_id, event_id, title, market_condition_ids=tuple(m.condition_id for m in markets),
                            **kw)])
    db.upsert_markets(markets)


def ladder(event, n, prices, prefix):
    return [mk(f"{prefix}{i:02d}", f"Will Bitcoin reach ${100 + 10 * i}k in 2026?", event, price=prices[i])
            for i in range(n)]


def groups_by_kind(db, **kw):
    return {(g.kind, tuple(g.event_ids)): g for g in candidate_groups(db, settings(), limit=50, now=NOW, **kw)}


def test_price_moves_do_not_change_capped_membership_or_keys(db):
    prices = [0.9 - 0.05 * i for i in range(15)]
    add(db, "btc-a", "Bitcoin price thresholds 2026", ladder("btc-a", 15, prices, "a"))
    add(db, "btc-b", "Bitcoin price targets 2026", ladder("btc-b", 15, prices, "b"))
    before = groups_by_kind(db, max_markets_per_group=10)
    assert {k for k, _ in before} == {"intra_event", "cross_event"}
    # the 5th and 6th likeliest markets of event a swap places (the cross-group quota is 5 per event)
    swapped = db.get_markets(["a04", "a05"])
    swapped["a04"].outcome_prices, swapped["a05"].outcome_prices = (0.6, 0.4), (0.7, 0.3)
    db.upsert_markets(swapped.values())
    after = groups_by_kind(db, max_markets_per_group=10)
    assert after.keys() == before.keys()
    for k, g in before.items():
        assert (after[k].key, after[k].condition_ids) == (g.key, g.condition_ids), k
    # a group that was analysed stays seen
    for g in before.values():
        db.mark_seen(g.key)
    assert candidate_groups(db, settings(), limit=50, now=NOW, max_markets_per_group=10) == []


def test_cap_prefers_soonest_end_date_then_creation_order(db):
    ms = [mk("z1", "Q late?", "e", end_date="2027-06-30T00:00:00Z", market_id="5"),
          mk("z2", "Q soon?", "e", end_date="2026-11-30T00:00:00Z", market_id="9"),
          mk("z3", "Q mid newer?", "e", market_id="12"),
          mk("z4", "Q mid older?", "e", market_id="3"),
          mk("z5", "Q no id?", "e")]
    add(db, "e", "Event", ms)
    (g,) = candidate_groups(db, settings(), limit=5, now=NOW, max_markets_per_group=4)
    assert g.condition_ids == ["z2", "z4", "z3", "z5"]


def test_end_date_and_event_description_changes_produce_new_keys(db):
    add(db, "fed", "Fed decision", [mk("f1", "Will the Fed cut?", "fed"), mk("f2", "Will the Fed hike?", "fed")],
        description="Event rules v1")
    (g0,) = candidate_groups(db, settings(), limit=5, now=NOW)
    ev = db.get_event("fed")
    ev.description = "Event rules v2: an emergency meeting counts."
    db.upsert_events([ev])
    (g1,) = candidate_groups(db, settings(), limit=5, now=NOW)
    assert g1.key != g0.key
    m = db.get_market("f1")
    m.end_date = "2027-01-31T00:00:00Z"
    db.upsert_markets([m])
    (g2,) = candidate_groups(db, settings(), limit=5, now=NOW)
    assert g2.key not in (g0.key, g1.key)


def test_formatting_only_changes_keep_keys_and_fingerprints():
    a = mk("x1", "Will it  rain?", "e", description="Rules:\r\n resolves YES if it rains.  ")
    b = mk("x1", "Will it rain?", "e", description="Rules: resolves YES if it rains.",
           end_date="2026-12-31T00:00:00.000+00:00")
    assert rules_fingerprint(a, "Event  rules") == rules_fingerprint(b, "Event rules\n")
    assert group_key([a]) == group_key([b])
    c = mk("x1", "Will it rain?", "e", description="Rules: resolves YES if it snows.")
    assert rules_fingerprint(c) != rules_fingerprint(b)
    ev = {"e": Event("e", "e", "E", description="Event rules")}
    assert group_key([b], ev) != group_key([b])
