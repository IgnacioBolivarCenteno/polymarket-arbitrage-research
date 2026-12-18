"""The observe universe on the light relationship listing (Database.list_relationship_heads /
get_relationships): the same universe as when every candidate relationship is built, and a
relationship that changes between the two reads is left out and counted."""

from __future__ import annotations

import dataclasses

import pytest

from apab.config import Settings
from apab.models import Event, Market, Relationship, RelationshipKind, RelationshipMarket, RelationshipStatus
from apab.observe.universe import SKIP_CHANGED, _head, select_universe
from apab.storage.db import Database, RelationshipHead

NOW_MS = 1_793_000_000_000  # 2026-10-26
END = "2026-11-20T00:00:00Z"


class FullOnly:
    """The Database without its light listing: select_universe builds every candidate."""

    def __init__(self, db: Database):
        self.db = db

    def list_relationships(self, status=None, kind=None):
        return self.db.list_relationships(status=status, kind=kind)

    def list_events(self, active_only=True, neg_risk=None):
        return self.db.list_events(active_only=active_only, neg_risk=neg_risk)

    def get_event(self, event_id):
        return self.db.get_event(event_id)

    def get_markets(self, condition_ids):
        return self.db.get_markets(condition_ids)


def partition(db: Database, eid: str, k: int, *, liquidity: float, status=RelationshipStatus.VERIFIED,
              verification=None, closed_members: int = 0, event_closed: bool = False) -> Relationship:
    db.upsert_events([Event(event_id=eid, slug=eid, title=eid, neg_risk=True, liquidity=liquidity,
                            volume=2 * liquidity, closed=event_closed)])
    cids = [f"0x{eid}m{i}" for i in range(k)]
    db.upsert_markets([Market(condition_id=c, question=c, yes_token_id=f"{c}-Y", no_token_id=f"{c}-N",
                              event_id=eid, neg_risk=True, end_date=END, closed=i < closed_members)
                       for i, c in enumerate(cids)])
    aliases = [f"m{i}" for i in range(k)]
    rel = Relationship(id=f"nr-{eid}", kind=RelationshipKind.NEGRISK_PARTITION, title=eid,
                       markets=[RelationshipMarket(a, c) for a, c in zip(aliases, cids, strict=True)],
                       constraints=[f"exactly_one({', '.join(aliases)})"], status=status,
                       verification={"event_id": eid} if verification is None else verification)
    assert db.save_relationship(rel)
    return rel


@pytest.fixture
def catalog(tmp_path):
    db = Database(tmp_path / "apab.db")
    for i in range(24):
        partition(db, f"E{i:02d}", 2 + i % 4, liquidity=50_000 - 1_000 * i)
    partition(db, "LOW", 3, liquidity=10)  # under the sample floor
    partition(db, "SHUT", 3, liquidity=90_000, event_closed=True)
    partition(db, "FEW", 3, liquidity=80_000, closed_members=2)  # one tradeable member left
    partition(db, "NOEV", 3, liquidity=70_000, verification={})  # its members' event instead
    partition(db, "NUM", 2, liquidity=60_000, verification={"event_id": 7})  # not a string: members' event
    partition(db, "OBJ", 2, liquidity=60_000, verification={"event_id": {"id": "x"}})
    partition(db, "NAN", 2, liquidity=60_000, verification={"event_id": "NAN", "score": float("nan")})
    partition(db, "PROP", 3, liquidity=95_000, status=RelationshipStatus.PROPOSED)  # not in observe.statuses
    cross = Relationship(id="x-1", kind=RelationshipKind.CROSS_EVENT, title="x",
                         markets=[RelationshipMarket("a", "0xE00m0"), RelationshipMarket("b", "0xE01m0")],
                         constraints=["a -> b"], status=RelationshipStatus.ACTIVE)
    assert db.save_relationship(cross)
    yield db
    db.close()


def test_light_listing_is_the_full_listing_without_building_it(catalog):
    for status in (None, [RelationshipStatus.VERIFIED, RelationshipStatus.ACTIVE], RelationshipStatus.PROPOSED):
        for kind in (None, RelationshipKind.NEGRISK_PARTITION, RelationshipKind.CROSS_EVENT):
            heads = catalog.list_relationship_heads(status=status, kind=kind)
            assert heads == [_head(r) for r in catalog.list_relationships(status=status, kind=kind)]
    by_id = {h.id: h for h in catalog.list_relationship_heads()}
    assert by_id["nr-E03"] == RelationshipHead("nr-E03", RelationshipKind.NEGRISK_PARTITION,
                                               RelationshipStatus.VERIFIED, "E03",
                                               tuple(f"0xE03m{i}" for i in range(5)))
    assert by_id["nr-NOEV"].event_id is None and by_id["nr-NUM"].event_id is None
    assert by_id["nr-OBJ"].event_id is None
    assert by_id["nr-NAN"].event_id == "NAN"  # JSON SQLite refuses (NaN) is read in Python
    got = catalog.get_relationships(["x-1", "nr-E00", "missing", "nr-E00"])
    assert set(got) == {"x-1", "nr-E00"} and got["x-1"] == catalog.get_relationship("x-1")
    assert got["nr-E00"] == catalog.get_relationship("nr-E00")


@pytest.mark.parametrize("observe", [
    {},
    {"max_markets": 20, "top_share": 0.5},
    {"max_markets": 9, "top_share": 0.0, "sample_min_event_liquidity_usd": 30_000},
    {"statuses": ["active"]},
    {"kinds": ["cross_event"]},
    {"max_days_to_resolution": 5},
])
def test_select_universe_on_the_light_listing_equals_the_full_one(catalog, observe):
    settings = Settings(observe=observe)
    light = select_universe(catalog, settings, NOW_MS)
    full = select_universe(FullOnly(catalog), settings, NOW_MS)
    assert [(e.relationship, e.stratum, e.k, e.event_id, e.event_liquidity, e.event_volume) for e in light.entries] \
        == [(e.relationship, e.stratum, e.k, e.event_id, e.event_liquidity, e.event_volume) for e in full.entries]
    assert light.markets == full.markets and light.skipped == full.skipped
    assert (light.budget_used, light.candidates, light.event_liquidity) == \
        (full.budget_used, full.candidates, full.event_liquidity)
    if not observe:
        assert {e.relationship.id for e in light.entries} >= {"nr-NOEV", "nr-NUM", "nr-NAN", "x-1"}
        assert {"event_closed", "no_tradeable"} <= set(light.skipped)  # LOW fits in "top"


class Racing:
    """The catalog changes between the light listing and the build of what was kept."""

    def __init__(self, db: Database, change: dict[str, Relationship | None]):
        self.db, self.change = db, change

    def __getattr__(self, name):
        return getattr(self.db, name)

    def get_relationships(self, ids):
        got = self.db.get_relationships(ids)
        for rid, rel in self.change.items():
            if rel is None:
                got.pop(rid, None)
            else:
                got[rid] = rel
        return got


def test_a_relationship_changed_or_deleted_meanwhile_is_left_out_and_counted(catalog):
    settings = Settings(observe={"max_markets": 30, "top_share": 1.0})
    before = select_universe(catalog, settings, NOW_MS)
    ids = [e.relationship.id for e in before.entries]
    grown = catalog.get_relationship(ids[0])
    grown.markets.append(RelationshipMarket("extra", "0xE23m0"))  # a member added meanwhile
    demoted = dataclasses.replace(catalog.get_relationship(ids[1]), status=RelationshipStatus.SUSPENDED)
    racing = Racing(catalog, {ids[0]: grown, ids[1]: demoted, ids[2]: None})
    after = select_universe(racing, settings, NOW_MS)
    assert [e.relationship.id for e in after.entries] == ids[3:]
    assert after.skipped.get(SKIP_CHANGED) == 3
    assert after.budget_used == before.budget_used - sum(e.k for e in before.entries[:3])
    assert set(after.markets) == {rm.condition_id for e in after.entries for rm in e.relationship.markets}
