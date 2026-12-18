"""The universe selection screens on light market rows: ``Database.get_market_heads``
reads what the screening reads, and the selection's result is identical to screening on the
full rows. On a real catalog copy too when ``APAB_CATALOG_COPY`` names one (a copy: read only)."""

from __future__ import annotations

import copy
import json
import os
from pathlib import Path

import pytest

from apab.config import GeneralSettings, Settings
from apab.models import Event, Market, Relationship, RelationshipKind, RelationshipMarket, RelationshipStatus
from apab.observe.panel import PanelRates, PanelState
from apab.observe.universe import select_universe
from apab.storage.db import Database, MarketHead

END = "2030-01-01T00:00:00Z"
NOW = 1_800_000_000_000


class _FullOnly:
    """The same database without the light market rows: the selection screens on full ones."""

    def __init__(self, db: Database):
        self._db = db

    def __getattr__(self, name):
        if name == "get_market_heads":
            raise AttributeError(name)
        return getattr(self._db, name)


def _catalog(path: Path) -> Database:
    db = Database(path)
    markets, rels = [], []
    for e in range(12):
        eid = f"E{e}"
        db.upsert_events([Event(event_id=eid, slug=eid, title=eid, neg_risk=True, liquidity=1000.0 * (e + 1),
                                volume=50.0 * e, closed=(e == 11), tags=("Politics",))])
        cids = []
        for j in range(3 + e % 3):
            cid = f"0x{e:02d}{j:02d}"
            cids.append(cid)
            markets.append(Market(condition_id=cid, question=f"{cid}?", yes_token_id=f"y{cid}", no_token_id=f"n{cid}",
                                  event_id=eid, neg_risk=True, end_date=None if (e, j) == (3, 0) else END,
                                  accepting_orders=(e, j) != (4, 1), closed=(e, j) == (5, 0),
                                  resolution_status="proposed" if (e, j) == (6, 2) else "",
                                  is_placeholder=(e, j) == (7, 0), created_at=f"2026-0{1 + e % 9}-01T00:00:00Z",
                                  description="long rules " * 50))
        rels.append(Relationship(id=f"part-{eid}", kind=RelationshipKind.NEGRISK_PARTITION, title=eid,
                                 markets=[RelationshipMarket(f"m{i}", c) for i, c in enumerate(cids)],
                                 constraints=[f"exactly_one({', '.join(f'm{i}' for i in range(len(cids)))})"],
                                 status=RelationshipStatus.VERIFIED, verification={"event_id": eid}))
    db.upsert_markets(markets)
    for k in range(10):  # cross-event pairs
        a, b = f"0x{k:02d}00", f"0x{(k + 1) % 12:02d}01"
        rels.append(Relationship(id=f"pair-{k}", kind=RelationshipKind.CROSS_EVENT, title=f"p{k}",
                                 markets=[RelationshipMarket("a", a), RelationshipMarket("b", b)],
                                 constraints=["a -> b"], status=RelationshipStatus.VERIFIED, source="llm:x"))
    for r in rels:
        db.save_relationship(r)
    # rows written by older versions: keys missing or null in the JSON
    with db._lock:
        row = db.conn.execute("SELECT data FROM markets WHERE condition_id = '0x0800'").fetchone()
        d = json.loads(row[0])
        for key in ("accepting_orders", "enable_order_book", "created_at", "v2_resolution_status"):
            d.pop(key, None)
        d["resolution_status"] = None
        db.conn.execute("UPDATE markets SET data = ? WHERE condition_id = '0x0800'", (json.dumps(d),))
    return db


def _settings(tmp_path: Path, **observe) -> Settings:
    return Settings(general=GeneralSettings(data_dir=str(tmp_path), db_path=str(tmp_path / "apab.db")),
                    observe={"archive": False, **observe})


def _same(a, b) -> None:
    assert [(e.relationship.id, e.stratum, e.k, e.event_id, e.event_liquidity, e.markets_created_ms, e.panel,
             e.panel_stratum, e.tracked) for e in a.entries] == \
           [(e.relationship.id, e.stratum, e.k, e.event_id, e.event_liquidity, e.markets_created_ms, e.panel,
             e.panel_stratum, e.tracked) for e in b.entries]
    assert list(a.markets) == list(b.markets) and a.markets == b.markets
    assert all(type(m) is Market for m in a.markets.values())
    assert a.skipped == b.skipped and a.left_out == b.left_out and a.counts() == b.counts()
    assert [e.relationship.id for e in a.untracked_panel] == [e.relationship.id for e in b.untracked_panel]


def test_a_market_head_reads_what_the_full_row_says(tmp_path):
    db = _catalog(tmp_path / "apab.db")
    cids = [r["condition_id"] for r in db._query("SELECT condition_id FROM markets")]
    heads, full = db.get_market_heads(cids + ["0xmissing"]), db.get_markets(cids)
    assert set(heads) == set(full) == set(cids)
    for cid, m in full.items():
        h = heads[cid]
        assert isinstance(h, MarketHead)
        for f in MarketHead.__slots__:
            assert getattr(h, f) == getattr(m, f), (cid, f)
        assert h.tradeable == m.tradeable and h.in_resolution == m.in_resolution
    assert not full["0x0401"].tradeable and not full["0x0602"].tradeable and full["0x0800"].tradeable


@pytest.mark.parametrize("observe", [{"max_markets": 12}, {"max_markets": 1000}, {"max_markets": 20, "top_share": 0.5},
                                     {"max_markets": 1000, "max_days_to_resolution": 5000}])
def test_the_selection_is_the_same_on_light_and_full_rows(tmp_path, observe):
    db = _catalog(tmp_path / "apab.db")
    s = _settings(tmp_path, **observe)
    _same(select_universe(db, s, NOW), select_universe(_FullOnly(db), s, NOW))


def test_the_panel_selection_is_the_same_on_light_and_full_rows(tmp_path):
    db = _catalog(tmp_path / "apab.db")
    rates = {"pair|code|<1k": 0.5, "partition|code|<1k": 0.4, "partition|code|1k-10k": 0.6,
             "pair|code|1k-10k": 0.3, "partition|code|10k+": 1.0, "pair|code|10k+": 1.0}
    s = _settings(tmp_path, max_markets=15, panel_rates=rates)
    states = []
    for _ in range(2):
        st = PanelState(seed=s.observe.panel_seed)
        st.apply_config(PanelRates(rates), s.observe.panel_seed)
        states.append(st)
    a = select_universe(db, s, NOW, panel=states[0])
    b = select_universe(_FullOnly(db), s, NOW, panel=states[1])
    _same(a, b)
    assert a.entries and states[0].decisions.keys() == states[1].decisions.keys()
    assert {k: (d.stratum, d.u) for k, d in states[0].decisions.items()} == \
           {k: (d.stratum, d.u) for k, d in states[1].decisions.items()}
    # a later reload (decisions known) and a worker's restricted selection
    c = select_universe(db, s, NOW, panel=states[0])
    d = select_universe(_FullOnly(db), s, NOW, panel=states[1])
    _same(c, d)
    restrict = {e.relationship.id: e.stratum for e in c.entries[::2]}
    _same(select_universe(db, s, NOW, panel=copy.deepcopy(states[0]), restrict=restrict),
          select_universe(_FullOnly(db), s, NOW, panel=copy.deepcopy(states[1]), restrict=restrict))


@pytest.mark.skipif(not os.environ.get("APAB_CATALOG_COPY"), reason="APAB_CATALOG_COPY: a copy of a real apab.db")
@pytest.mark.parametrize("max_markets", [2500, 6000, 10_000_000])
def test_the_selection_is_the_same_on_a_real_catalog(tmp_path, max_markets):
    db = Database(os.environ["APAB_CATALOG_COPY"])
    s = Settings(general=GeneralSettings(data_dir=str(tmp_path), db_path=os.environ["APAB_CATALOG_COPY"]),
                 observe={"archive": False, "max_markets": max_markets})
    _same(select_universe(db, s, NOW), select_universe(_FullOnly(db), s, NOW))
    db.close()


@pytest.mark.skipif(not os.environ.get("APAB_CATALOG_COPY"), reason="APAB_CATALOG_COPY: a copy of a real apab.db")
def test_the_panel_selection_is_the_same_on_a_real_catalog(tmp_path):
    rates = {"ladder|code|10k+": 0.0557, "ladder|code|1k-10k": 0.0523, "ladder|code|<1k": 0.0798,
             "other|code|10k+": 0.0108, "other|code|1k-10k": 0.0163, "other|code|<1k": 0.0743,
             "pair|code|10k+": 0.0242, "pair|code|1k-10k": 0.0345, "pair|code|<1k": 0.0103,
             "partition|code|10k+": 0.0111, "partition|code|1k-10k": 0.017, "partition|code|<1k": 0.0217}
    db = Database(os.environ["APAB_CATALOG_COPY"])
    s = Settings(general=GeneralSettings(data_dir=str(tmp_path), db_path=os.environ["APAB_CATALOG_COPY"]),
                 observe={"archive": False, "max_markets": 6000, "panel_rates": rates})
    states = []
    for _ in range(2):
        st = PanelState(seed=s.observe.panel_seed)
        st.apply_config(PanelRates(rates), s.observe.panel_seed)
        states.append(st)
    for _ in range(2):  # the first reload (decisions made) and a later one
        _same(select_universe(db, s, NOW, panel=states[0]), select_universe(_FullOnly(db), s, NOW, panel=states[1]))
    db.close()


def test_the_coordinators_universe_keeps_the_light_rows(tmp_path):
    db = _catalog(tmp_path / "apab.db")
    s = _settings(tmp_path, max_markets=1000)
    full = select_universe(db, s, NOW)
    light = select_universe(db, s, NOW, full_markets=False)
    assert [e.relationship.id for e in light.entries] == [e.relationship.id for e in full.entries]
    assert list(light.markets) == list(full.markets)
    assert all(isinstance(m, MarketHead) for m in light.markets.values())
    assert light.counts() == full.counts() and light.record_rows() == full.record_rows()
    assert {c: (m.yes_token_id, m.no_token_id, m.tradeable, m.event_id) for c, m in light.markets.items()} == \
           {c: (m.yes_token_id, m.no_token_id, m.tradeable, m.event_id) for c, m in full.markets.items()}
