"""Operations details: why a top-list relationship has no window
(``why_no_window``), the session a SIGKILL left without an end, distinct markets and tokens in
``obs_sessions.universe``, relationship titles in the dashboard's windows. Offline."""

from __future__ import annotations

import asyncio
import json
import sqlite3
from dataclasses import dataclass, field
from pathlib import Path
from types import SimpleNamespace

from test_observe_runtime import FakeClob, FakeGamma, FakeObserver, make_settings, no_trading, seed  # noqa: F401

from apab.models import BookSnapshot, Level
from apab.monitor import ObserveRuntime
from apab.observe import status as st
from apab.observe.dashboard import Dashboard, RelationshipTitles
from apab.observe.runtime import observe_db_path
from apab.observe.store import UNCLEAN_END, ObservationStore
from apab.storage.db import Database

LIMITS = {"min_profit": 0.001, "min_notional": 1.0, "max_age_ms": 3000.0}


@dataclass
class G:
    value: float
    size: float
    basket: tuple = ("y1", "n2")


@dataclass
class M:
    yes_token_id: str
    no_token_id: str
    min_order_size: float = 5.0
    tradeable: bool = True
    taker_delay_ms: int = 0


@dataclass
class Books:
    books: dict = field(default_factory=dict)

    def get_fresh(self, token_id, max_silence_ms):
        return self.books.get(token_id)


def book(token: str, ask: float, size: float = 100.0, min_order: float = 5.0) -> BookSnapshot:
    return BookSnapshot(token, (), (Level(ask, size),), exchange_ts_ms=1, tick_size=0.01, min_order_size=min_order)


def ev(**m1) -> SimpleNamespace:
    return SimpleNamespace(markets={"c1": M("y1", "n1", **m1), "c2": M("y2", "n2")})


def fresh(ask1: float = 0.5, ask2: float = 0.49) -> Books:
    return Books({"y1": book("y1", ask1), "n2": book("n2", ask2)})


# ------------------------------------------------------------------------------------- why_no_window


def test_why_no_window_names_the_first_condition_that_stops_a_window():
    why = st.why_no_window
    assert why(G(0.01, 100.0), ev(), fresh(), **LIMITS) == st.NOT_PROFITABLE
    assert why(G(-0.01, 100.0), ev(), Books({"y1": book("y1", 0.5)}), **LIMITS) == st.UNUSABLE_BOOKS
    assert why(G(-0.01, 100.0), ev(taker_delay_ms=500), fresh(), **LIMITS) == st.MARKET_EXCLUDED
    assert why(G(-0.01, 100.0), ev(tradeable=False), fresh(), **LIMITS) == st.MARKET_EXCLUDED
    assert why(G(-0.00001, 50.0), ev(), fresh(), **LIMITS) == st.BELOW_MIN_PROFIT  # $0.0005 at the top
    assert why(G(-0.01, 4.0), ev(), fresh(), **LIMITS) == st.BELOW_MIN_SIZE  # 4 shares < min order 5
    # 26 shares but a leg at 0.03: $0.78 of notional < the $1 minimum buy
    assert why(G(-0.0018, 26.1), ev(), fresh(0.03, 0.95), **LIMITS) == st.BELOW_MIN_SIZE
    assert why(G(-0.01, 100.0), ev(), fresh(), **LIMITS) == st.NO_PLAN  # thick and profitable: the solver's call
    assert why(None, ev(), fresh(), **LIMITS) is None


def test_the_top_list_carries_why_no_window_and_open_windows_do_not():
    @dataclass
    class W:
        opened_ms: int
        last: tuple

    rel = SimpleNamespace(kind="pair", title="T")
    evs = {r: SimpleNamespace(rel=rel, markets=ev().markets) for r in ("w", "a", "b")}
    obs = SimpleNamespace(_windows={"w": W(1, (10.0, 11.0, 1.0, 0.1, 1.0))},
                          _latest={"a": (G(-0.01, 4.0), 9_000), "b": (G(0.02, 100.0), 9_000)},
                          _relaxed=SimpleNamespace(strategy=SimpleNamespace(min_profit_usd=0.001)))
    settings = SimpleNamespace(strategy=SimpleNamespace(min_buy_notional_usd=1.0, max_book_age_ms=3000.0))
    rt = SimpleNamespace(observer=obs, _wall_ms=lambda: 10_000, evaluators=evs, store=fresh(), settings=settings)
    rows = {r["id"]: r for r in st.top_section(rt)}
    assert "why_no_window" not in rows["w"] and rows["w"]["window_open"] is True
    assert rows["a"]["why_no_window"] == st.BELOW_MIN_SIZE and rows["b"]["why_no_window"] == st.NOT_PROFITABLE
    rt.store = SimpleNamespace(get_fresh=lambda *a: 1 / 0)  # a failing hint never loses the ranking
    assert [r.get("why_no_window") for r in st.top_section(rt)] == [None, None, st.NOT_PROFITABLE]


# ------------------------------------------------------------------------------------- unfinished sessions


def test_a_session_without_an_end_is_ended_at_its_last_sign_of_life(tmp_path):
    path = tmp_path / "observe.db"
    store = ObservationStore(path)
    s1 = store.start_session(apab_version="1", settings={}, started_ms=1_000)
    store.insert("obs_coverage", {"session_id": s1, "relationship_id": "r", "start_ms": 1_000, "end_ms": None,
                                  "last_alive_ms": 50_000})
    store.insert("obs_windows", {"session_id": s1, "relationship_id": "r", "kind": "pair", "opened_ms": 2_000,
                                 "last_seen_ms": 60_000})
    s2 = store.start_session(apab_version="1", settings={}, started_ms=100_000)  # ended cleanly
    store.end_session(s2, ended_ms=150_000, reason="stopped", counters={})
    s3 = store.start_session(apab_version="1", settings={}, started_ms=200_000)  # killed before any record
    store.flush()
    store.close()  # (as a SIGKILL would leave it: s1 and s3 without an end)

    store = ObservationStore(path)
    assert store.close_unfinished_sessions() == [(s1, 60_000), (s3, 200_000)]
    assert store.close_unfinished_sessions() == []  # once
    store.close()
    conn = sqlite3.connect(path)
    rows = conn.execute("SELECT id, ended_ms, end_reason FROM obs_sessions ORDER BY id").fetchall()
    conn.close()
    assert rows == [(s1, 60_000, UNCLEAN_END), (s2, 150_000, "stopped"), (s3, 200_000, UNCLEAN_END)]


def test_the_last_sign_of_life_never_passes_the_next_session_start(tmp_path):
    store = ObservationStore(tmp_path / "observe.db")
    s1 = store.start_session(apab_version="1", settings={}, started_ms=1_000)
    store.insert("obs_gaps", {"session_id": s1, "kind": "feed_down", "start_ms": 5_000, "end_ms": 900_000})
    store.start_session(apab_version="1", settings={}, started_ms=10_000)
    store.flush()
    assert store.close_unfinished_sessions()[0] == (s1, 10_000)
    store.close()


# ------------------------------------------------------------------------------------- the runtime


def build_real(tmp_path, **observe):
    settings = make_settings(tmp_path, **observe)
    db = Database(settings.general.db_path)
    seed(db)
    observers = []

    def observer_factory(settings, db, store, *, session_id):
        observers.append(FakeObserver(settings, db, store, session_id=session_id))
        return observers[-1]

    from test_observe_runtime import FakeFeed

    rt = ObserveRuntime(settings, db, gamma=FakeGamma(), clob=FakeClob(), observer_factory=observer_factory,
                        feed_factory=lambda store, on_event: FakeFeed(store, on_event), debounce_s=0.0,
                        reload_interval_s=1000.0, resolution_interval_s=1000.0, status_interval_s=1000.0,
                        window_recheck_s=0.02, tick_interval_s=0.02)
    return settings, db, rt


async def test_the_runtime_closes_a_killed_session_and_records_distinct_markets(tmp_path, no_trading):  # noqa: F811
    # proposed relationships observed too: "nr-proposed" shares both markets of "nr-small"
    settings = make_settings(tmp_path, statuses=["proposed", "verified", "active"])
    path = observe_db_path(settings)
    store = ObservationStore(path)
    old = store.start_session(apab_version="0", settings={}, started_ms=1_000)
    store.insert("obs_coverage", {"session_id": old, "relationship_id": "nr-big", "start_ms": 1_000,
                                  "end_ms": None, "last_alive_ms": 42_000})
    store.flush()
    store.close()
    _, db, rt = build_real(tmp_path, statuses=["proposed", "verified", "active"])
    try:
        await asyncio.wait_for(rt.run(duration_s=0.3), 60)
    finally:
        db.close()
    conn = sqlite3.connect(path)
    rows = conn.execute("SELECT id, ended_ms, end_reason, universe FROM obs_sessions ORDER BY id").fetchall()
    conn.close()
    assert rows[0][:3] == (old, 42_000, UNCLEAN_END)
    assert rows[1][2] == "duration"
    u = json.loads(rows[1][3])
    assert u["markets"] == 7 and u["tokens"] == 14 and u["member_markets"] == 9  # 0xb1 and 0xb2 counted once
    assert u["relationships"] == 4


# ------------------------------------------------------------------------------------- dashboard titles


def test_recent_windows_carry_the_relationship_title_from_the_catalog(tmp_path):
    from test_observe_dashboard import make_db

    data = tmp_path / "data"
    make_db(data)
    settings = make_settings(tmp_path)
    cat = Database(settings.general.db_path)
    seed(cat)
    from test_observe_runtime import partition

    cat.save_relationship(partition("rel-1", "E1", ["0xa1", "0xa2"], "exactly_one"))
    cat.close()
    app = Dashboard(data, catalog=settings.general.db_path, wall_ms=lambda: 1_800_000_000_000)
    rows = {w["relationship_id"]: w for w in json.loads(app.get("/api/windows", {}).body)["windows"]}
    assert rows["rel-1"]["title"] == "rel-1" and rows["rel-1"]["kind"] == "pair"  # obs_windows' own kind kept
    assert rows["rel-2"]["title"] is None  # not in the catalog: the page shows the id
    rel = json.loads(app.get("/api/relationship", {"id": ["rel-1"]}).body)
    assert rel["title"] == "rel-1" and rel["catalog_kind"] == "negrisk_partition"
    # without a catalog: no title, nothing breaks
    bare = Dashboard(data, catalog=tmp_path / "missing.db", wall_ms=lambda: 1_800_000_000_000)
    assert all(w["title"] is None for w in json.loads(bare.get("/api/windows", {}).body)["windows"])
    assert not (tmp_path / "missing.db").exists()


def test_titles_are_cached_and_failures_are_not(tmp_path):
    settings = make_settings(tmp_path)
    cat = Database(settings.general.db_path)
    seed(cat)
    cat.close()
    titles = RelationshipTitles(settings.general.db_path)
    assert titles.lookup(["nr-big", "nope"]) == {"nr-big": ("nr-big", "negrisk_partition"), "nope": (None, None)}
    titles.path = tmp_path / "gone.db"  # the cache answers without the file
    assert titles.lookup(["nr-big"]) == {"nr-big": ("nr-big", "negrisk_partition")}
    assert titles.lookup(["nr-small"]) == {"nr-small": (None, None)}
    titles.path = Path(settings.general.db_path)
    assert titles.lookup(["nr-small"])["nr-small"][0] == "nr-small"  # the failed lookup was not cached


def test_the_assignment_of_a_session_without_an_end_ends_with_it(tmp_path):
    """A killed coordinator leaves its obs_assignment rows open: they must not stay "in force"
    next to the next session's (a relationship would be in two assignments at once)."""
    path = tmp_path / "observe.db"
    store = ObservationStore(path)
    s1 = store.start_session(apab_version="1", settings={}, started_ms=1_000)
    store.record_assignment(s1, 1_000, [{"relationship_id": "r", "worker": 0, "component": 0, "stratum": "s",
                                         "load": 1.0, "reason": "start"}], {})
    store.insert("obs_gaps", {"session_id": s1, "kind": "feed_down", "start_ms": 5_000, "end_ms": 7_000})
    store.flush()
    store.close()
    store = ObservationStore(path)
    assert store.close_unfinished_sessions() == [(s1, 7_000)]
    store.close()
    conn = sqlite3.connect(path)
    assert conn.execute("SELECT until_ms, end_reason FROM obs_assignment").fetchall() == [(7_000, "crash")]
    conn.close()
