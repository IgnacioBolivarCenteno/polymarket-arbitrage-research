"""Virtual positions (apab.observe.virtual): exit values against hand-computed books (fees on and
off, thin bids), milestones, mark cadence, dedupe, restart persistence, resolution, max_age,
unloaded, the cap - and the Observer recording them by default. Offline, in-memory books."""

import json
import logging
import random
import sqlite3
from types import SimpleNamespace

import pytest

from apab.arb.detector import RelationshipEvaluator, parse_end_ms
from apab.arb.fees import FeeSchedule
from apab.arb.ladders import bid_ladder
from apab.config import ObserveSettings, Settings, StrategySettings
from apab.models import (
    BookSnapshot,
    Level,
    Market,
    Outcome,
    Relationship,
    RelationshipKind,
    RelationshipMarket,
)
from apab.observe.recorder import Observer
from apab.observe.store import ObservationStore
from apab.observe.virtual import (
    DETACH_GRACE_MS,
    VirtualPositions,
    mark_interval_ms,
    sell_proceeds,
)
from apab.polymarket.books import OrderBookStore
from apab.storage.db import Database

NOW = parse_end_ms("2026-11-03T00:00:00Z")
FAR = "2026-11-20T00:00:00Z"
PAST = "2026-11-02T00:00:00Z"
DAY = 86_400_000
MIN = 60_000


class Clock:
    def __init__(self, t: float = 1000.0):
        self.t = t

    def __call__(self) -> float:
        return self.t


def market(cid, *, fee=None, end=FAR):
    kw = {} if fee is None else {"fees_enabled": True, "fee_rate": fee[0], "fee_exponent": fee[1]}
    return Market(condition_id=cid, question=f"Will {cid}?", yes_token_id=f"{cid}-Y", no_token_id=f"{cid}-N",
                  end_date=end, min_order_size=5.0, **kw)


def fake_plan(holdings, cost, payout, at_limits=None):
    """What on_window_open reads of a Plan: buys (token id / condition id / outcome, shares), cost,
    cost_at_limits, worst_case_payout."""
    buys = []
    for token, shares in holdings.items():
        cid, side = token.rsplit("-", 1)
        token_input = SimpleNamespace(token_id=token, condition_id=cid, outcome=Outcome.YES if side == "Y" else Outcome.NO)
        buys.append(SimpleNamespace(token=token_input, shares=shares))
    return SimpleNamespace(buys=buys, cost=cost, cost_at_limits=cost if at_limits is None else at_limits,
                           worst_case_payout=payout)


def fake_ev(*markets, deadline=None):
    return SimpleNamespace(markets={m.condition_id: m for m in markets}, deadline_ms=lambda: deadline)


def make(path, store=None, books=None, session_id=1, **observe):
    books = books if books is not None else OrderBookStore(clock=Clock())
    store = store if store is not None else ObservationStore(path / "observe.db")
    settings = Settings(observe=ObserveSettings(**observe))
    vps = VirtualPositions(settings, store, session_id=session_id)
    books.add_listener(vps.on_book_change)
    return SimpleNamespace(books=books, store=store, vps=vps, now=NOW, rids=set())


def bids(env, token, levels):
    env.books.apply_snapshot(token, levels, [(0.99, 1000)])


def open_vp(env, holdings=None, cost=9.0, payout=10.0, rid="rel", window_id=1, markets=None, deadline=None):
    holdings = holdings or {"A-Y": 10.0, "B-Y": 10.0}
    markets = markets or [market(c) for c in sorted({t.rsplit("-", 1)[0] for t in holdings})]
    env.rids.add(rid)
    return env.vps.on_window_open(window_id, rid, fake_ev(*markets, deadline=deadline),
                                  fake_plan(holdings, cost, payout), None, env.books, env.now)


def tick(env, ms=0):
    """Like the runtime: the book changes made the relationships be evaluated, then the tick."""
    env.now += ms
    for rid in sorted(env.rids):
        env.vps.on_evaluated(rid, env.books, env.now)
    env.vps.tick(env.books, env.now)


def rows(env, table="obs_vpositions"):
    env.store.flush()
    return [dict(r) for r in env.store.query(f"SELECT * FROM {table} ORDER BY rowid")]


def marks(env, vid=None):
    return [(r["ts_ms"] - NOW, round(r["exit_value"], 6), round(r["sellable_fraction"], 6))
            for r in rows(env, "obs_vp_marks") if vid is None or r["vp_id"] == vid]


def two_leg(env, a=0.40, b=0.45, **kw):
    bids(env, "A-Y", [(a, 100)])
    bids(env, "B-Y", [(b, 100)])
    return open_vp(env, **kw)


# ----------------------------------------------------------------------------- exit values


def test_sell_proceeds_walks_the_bids_fee_free_and_with_fees():
    book = [Level(0.40, 100), Level(0.50, 60), Level(0.48, 30)]  # out of order on purpose
    assert sell_proceeds(book, FeeSchedule(), 100) == pytest.approx((60 * 0.50 + 30 * 0.48 + 10 * 0.40, 100))
    fees = FeeSchedule(rate=0.02, exponent=1.0)  # fee per share = 0.02 * p * (1 - p)
    expected = 60 * (0.50 - 0.005) + 30 * (0.48 - 0.02 * 0.48 * 0.52) + 10 * (0.40 - 0.02 * 0.40 * 0.60)
    assert sell_proceeds(book, fees, 100) == pytest.approx((expected, 100))
    assert expected == pytest.approx(47.90224)


def test_sell_proceeds_thin_bids_and_level_rules():
    assert sell_proceeds([Level(0.5, 30)], FeeSchedule(), 100) == pytest.approx((15.0, 30))
    assert sell_proceeds([], FeeSchedule(), 10) == (0.0, 0.0)
    # below the 0.001 floor, invalid levels and levels whose fee eats the price are not walked
    junk = [Level(0.0005, 1000), Level(float("nan"), 5), Level(0.3, -1), Level(1.0, 5)]
    assert sell_proceeds(junk, FeeSchedule(), 10) == (0.0, 0.0)
    greedy = FeeSchedule(rate=4.0, exponent=1.0)  # fee(0.002) = 0.007984 > 0.002: net < 0, skipped
    assert sell_proceeds([Level(0.002, 50), Level(0.9, 5)], greedy, 10) == pytest.approx(
        (5 * (0.9 - 4.0 * 0.9 * 0.1), 5))


def test_sell_proceeds_matches_the_solver_bid_ladder():
    rng = random.Random(7)
    for _ in range(300):
        levels = [Level(round(rng.uniform(0.0005, 0.999), 3), round(rng.uniform(0.5, 80), 2))
                  for _ in range(rng.randint(0, 12))]
        fees = rng.choice([FeeSchedule(), FeeSchedule(rate=rng.uniform(0, 0.3), exponent=rng.choice([0.5, 1, 2]))])
        shares = rng.uniform(1, 300)
        book = BookSnapshot(token_id="T", bids=tuple(levels), asks=())
        left, value = shares, 0.0
        for lv in bid_ladder(book, fees, max_levels=1000):
            take = min(left, lv.size)
            value += take * lv.unit_value
            left -= take
        got, sold = sell_proceeds(levels, fees, shares)
        assert got == pytest.approx(value, abs=1e-9) and sold == pytest.approx(shares - left, abs=1e-9)


def test_exit_value_of_a_basket_with_fees_and_thin_bids(tmp_path):
    env = make(tmp_path)
    bids(env, "A-Y", [(0.50, 6), (0.48, 3), (0.40, 100)])
    bids(env, "B-Y", [(0.50, 4)])
    vid = open_vp(env, markets=[market("A", fee=(0.02, 1.0)), market("B")])
    a = 6 * (0.50 - 0.005) + 3 * (0.48 - 0.02 * 0.48 * 0.52) + 1 * (0.40 - 0.02 * 0.40 * 0.60)
    assert marks(env, vid) == [(0, round(a + 4 * 0.50, 6), round((10 + 4) / 20, 6))]
    row = rows(env)[0]
    assert json.loads(row["holdings"]) == {"A-Y": 10.0, "B-Y": 10.0}
    assert json.loads(row["legs"])["A-Y"] == {"cid": "A", "outcome": "YES", "fee_rate": 0.02, "fee_exponent": 1.0,
                                              "taker_only": True, "end_ms": parse_end_ms(FAR)}
    assert (row["entry_cost"], row["guaranteed_payout"], row["basket_sig"], row["window_id"]) == (9.0, 10.0,
                                                                                                "A-Y,B-Y", 1)


# ----------------------------------------------------------------------------- milestones, marks


def test_milestones_and_max_exit_value(tmp_path):
    env = make(tmp_path)
    vid = two_leg(env)  # 10 x 0.40 + 10 x 0.45 = 8.5 for a cost of 9 and a payout of 10
    row = rows(env)[0]
    assert (row["max_exit_value"], row["max_exit_ms"], row["ms_to_breakeven"]) == (8.5, NOW, None)
    bids(env, "B-Y", [(0.55, 100)])  # 9.5: break-even, 25 % (9.25) and 50 % (9.5)
    tick(env, 1000)
    row = rows(env)[0]
    assert [row[c] for c in ("ms_to_breakeven", "ms_to_25", "ms_to_50", "ms_to_75")] == [1000, 1000, 1000, None]
    bids(env, "B-Y", [(0.45, 100)])  # back down: nothing is unset
    tick(env, 1000)
    bids(env, "A-Y", [(0.46, 100)])
    bids(env, "B-Y", [(0.55, 100)])  # 10.1: 75 %, 90 % and full
    tick(env, 1000)
    row = rows(env)[0]
    assert [row[c] for c in ("ms_to_breakeven", "ms_to_75", "ms_to_90", "ms_to_full")] == [1000, 3000, 3000, 3000]
    assert (round(row["max_exit_value"], 6), row["max_exit_ms"]) == (10.1, NOW + 3000)
    assert marks(env, vid) == [(0, 8.5, 1.0), (1000, 9.5, 1.0), (2000, 8.5, 1.0), (3000, 10.1, 1.0)]


def test_revalued_at_most_once_a_second_and_only_after_a_book_change(tmp_path):
    env = make(tmp_path)
    two_leg(env)
    assert env.vps.counters()["vp_valuations"] == 1  # at opening
    tick(env, 1000)
    assert env.vps.counters()["vp_valuations"] == 1  # nothing changed
    bids(env, "A-Y", [(0.41, 100)])
    bids(env, "C-Y", [(0.41, 100)])  # not held
    tick(env, 1000)
    assert env.vps.counters()["vp_valuations"] == 2
    bids(env, "A-Y", [(0.42, 100)])
    tick(env, 500)  # valued 500 ms ago: waits for the next tick
    assert env.vps.counters()["vp_valuations"] == 2
    tick(env, 500)
    assert env.vps.counters()["vp_valuations"] == 3


class CountingBooks:
    """An OrderBookStore wrapper that records which books get read."""

    def __init__(self, books):
        self.books = books
        self.reads = []

    def get_fresh(self, token_id, max_silence_ms):
        self.reads.append(token_id)
        return self.books.get_fresh(token_id, max_silence_ms)


def test_only_the_legs_whose_book_changed_are_walked_again(tmp_path):
    env = make(tmp_path)
    for c, b in zip("ABC", (0.40, 0.45, 0.50), strict=True):
        bids(env, f"{c}-Y", [(b, 100)])
    vid = open_vp(env, holdings={"A-Y": 10.0, "B-Y": 10.0, "C-Y": 10.0}, cost=12.0, payout=20.0)
    other = open_vp(env, holdings={"A-Y": 5.0}, cost=1.0, payout=5.0, rid="rel2", window_id=2)
    counting = CountingBooks(env.books)
    bids(env, "B-Y", [(0.55, 100)])
    env.now += 1000
    env.vps.on_evaluated("rel2", counting, env.now)  # its position holds no changed book: nothing read
    assert counting.reads == []
    env.vps.on_evaluated("rel", counting, env.now)
    assert counting.reads == ["B-Y"]  # A-Y and C-Y keep their walks
    assert marks(env, vid)[-1] == (1000, 14.5, 1.0) and len(marks(env, other)) == 1  # 13.5 + 1.0
    bids(env, "A-Y", [(0.30, 100)])  # held by both positions; no evaluation: the tick values them
    env.now += 1000
    env.vps.tick(counting, env.now)
    assert counting.reads == ["B-Y"]  # one tick of grace for an evaluation to value them
    env.vps.tick(counting, env.now)
    assert counting.reads == ["B-Y", "A-Y"]  # read once for both
    assert marks(env, vid)[-1] == (2000, 13.5, 1.0) and marks(env, other)[-1] == (2000, 1.5, 1.0)


def test_mark_cadence_threshold_and_pending_marks(tmp_path):
    env = make(tmp_path, vp_max_days=2)
    vid = two_leg(env)  # 8.5 at 0
    bids(env, "B-Y", [(0.45005, 100)])  # +0.0005: under max(0.001, 0.1 %)
    tick(env, 1000)
    bids(env, "B-Y", [(0.455, 100)])  # 8.55: a mark (1 s cadence in the first 5 minutes)
    tick(env, 1000)
    bids(env, "B-Y", [(0.46, 100)])  # 8.6
    tick(env, 1000)
    assert marks(env, vid) == [(0, 8.5, 1.0), (2000, 8.55, 1.0), (3000, 8.6, 1.0)]
    # after 5 minutes: one a minute; a newer value waits and the latest is written when allowed
    env.now = NOW + 6 * MIN
    bids(env, "B-Y", [(0.47, 100)])
    tick(env)
    bids(env, "B-Y", [(0.48, 100)])
    tick(env, 10_000)
    bids(env, "B-Y", [(0.49, 100)])
    tick(env, 10_000)
    tick(env, 30_000)  # 50 s after the last mark: still waiting
    assert marks(env, vid)[-1] == (6 * MIN, 8.7, 1.0)
    tick(env, 10_000)  # 60 s: the latest value, at the time it was seen
    assert marks(env, vid)[-1] == (6 * MIN + 20_000, 8.9, 1.0)
    # back near the last mark before it could be written: nothing to write
    bids(env, "B-Y", [(0.50, 100)])
    tick(env, 1000)
    bids(env, "B-Y", [(0.49, 100)])
    tick(env, 1000)
    tick(env, 120_000)
    assert marks(env, vid)[-1] == (6 * MIN + 20_000, 8.9, 1.0)
    # after 24 h: one per 15 minutes
    env.now = NOW + DAY + 10_000
    bids(env, "B-Y", [(0.30, 100)])
    tick(env)
    bids(env, "B-Y", [(0.31, 100)])
    tick(env, 10_000)
    tick(env, 14 * MIN - 10_000)
    assert marks(env, vid)[-1] == (DAY + 10_000, 7.0, 1.0)
    tick(env, MIN)
    assert marks(env, vid)[-1] == (DAY + 20_000, 7.1, 1.0)
    # always one when marking stops (here past vp_max_days, two days after opening: awaiting resolution)
    env.now = NOW + 2 * DAY + 1
    tick(env)
    assert marks(env, vid)[-1] == (2 * DAY + 1, 7.1, 1.0)
    assert (rows(env)[0]["close_reason"], rows(env)[0]["awaiting_ms"]) == (None, NOW + 2 * DAY + 1)
    assert [mark_interval_ms(a) for a in (0, 5 * MIN - 1, 5 * MIN, DAY - 1, DAY)] == [1000, 1000, MIN, MIN, 15 * MIN]


def test_shutdown_writes_the_waiting_mark_and_keeps_positions_open(tmp_path):
    env = make(tmp_path)
    vid = two_leg(env)
    env.now = NOW + 10 * MIN
    bids(env, "B-Y", [(0.47, 100)])
    tick(env)  # 8.7, marked
    bids(env, "B-Y", [(0.48, 100)])
    tick(env, 1000)  # 8.8 waits for the 60 s cadence
    env.vps.close(env.now)
    assert marks(env, vid)[-2:] == [(10 * MIN, 8.7, 1.0), (10 * MIN + 1000, 8.8, 1.0)]
    assert rows(env)[0]["closed_ms"] is None and env.vps.counters()["vps_open"] == 1


def test_a_token_without_a_fresh_book_leaves_the_value_unknown(tmp_path):
    env = make(tmp_path)
    bids(env, "A-Y", [(0.40, 100)])
    vid = open_vp(env)  # B-Y has no book
    assert marks(env, vid) == [] and env.vps.counters()["vp_unpriced"] == 1
    bids(env, "B-Y", [(0.45, 100)])
    tick(env, 1000)
    assert marks(env, vid) == [(1000, 8.5, 1.0)]
    env.books.mark_dirty("A-Y", "feed disconnected")
    tick(env, 1000)
    assert marks(env, vid) == [(1000, 8.5, 1.0)] and env.vps.counters()["vp_unpriced"] == 2
    bids(env, "A-Y", [(0.50, 100)])  # back
    tick(env, 1000)
    assert marks(env, vid)[-1] == (3000, 9.5, 1.0)


# ----------------------------------------------------------------------------- dedupe, cap


def test_one_open_position_per_relationship_and_basket(tmp_path):
    env = make(tmp_path)
    first = two_leg(env)
    assert open_vp(env, window_id=2) == first  # same basket: linked
    other_basket = open_vp(env, holdings={"A-N": 10.0, "B-N": 10.0}, cost=9.5, payout=10.0, window_id=3)
    other_rel = open_vp(env, rid="rel2", window_id=4)
    assert len({first, other_basket, other_rel}) == 3
    c = env.vps.counters()
    assert (c["vps_open"], c["vps_opened"], c["vps_linked"]) == (3, 3, 1)
    assert [r["window_id"] for r in rows(env)] == [1, 3, 4]


def test_no_new_position_past_vp_max_open(tmp_path, caplog):
    env = make(tmp_path, vp_max_open=1)
    first = two_leg(env)
    with caplog.at_level(logging.WARNING, logger="apab.observe.virtual"):
        assert open_vp(env, rid="rel2", window_id=2) is None
        assert open_vp(env, rid="rel3", window_id=3) is None
    assert open_vp(env, window_id=4) == first  # linking still works
    c = env.vps.counters()
    assert (c["vps_open"], c["vps_capped"], c["vps_linked"]) == (1, 2, 1)
    assert sum("vp_max_open" in r.getMessage() for r in caplog.records) == 1  # logged once
    assert open_vp(make(tmp_path / "zero", vp_max_open=0)) is None


def test_no_position_without_a_plan_or_with_unusable_fees(tmp_path):
    env = make(tmp_path)
    assert env.vps.on_window_open(1, "rel", fake_ev(market("A")), None, None, env.books, env.now) is None
    bad = Market(condition_id="A", question="?", yes_token_id="A-Y", no_token_id="A-N", end_date=FAR,
                 fees_enabled=True, fee_rate=float("nan"))
    assert open_vp(env, holdings={"A-Y": 5.0}, markets=[bad]) is None
    assert env.vps.counters()["vp_errors"] == 1 and rows(env) == []


# ----------------------------------------------------------------------------- restart


def test_open_positions_persist_across_restarts(tmp_path):
    env = make(tmp_path)
    vid = two_leg(env)
    bids(env, "B-Y", [(0.55, 100)])  # 9.5: break-even, 25 %, 50 %
    tick(env, 1000)
    env.vps.close(env.now)
    env.store.flush()
    # a new run on the same observe.db (new books)
    again = make(tmp_path, store=env.store, session_id=2)
    again.now = NOW + 3_600_000
    c = again.vps.counters()
    assert (c["vps_restored"], c["vps_open"]) == (1, 1)
    # its first resolution check asks about every market it holds (resolved while nothing ran?)
    assert again.vps.resolution_candidates(again.now) == {"A", "B"}
    assert again.vps.resolution_candidates(again.now + 1000) == set()
    assert open_vp(again, window_id=9) == vid  # the same basket links to the restored position
    bids(again, "A-Y", [(0.40, 100)])
    bids(again, "B-Y", [(0.5505, 100)])  # 9.505: within 0.1 % of the restored last mark (9.5): no mark
    tick(again, 1000)
    assert len(marks(again, vid)) == 2
    bids(again, "A-Y", [(0.46, 100)])  # 10.105: 75 %, 90 %, full - milestones count from the first opening
    tick(again, 1000)
    row = rows(again)[0]
    assert (row["ms_to_breakeven"], row["ms_to_50"], row["ms_to_full"]) == (1000, 1000, 3_600_000 + 2000)
    assert marks(again, vid)[-1] == (3_600_000 + 2000, 10.105, 1.0)
    assert row["closed_ms"] is None and len(rows(again)) == 1


def test_a_position_whose_event_resolved_while_nothing_ran_still_closes_resolved(tmp_path):
    env = make(tmp_path)
    vid = two_leg(env)
    env.vps.close(env.now)
    again = make(tmp_path, store=env.store, session_id=2)
    later = NOW + 5 * DAY
    again.vps.on_universe(frozenset(), later)  # the event closed meanwhile: out of the universe
    assert again.vps.resolution_candidates(later) == {"A", "B"}  # asked before giving up on it
    again.vps.on_market_resolved("A", (1.0, 0.0), later + 1000)
    again.vps.on_market_resolved("B", (0.0, 1.0), later + 1000)
    row = rows(again)[0]
    assert (row["id"], row["close_reason"], row["final_payout"], row["resolved_ms"]) == (
        vid, "resolved", 10.0, later + 1000)


def test_unreadable_rows_are_closed_not_fatal(tmp_path):
    store = ObservationStore(tmp_path / "observe.db")
    store.insert("obs_vpositions", {"relationship_id": "rel", "opened_ms": NOW, "holdings": {"A-Y": 1.0}})
    store.flush()
    env = make(tmp_path, store=store)
    assert env.vps.counters()["vps_unrestorable"] == 1 and env.vps.counters()["vps_open"] == 0
    assert rows(env)[0]["close_reason"] == "unloaded"


def test_older_observe_db_files_get_the_new_columns(tmp_path):
    path = tmp_path / "old.db"
    conn = sqlite3.connect(path)
    conn.executescript(  # the version 1 tables
        "CREATE TABLE obs_vpositions (id INTEGER PRIMARY KEY, session_id INTEGER, relationship_id TEXT NOT NULL, "
        "basket_sig TEXT, opened_ms INTEGER NOT NULL, window_id INTEGER, holdings TEXT, entry_cost REAL, "
        "entry_cost_at_limits REAL, guaranteed_payout REAL, deadline_ms INTEGER, max_exit_value REAL, "
        "max_exit_ms INTEGER, ms_to_breakeven INTEGER, ms_to_25 INTEGER, ms_to_50 INTEGER, ms_to_75 INTEGER, "
        "ms_to_90 INTEGER, ms_to_full INTEGER, closed_ms INTEGER, close_reason TEXT, final_payout REAL, "
        "resolved_ms INTEGER); "
        "CREATE TABLE obs_landscape (id INTEGER PRIMARY KEY, relationship_id TEXT NOT NULL, hour_ms INTEGER NOT NULL, "
        "evaluations INTEGER, book_updates INTEGER, opportunity_ms INTEGER, best_profit REAL, min_gap_yes REAL, "
        "med_gap_yes REAL, min_gap_no REAL, med_gap_no REAL); "
        "INSERT INTO obs_vpositions (relationship_id, opened_ms, holdings) VALUES ('old', 1, '{}');")
    conn.close()
    store = ObservationStore(path)
    assert {"legs"} <= store.columns["obs_vpositions"]
    assert {"n_gap_yes", "n_gap_no"} <= store.columns["obs_landscape"]
    assert store.query("SELECT relationship_id, legs FROM obs_vpositions")[0][:] == ("old", None)
    store.close()


# ----------------------------------------------------------------------------- resolution, closing


def test_resolution_closes_with_the_final_payout(tmp_path):
    env = make(tmp_path)
    vid = two_leg(env)
    assert env.vps.resolution_candidates(env.now) == set()
    env.vps.on_market_resolved("A", None, env.now)  # the feed says resolved: ask Gamma
    env.vps.on_market_resolved("Z", (1.0, 0.0), env.now)  # not held: ignored
    assert env.vps.resolution_candidates(env.now) == {"A"}
    env.vps.on_market_resolved("A", (0.0, 1.0), env.now + 1000)  # A lost: its YES pays 0
    assert env.vps.resolution_candidates(env.now) == set() and rows(env)[0]["closed_ms"] is None
    tick(env, 2000)  # revalued: A redeems at 0, B still sells at its bid
    assert marks(env, vid)[-1] == (2000, 4.5, 1.0)
    env.vps.on_market_resolved("B", (1.0, 0.0), env.now + 500)
    row = rows(env)[0]
    assert (row["close_reason"], row["closed_ms"], row["resolved_ms"], row["final_payout"]) == (
        "resolved", NOW + 2500, NOW + 2500, 10.0)
    assert marks(env, vid)[-1] == (2500, 10.0, 1.0)
    c = env.vps.counters()
    assert (c["vps_open"], c["vps_closed"], c["vps_closed_resolved"]) == (0, 1, 1)
    env.vps.on_market_resolved("A", (0.0, 1.0), env.now)  # closed already: nothing
    assert len(rows(env)) == 1


def test_markets_past_their_end_date_are_resolution_candidates(tmp_path):
    env = make(tmp_path)
    bids(env, "A-Y", [(0.4, 100)])
    bids(env, "B-Y", [(0.4, 100)])
    open_vp(env, markets=[market("A", end=PAST), market("B")])
    assert env.vps.resolution_candidates(env.now) == {"A"}
    env.vps.on_market_resolved("A", (float("nan"), 1.0), env.now)  # unusable prices: ignored, counted
    assert env.vps.resolution_candidates(env.now) == {"A"} and env.vps.counters()["vp_errors"] == 1


def test_past_max_age_positions_await_their_resolution(tmp_path):
    # (not closed "max_age": no longer marked, still open until its markets resolve)
    env = make(tmp_path, vp_max_days=1)
    vid = two_leg(env)
    tick(env, DAY)
    assert rows(env)[0]["closed_ms"] is None
    tick(env, 10_000)
    row = rows(env)[0]
    assert (row["close_reason"], row["closed_ms"], row["awaiting_ms"]) == (None, None, NOW + DAY + 10_000)
    assert marks(env, vid)[-1] == (DAY + 10_000, 8.5, 1.0)


def test_unloaded_after_leaving_the_universe_unless_resolving(tmp_path):
    env = make(tmp_path)
    live = two_leg(env)
    bids(env, "C-Y", [(0.4, 100)])
    ending = open_vp(env, holdings={"C-Y": 10.0}, cost=3.0, payout=10.0, rid="rel2", window_id=2,
                     markets=[market("C", end="2026-11-03T00:10:00Z")])
    back = open_vp(env, rid="rel3", window_id=3)
    env.vps.tick(env.books, env.now)
    env.vps.on_universe(frozenset({"other"}), env.now)
    assert env.vps.counters()["vps_detached"] == 3
    assert env.vps.resolution_candidates(env.now) == {"A", "B", "C"}  # learn a resolution before deciding
    before = env.vps.counters()["vp_valuations"]
    bids(env, "A-Y", [(0.45, 100)])
    tick(env, 1000)
    assert env.vps.counters()["vp_valuations"] == before  # out of the universe: not valued
    env.vps.on_universe(frozenset({"rel3"}), env.now)  # rel3 is back
    tick(env, DETACH_GRACE_MS - 2000)  # 1 s short of the grace
    assert [r["closed_ms"] for r in rows(env)] == [None, None, None]
    tick(env, 10_000)
    by_id = {r["id"]: r for r in rows(env)}
    assert (by_id[live]["close_reason"], by_id[live]["closed_ms"]) == ("unloaded", NOW)
    assert by_id[live]["closed_ms"] == NOW and marks(env, live)[-1] == (0, 8.5, 1.0)
    assert by_id[ending]["closed_ms"] is None  # its market is past its end date: waits for the resolution
    assert by_id[back]["closed_ms"] is None
    assert env.vps.resolution_candidates(env.now) == {"C"}
    env.vps.on_market_resolved("C", (1.0, 0.0), env.now)
    assert {r["id"]: r["close_reason"] for r in rows(env)}[ending] == "resolved"


# ----------------------------------------------------------------------------- the Observer


def build_rel(books, mk):
    """A 4-question negRisk event (at_most_one): NO asks 0.60/0.60/0.70 for 50 shares (1.90 a set
    paying >= 2); NO bids 0.58/0.58/0.67 (YES asks mirrored)."""
    for c, (bid, ask) in zip("ABCD", ((0.40, 0.42), (0.40, 0.42), (0.30, 0.33), (0.004, 0.01)), strict=True):
        mk[c] = market(c)
        books.apply_snapshot(f"{c}-Y", [(bid, 50)], [(ask, 100)], min_order_size=5)
        books.apply_snapshot(f"{c}-N", [(round(1 - ask, 6), 100)], [(round(1 - bid, 6), 50)], min_order_size=5)
    return Relationship(id="rel", kind=RelationshipKind.NEGRISK_PARTITION, title="t",
                        markets=[RelationshipMarket(alias=c, condition_id=c) for c in "ABCD"],
                        constraints=["at_most_one(A, B, C, D)"])


def test_the_observer_records_virtual_positions_and_landscape_by_default(tmp_path):
    clock = Clock()
    books = OrderBookStore(clock=clock)
    mk = {}
    rel = build_rel(books, mk)
    settings = Settings(strategy=StrategySettings(max_days_to_resolution=90.0), observe=ObserveSettings())
    db = Database(tmp_path / "apab.db")
    store = ObservationStore(tmp_path / "observe.db")
    obs = Observer(settings, db, store, session_id=store.start_session(apab_version="t", settings={},
                                                                         started_ms=NOW))
    books.add_listener(lambda token: obs.on_book_change(token, NOW))
    ev = RelationshipEvaluator(rel, mk, settings)
    obs.set_universe({"rel": ev}, {"rel": "top"}, NOW)
    obs.observe("rel", books, now_mono=clock(), now_ms=NOW)
    store.flush()
    w = dict(store.query("SELECT * FROM obs_windows")[0])
    vp = dict(store.query("SELECT * FROM obs_vpositions")[0])
    assert w["vp_id"] == vp["id"] and vp["window_id"] == w["id"]
    holdings = json.loads(vp["holdings"])
    assert set(holdings) == {"A-N", "B-N", "C-N"} and vp["basket_sig"] == "A-N,B-N,C-N"
    assert vp["entry_cost"] <= 100 + 1e-9 and vp["guaranteed_payout"] > vp["entry_cost"]
    no_bid = {"A-N": 0.58, "B-N": 0.58, "C-N": 0.67}
    mark = dict(store.query("SELECT * FROM obs_vp_marks")[0])
    assert mark["exit_value"] == pytest.approx(sum(s * no_bid[t] for t, s in holdings.items()))
    assert obs.counters()["vps_open"] == 1
    # a book change is revalued by the evaluation it triggers, on that evaluation's books
    books.apply_snapshot("A-N", [(0.59, 100)], [(0.60, 50)], min_order_size=5)
    obs.observe("rel", books, now_mono=clock(), now_ms=NOW + 1500)
    store.flush()
    last = dict(store.query("SELECT * FROM obs_vp_marks ORDER BY ts_ms DESC LIMIT 1")[0])
    assert last["ts_ms"] == NOW + 1500
    assert last["exit_value"] == pytest.approx(mark["exit_value"] + 0.01 * holdings["A-N"])
    # the landscape row of that hour is written at the first tick of the next one
    obs.tick(books, now_mono=clock(), now_ms=NOW + 1000)
    clock.t += 3600
    books.mark_feed_alive(books.tokens())
    obs.tick(books, now_mono=clock(), now_ms=NOW + 3_600_000)
    store.flush()
    land = [dict(r) for r in store.query("SELECT * FROM obs_landscape ORDER BY hour_ms")]
    # (the second row: the new hour's checkpoint, landscape_flush_s after the first tick)
    assert len(land) == 2 and land[0]["hour_ms"] == NOW and land[0]["evaluations"] >= 1
    assert land[0]["min_gap_no"] == pytest.approx(-0.1) and land[0]["n_gap_no"] >= 1
    assert land[0]["best_profit"] > 0 and land[0]["opportunity_ms"] >= 1000
    # a new run restores the position; the same basket links to it again
    obs.close("stopped", NOW + 3_600_000)
    store.flush()
    again = Observer(settings, db, store, session_id=2)
    assert again.counters()["vps_restored"] == 1
    again.set_universe({"rel": ev}, {"rel": "top"}, NOW + 3_700_000)
    again.observe("rel", books, now_mono=clock(), now_ms=NOW + 3_700_000)
    store.flush()
    assert [r["vp_id"] for r in store.query("SELECT vp_id FROM obs_windows ORDER BY id")] == [vp["id"]] * 2
    assert len(store.query("SELECT id FROM obs_vpositions")) == 1


def test_past_max_age_a_position_resolves_with_its_payout_and_frees_the_cap(tmp_path):
    env = make(tmp_path, vp_max_days=1, vp_max_open=1)
    vid = two_leg(env)
    assert open_vp(env, holdings={"A-Y": 5.0}, rid="other", window_id=2) is None  # capped: one marked already
    tick(env, DAY + 10_000)  # past vp_max_days: awaiting resolution, no longer marked
    c = env.vps.counters()
    assert (c["vps_open"], c["vps_awaiting"], c["vps_to_awaiting"]) == (1, 1, 1)
    n_marks = len(marks(env, vid))
    bids(env, "A-Y", [(0.30, 100)])
    tick(env, 2000)
    assert len(marks(env, vid)) == n_marks  # not valued any more
    # the cap counts only positions still marked; the same basket opens a new marked position
    again = open_vp(env, window_id=3)
    assert again is not None and again != vid
    # restart: the awaiting position is restored awaiting, its markets still asked about
    env.store.flush()
    restored = VirtualPositions(Settings(observe=ObserveSettings(vp_max_days=1, vp_max_open=1)), env.store,
                                session_id=2)
    assert restored.counters()["vps_awaiting"] == 1
    assert restored.resolution_candidates(env.now) == {"A", "B"}  # the first check sweeps every market
    restored.on_market_resolved("A", (1.0, 0.0), env.now + 1)
    restored.on_market_resolved("B", (0.0, 1.0), env.now + 2)
    row = next(r for r in rows(env) if r["id"] == vid)
    assert (row["close_reason"], row["final_payout"], row["resolved_ms"], row["awaiting_ms"]) == (
        "resolved", 10.0, env.now + 2, NOW + DAY + 10_000)
    assert restored.counters()["vps_awaiting"] == 0
