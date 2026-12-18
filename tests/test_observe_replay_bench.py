"""Evaluation cost: the replay benchmark on a small synthetic recording (deterministic, its
digest pinned so that a change in what the observer records cannot pass unnoticed), the warm
simplex of the "lp" gap shape against HiGHS, and the exact hot-path rewrites (incrementally
sorted book levels, the fresh-book view, ``Market.in_resolution``)."""

from __future__ import annotations

import json
import random
import sqlite3
from datetime import UTC, datetime, timedelta
from pathlib import Path

import numpy as np
import pytest
import zstandard
from scipy.optimize import linprog
from test_observe_gap import random_case

import apab.observe.gap as gap_mod
from apab.arb.detector import RelationshipEvaluator
from apab.models import (
    Event,
    Market,
    Relationship,
    RelationshipKind,
    RelationshipMarket,
    RelationshipStatus,
    Side,
)
from apab.observe.gap import GapFunction, WarmLP
from apab.observe.recorder import FreshBooks
from apab.observe.replay_bench import Replay, StackSampler, digest
from apab.polymarket.books import OrderBookStore
from apab.storage.db import Database

T0 = 1_795_420_800_000  # 2026-11-23 08:00 UTC: the synthetic recording's first record
END = (datetime.fromtimestamp(T0 / 1000, UTC) + timedelta(days=10)).strftime("%Y-%m-%dT%H:%M:%SZ")
MARKETS = {"0xa1": ("101", "102"), "0xa2": ("103", "104"), "0xa3": ("105", "106")}  # cid -> (YES, NO)
# The digest of what the synthetic replay records. A change here means the observer records
# something else: if that is intended, say so in the change and update this value. With
# observe.eval_on_top_change_only on (the default) one of the 11 evaluations is skipped: only
# obs_landscape.evaluations differs from SYNTHETIC_DIGEST_EVERY_EVAL (10 instead of 11), and the
# digest without the evaluation counts (SYNTHETIC_STATES) is the same either way.
SYNTHETIC_DIGEST = "1d872a327a3602e6aa7fd4a793227c309366cebf4188d9a5c73b755f7481465e"
SYNTHETIC_DIGEST_EVERY_EVAL = "8d05ebcc927068a446af53d8c965af6e079cf54f0e9ed7eb05f4ec6ec625935f"
SYNTHETIC_STATES = "2e755014ef186925e42fcf3601f4fccadac3444b7c00e596c7c510865247207f"


# ------------------------------------------------------------------------------------- recording


def seed_catalog(path: Path) -> None:
    db = Database(path)
    try:
        db.upsert_events([Event(event_id="E1", slug="e1", title="Who wins?", neg_risk=True, liquidity=50_000.0,
                                volume=90_000.0, tags=("Politics",))])
        db.upsert_markets([Market(condition_id=c, question=f"Will {c} win?", yes_token_id=y, no_token_id=n,
                                  event_id="E1", neg_risk=True, end_date=END, min_order_size=5.0)
                           for c, (y, n) in MARKETS.items()])
        aliases = [f"m{i}" for i in range(len(MARKETS))]
        db.save_relationship(Relationship(
            id="nr-synth", kind=RelationshipKind.NEGRISK_PARTITION, title="Who wins?",
            markets=[RelationshipMarket(a, c) for a, c in zip(aliases, MARKETS, strict=True)],
            constraints=[f"exactly_one({', '.join(aliases)})"], status=RelationshipStatus.VERIFIED,
            verification={"event_id": "E1"}, created_at="2026-11-01T00:00:00Z"))  # a fixed age: it is recorded
    finally:
        db.close()


def books(t: int, yes_ask: float, yes_bid: float) -> list[dict]:
    """Every market's YES book (bid, ask) and its mirrored NO book, as the feed's "book" events."""
    out = []
    for cid, (yes, no) in MARKETS.items():
        for token, bid, ask in ((yes, yes_bid, yes_ask), (no, round(1 - yes_ask, 4), round(1 - yes_bid, 4))):
            out.append({"event_type": "book", "market": cid, "asset_id": token, "timestamp": str(t - 40),
                        "hash": f"h{t}{token}", "tick_size": "0.01",
                        "bids": [{"price": f"{bid:g}", "size": "100"}, {"price": f"{bid - 0.05:g}", "size": "40"}],
                        "asks": [{"price": f"{ask:g}", "size": "100"}, {"price": f"{ask + 0.05:g}", "size": "40"}]})
    return out


def price_change(t: int, token: str, cid: str, side: str, price: float, size: float, bid: float, ask: float) -> dict:
    return {"event_type": "price_change", "market": cid, "timestamp": str(t - 30),
            "price_changes": [{"asset_id": token, "price": f"{price:g}", "size": f"{size:g}", "side": side,
                               "hash": "x", "best_bid": f"{bid:g}", "best_ask": f"{ask:g}"}]}


def write_recording(archive: Path) -> None:
    """12 s of feed: no arbitrage, then YES asks summing to 0.90 for 5 s (a window), then none;
    a heartbeat frame every 500 ms keeps the connection alive; one REST snapshot."""
    tokens = [t for pair in MARKETS.values() for t in pair]
    recs: list[tuple[int, str, int | None, object]] = [
        (T0, "meta", None, {"full": True, "why": "start", "apab_version": "test", "settings": {
            "observe": {"sample_interval_s": 0.5}, "strategy": {}, "polymarket": {}},
            "universe": {"nr-synth": {"members": [[f"m{i}", c] for i, c in enumerate(MARKETS)]}},
            "markets": {c: {"yes_token_id": y, "no_token_id": n} for c, (y, n) in MARKETS.items()},
            "events": {}, "market_info": {}}),
        (T0 + 10, "sub", 0, {"assets": tokens}),
        (T0 + 20, "open", 0, {"assets": tokens}),
    ]
    for step in range(24):
        t = T0 + 100 + 500 * step
        if step == 0:
            recs.append((t, "ws", 0, books(t, 0.36, 0.32)))
        elif step == 4:
            recs.append((t, "ws", 0, books(t, 0.30, 0.25)))  # 3 x 0.30 = 0.90: a basket paying 1
        elif step == 6:  # a better price on one YES (and its mirrored NO bid)
            recs.append((t, "ws", 0, [price_change(t, "101", "0xa1", "SELL", 0.29, 100, 0.25, 0.29),
                                      price_change(t, "101", "0xa1", "SELL", 0.30, 0, 0.25, 0.29)]))
            recs.append((t + 1, "ws", 0, price_change(t + 1, "102", "0xa1", "BUY", 0.71, 100, 0.71, 0.75)))
        elif step == 9:
            recs.append((t, "rest", None, {"asset_id": "103", "timestamp": t - 20, "hash": "r", "tick_size": 0.01,
                                           "min_order_size": 5.0, "bids": [[0.25, 100.0], [0.20, 40.0]],
                                           "asks": [[0.30, 100.0], [0.35, 40.0]]}))
        elif step == 14:
            recs.append((t, "ws", 0, books(t, 0.36, 0.32)))  # gone
        else:
            recs.append((t, "ws", 0, {"event_type": "last_trade_price", "asset_id": "105", "market": "0xa3",
                                      "price": "0.3", "size": "1", "side": "BUY", "timestamp": str(t - 30)}))
    hour = datetime.fromtimestamp(T0 / 1000, UTC)
    path = archive / hour.strftime("%Y/%m/%d") / f"{hour:%H}.jsonl.zst"
    path.parent.mkdir(parents=True, exist_ok=True)
    lines = "".join(json.dumps({"t": t, "k": k, "c": c, "d": d}, separators=(",", ":")) + "\n" for t, k, c, d in recs)
    path.write_bytes(zstandard.ZstdCompressor().compress(lines.encode()))


@pytest.fixture
def recording(tmp_path):
    archive, catalog = tmp_path / "archive", tmp_path / "catalog" / "apab.db"
    catalog.parent.mkdir()
    seed_catalog(catalog)
    write_recording(archive)
    return archive, catalog


def run(recording, work: Path, **overrides):
    archive, catalog = recording
    rp = Replay(archive, catalog, work, overrides=overrides or None)
    return rp, rp.run()


# ------------------------------------------------------------------------------------- the benchmark


def test_the_replay_records_through_the_real_pipeline_deterministically(recording, tmp_path):
    rp, res = run(recording, tmp_path / "w1")
    assert res.frames == 24 and res.virtual_s == pytest.approx(11.6, abs=0.1)
    assert res.universe["relationships"] == 1 and res.universe["tokens"] == 6
    assert res.counts["obs_windows"] == 1 and res.counts["obs_samples"] >= 2 and res.counts["obs_landscape"] == 1
    assert sum(len(v) for v in res.evals.values()) >= 4 and set(res.evals) == {"negrisk_partition"}
    out = res.summary()
    assert out["frames_per_s"] > 0 and out["cpu_s_per_1000_frames"] > 0 and out["timeline"]
    assert out["eval_by_kind"]["negrisk_partition"]["n"] == len(res.evals["negrisk_partition"])
    # the window: opened by the YES basket at 0.90, closed "gone" when the asks went back up
    db = rp.rt.db_path
    conn = sqlite3.connect(db)
    try:
        opened, closed, reason = conn.execute("SELECT opened_ms, closed_ms, close_reason FROM obs_windows").fetchone()
    finally:
        conn.close()
    assert (opened - T0, closed - T0, reason) == (2150, 7150, "gone")  # the frame + the 50 ms debounce
    # same input, same digest (another directory, another run); the digest is pinned
    _rp2, res2 = run(recording, tmp_path / "w2")
    assert res2.digest == res.digest and res2.counts == res.counts
    assert res.digest == SYNTHETIC_DIGEST, res.digest


def test_the_digest_ignores_where_and_when_but_not_what(recording, tmp_path):
    rp, res = run(recording, tmp_path / "w")
    conn = sqlite3.connect(rp.rt.db_path)
    try:
        conn.execute("UPDATE obs_windows SET open_profit = open_profit + 1e-9")
        conn.commit()
    finally:
        conn.close()
    changed, counts = digest(rp.rt.db_path, T0)
    assert changed != res.digest and counts == res.counts


def test_the_lp_setting_reaches_the_gap_function_and_highs_reproduces_it(recording, tmp_path):
    _rp, res = run(recording, tmp_path / "s", observe={"gap_lp": "highs"})
    assert res.digest == SYNTHETIC_DIGEST  # (a partition: no "lp" shape here, the setting changes nothing)


def test_skipping_evaluations_below_the_top_of_book_changes_only_the_evaluation_counts(recording, tmp_path):
    _rp, on = run(recording, tmp_path / "on")
    _rp, off = run(recording, tmp_path / "off", observe={"eval_on_top_change_only": False})
    assert off.digest == SYNTHETIC_DIGEST_EVERY_EVAL and off.skips == 0, off.digest
    assert on.digest == SYNTHETIC_DIGEST and on.skips >= 1
    assert on.digest_states == off.digest_states == SYNTHETIC_STATES, on.digest_states
    assert sum(len(v) for v in on.evals.values()) + on.skips == sum(len(v) for v in off.evals.values())


def test_the_sampler_counts_the_running_thread():
    sampler = StackSampler(interval_s=0.0005)
    sampler.start()
    try:
        x = 0
        for i in range(400_000):
            x += i * i
    finally:
        sampler.stop()
    assert sampler.samples > 0 and sampler.table() and sampler.table()[0]["self_pct"] > 0


# ------------------------------------------------------------------------------------- the warm simplex


def highs(a: np.ndarray, c: list[float]) -> float:
    res = linprog(np.array(c), A_ub=-a, b_ub=-np.ones(a.shape[0]), bounds=(0, None), method="highs")
    return float(res.fun) if res.status == 0 else np.inf


@pytest.mark.parametrize("seed", [1, 2, 3])
def test_warm_lp_equals_highs_over_a_sequence_of_cost_changes(seed):
    rng = np.random.default_rng(seed)
    for _ in range(20):
        m, n = int(rng.integers(2, 60)), int(rng.integers(2, 14))
        a = (rng.random((m, n)) < 0.35).astype(float)
        if rng.random() < 0.2:
            a[0] = 0.0  # a world no token pays in: infeasible
        lp = WarmLP(a)
        c = list(rng.uniform(0.05, 1.0, n))
        for _step in range(15):  # a few tokens move at a time, as books do between evaluations
            for t in rng.choice(n, size=int(rng.integers(1, 3)), replace=False):
                c[t] = float(np.round(rng.uniform(0.05, 1.0), 2))  # ticks: ties are common
            got = lp.solve(c)
            want = highs(a, c)
            assert got is not None
            if np.isinf(want):
                assert got == (np.inf, [])
                continue
            value, weights = got
            assert value == pytest.approx(want, abs=1e-9)
            x = np.zeros(n)
            for t, w in weights:
                x[t] = w
            assert (a @ x >= 1 - 1e-9).all() and value == pytest.approx(float(np.dot(c, x)), abs=1e-12)


def test_warm_lp_keeps_its_basis_and_snaps_rational_vertices():
    a = np.array([[1, 0, 1, 0], [1, 0, 0, 1], [0, 1, 1, 0], [0, 1, 0, 1]], dtype=float)  # two markets, 4 worlds
    lp = WarmLP(a)
    assert lp.solve([0.4, 0.7, 0.45, 0.5]) == (pytest.approx(0.95), [(2, 1.0), (3, 1.0)])
    basis = list(lp.basis)
    value, weights = lp.solve([0.4, 0.5, 0.45, 0.5])  # YES0 + YES1 = 0.9 is cheaper now
    assert value == pytest.approx(0.9) and weights == [(0, 1.0), (1, 1.0)] and lp.basis != basis
    assert all(w == 1.0 for _t, w in weights)  # exactly 1.0, not 0.9999999999999998


def test_gap_lp_shape_simplex_and_highs_agree(monkeypatch):
    monkeypatch.setattr(gap_mod, "VERTEX_COMBOS_MAX", 10)  # small relationships take the "lp" shape
    rng = random.Random(11)
    seen = 0
    for _ in range(80):
        store, ev = random_case(rng, k_max=4)
        fn = GapFunction(ev)
        if fn.shape != "lp":
            continue
        seen += 1
        settings = ev.settings.model_copy(update={"observe": ev.settings.observe.model_copy(update={"gap_lp": "highs"})})
        ref = GapFunction(RelationshipEvaluator(ev.rel, ev.markets, settings))
        assert ref._lp_method == "highs" and fn._lp_method == "simplex"
        got, want = fn.evaluate(store), ref.evaluate(store)
        assert (got.gap is None) == (want.gap is None) and got.inconsistent == want.inconsistent
        if np.isinf(want.bound):
            assert np.isinf(got.bound)
        else:
            assert got.bound == pytest.approx(want.bound, abs=1e-12)
    assert seen >= 5


# ------------------------------------------------------------------------------------- exact rewrites


def test_incrementally_sorted_levels_equal_a_fresh_sort():
    rng = random.Random(5)
    store = OrderBookStore(clock=lambda: 1.0)
    ref: dict[str, dict[float, float]] = {"bids": {}, "asks": {}}
    store.apply_snapshot("t", [(0.40, 10), (0.38, 5)], [(0.42, 7), (0.45, 1)])
    ref["bids"], ref["asks"] = {0.40: 10.0, 0.38: 5.0}, {0.42: 7.0, 0.45: 1.0}
    for step in range(3000):
        side = rng.choice([Side.BUY, Side.SELL])
        price = round(rng.choice([0.01 * rng.randint(1, 99), 0.001 * rng.randint(1, 999)]), 3)
        size = 0.0 if rng.random() < 0.35 else float(rng.choice([1, 2.5, 10, 100]))
        store.apply_level("t", side, price, size)
        book = ref["bids" if side is Side.BUY else "asks"]
        if size == 0:
            book.pop(price, None)
        else:
            book[price] = size
        if rng.random() < 0.3:  # read now and then: the lists exist from the first read on
            snap = store.get("t")
            assert [(lv.price, lv.size) for lv in snap.bids] == sorted(ref["bids"].items(), reverse=True)
            assert [(lv.price, lv.size) for lv in snap.asks] == sorted(ref["asks"].items())
            assert store.get("t") is snap
        top = store.top("t")
        assert top == (max(ref["bids"]) if ref["bids"] else None, min(ref["asks"]) if ref["asks"] else None)
        if step % 700 == 699:  # a new full snapshot replaces everything
            store.apply_snapshot("t", [(0.30, 3)], [(0.60, 4)])
            ref["bids"], ref["asks"] = {0.30: 3.0}, {0.60: 4.0}


def test_the_fresh_view_returns_what_the_store_returns():
    store = OrderBookStore(clock=lambda: 10.0)
    store.apply_snapshot("a", [(0.4, 1)], [(0.5, 1)])
    store.apply_snapshot("b", [(0.4, 1)], [(0.5, 1)])
    store.mark_dirty("b", "test")
    view = FreshBooks(store, 3000.0)
    assert view.fresh("a") is store.get_fresh("a", 3000.0) is not None
    assert view.fresh("b") is None and view.fresh("missing") is None
    assert view.get_fresh("a", 3000.0) is view.fresh("a")


@pytest.mark.parametrize(("uma", "v2", "expected"), [
    ("", "", False), ("requested", "", False), (" Requested ", "ACTIVE", False), ("proposed", "", True),
    ("", "resolved", True), ("", "inactive", True), ("disputed", "active", True)])
def test_in_resolution(uma, v2, expected):
    m = Market(condition_id="c", question="q", yes_token_id="y", no_token_id="n", resolution_status=uma,
               v2_resolution_status=v2)
    assert m.in_resolution is expected and m.tradeable is not expected


@pytest.mark.parametrize("core", ["python", "rust"])
def test_the_pinned_digests_are_the_same_with_the_compiled_core_on_and_off(recording, tmp_path, core):
    """observe.core changes nothing recorded (the store and the frame path in the compiled
    core, or in Python): the pinned digests, with the skip below the top of book on and off."""
    from apab.polymarket.books_core import core_available, store_kind  # noqa: PLC0415

    if core == "rust" and not core_available():
        pytest.skip("the compiled core apab_core is not built (docs/core_build.md)")
    rp, on = run(recording, tmp_path / "on", observe={"core": core})
    assert store_kind(rp.rt.store) == core
    _rp, off = run(recording, tmp_path / "off", observe={"core": core, "eval_on_top_change_only": False})
    assert on.digest == SYNTHETIC_DIGEST and off.digest == SYNTHETIC_DIGEST_EVERY_EVAL
    assert on.digest_states == off.digest_states == SYNTHETIC_STATES
    if core == "rust":
        assert rp.rt.store.frames_core > 0  # the frames went through the core
