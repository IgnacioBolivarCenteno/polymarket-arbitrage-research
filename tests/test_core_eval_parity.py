"""The evaluation's cost reading in the compiled core gives exactly what the Python
code gives. The differential test: random relationships of every shape over random sequences of
book changes, applied identically to TWO compiled stores, one evaluated by the Python path of
``GapFunction`` (the reference) and one by the core's (``apab_core.GapEval``); after every
evaluation and every skip test the results are compared bit for bit (``float.hex``), the baskets
in order, the members read, the view's cache (its keys in order, each entry's content, the lazy
ones resolved), the number of clock reads, and the two stores' version numbers (what the
evaluation leaves behind in the store). Seeded: a failure names the seed and the step.

``APAB_EVAL_PARITY_N`` sets the steps per seed (default 400)."""

from __future__ import annotations

import copy
import math
import os
import random
from typing import Any

import pytest
from test_observe_core_eval import settings
from test_observe_gap import random_constraints, relationship

import apab.observe.gap as gap_mod
from apab.arb.detector import RelationshipEvaluator
from apab.models import Market, Side
from apab.observe.gap import LAZY_BOOK, GapFunction
from apab.observe.recorder import FreshBooks, relaxed_settings
from apab.polymarket.books_core import CoreBookStore, core_available

if not core_available() or not hasattr(__import__("apab_core"), "GapEval"):
    pytest.skip("the compiled core apab_core 0.3.0 is not built (docs/core_build.md)", allow_module_level=True)

STEPS = int(os.environ.get("APAB_EVAL_PARITY_N", "400"))
FEES = [(0.0, 1.0), (0.02, 1.0), (0.05, 1.0), (0.25, 1.0), (0.1, 2.0), (0.3, 0.5), (1.0, 0.5), (0.07, 1.37)]
PRICES = [round(0.01 * i, 2) for i in range(1, 100)] + [0.001, 0.999, 0.4567, 0.123456]


class Tick:
    """A clock that moves on EVERY read (by ``dt``): both paths must read it equally often, in
    the same order, to see the same times. ``set`` puts it at a time and resets the count."""

    def __init__(self) -> None:
        self.base = 1000.0
        self.dt = 0.0
        self.n = 0

    def set(self, base: float, dt: float) -> None:
        self.base, self.dt, self.n = base, dt, 0

    def __call__(self) -> float:
        t = self.base + self.n * self.dt
        self.n += 1
        return t


def fx(x: Any) -> Any:
    return x.hex() if isinstance(x, float) else x


def snap_key(s: Any) -> Any:
    if s is None:
        return None
    return (s.token_id, tuple((fx(lv.price), fx(lv.size)) for lv in s.bids),
            tuple((fx(lv.price), fx(lv.size)) for lv in s.asks), s.exchange_ts_ms, fx(s.received_mono),
            fx(s.tick_size), fx(s.min_order_size), s.book_hash)


def res_key(r: Any) -> Any:
    g = r.gap
    gk = None if g is None else (fx(g.value), g.basket, fx(g.size))
    return gk, fx(r.bound), r.inconsistent, fx(r.margin)


class World:
    """One compiled store with its clock (the two worlds get the same calls)."""

    def __init__(self) -> None:
        self.clock = Tick()
        self.store = CoreBookStore(clock=self.clock)


def make_pool(rng: random.Random) -> dict[str, Market]:
    """Markets; two of them share a token (one's NO is the other's YES), so a relationship over
    both reads one token for two members."""
    pool: dict[str, Market] = {}
    for i in range(8):
        cid = f"M{i}"
        rate, exponent = rng.choice(FEES)
        pool[cid] = Market(condition_id=cid, question=f"Will {cid}?", yes_token_id=f"{cid}-Y", no_token_id=f"{cid}-N",
                           end_date="2026-12-20T00:00:00Z", min_order_size=5.0, fees_enabled=rate > 0,
                           fee_rate=rate, fee_exponent=exponent)
    pool["M7"].yes_token_id = "M6-N"
    return pool


def make_rels(rng: random.Random, pool: dict[str, Market], n: int) -> list[tuple[GapFunction, GapFunction]]:
    """``n`` relationships over the pool (tokens shared between them), each as two gap
    functions of one evaluator: the Python path's and the core's."""
    out = []
    cids = sorted(pool)
    tries = 0
    while len(out) < n and tries < 50 * n:
        tries += 1
        k = rng.randint(1, 5)
        chosen = rng.sample(cids, k)
        cons = random_constraints(rng, chosen)
        max_price = rng.choice([1.0, 0.99, 0.6, 0.35])
        try:
            ev = RelationshipEvaluator(relationship(chosen, cons), {c: pool[c] for c in chosen},
                                       relaxed_settings(settings(max_price=max_price)))
        except Exception:
            continue
        lp = rng.random() < 0.2
        old = gap_mod.VERTEX_COMBOS_MAX
        if lp:
            gap_mod.VERTEX_COMBOS_MAX = 0
            gap_mod._VERTEX_CACHE.clear()
        try:
            py_fn, rs_fn = GapFunction(ev), GapFunction(ev)
        except Exception:
            continue
        finally:
            gap_mod.VERTEX_COMBOS_MAX = old
            if lp:
                gap_mod._VERTEX_CACHE.clear()
        py_fn._core_eval, rs_fn._core_eval = False, True
        out.append((py_fn, rs_fn))
    return out


def levels(rng: random.Random, ask: bool) -> list[tuple[float, float]]:
    """A side around a random top (mostly sensible, sometimes crossed, empty, odd sizes)."""
    if rng.random() < 0.15:
        return [(rng.choice(PRICES), rng.choice([0.0, 1.0, 5.0, 40.0, 1e-9])) for _ in range(rng.choice([0, 1, 3]))]
    top = rng.uniform(0.2, 0.75) if ask else rng.uniform(0.05, 0.5)
    out = []
    for i in range(rng.choice([1, 1, 2, 3, 5])):
        p = round(top + (i * 0.01 if ask else -i * 0.01), 3)
        if 0.0 < p < 1.0:
            out.append((p, rng.choice([5.0, 12.5, 40.0, 300.0])))
    return out


def random_op(rng: random.Random, tokens: list[str], pool: dict[str, Market], groups: list[str]) -> tuple:
    t = rng.choice(tokens)
    r = rng.random()
    if r < 0.20:
        return ("snapshot", t, levels(rng, False), levels(rng, True), rng.choice([None, 1, 5, 9]), rng.random() < 0.9,
                rng.choice([None, 0.01, 0.001]))
    if r < 0.50:
        side = rng.choice([Side.BUY, Side.SELL])
        if rng.random() < 0.95:
            price = round(rng.uniform(0.05, 0.5) if side is Side.BUY else rng.uniform(0.2, 0.8), rng.choice([2, 3]))
        else:
            price = rng.choice([1.2, -0.1, 1.0, 0.0, 1.5, -0.3])
        return ("level", t, side, price, rng.choice([0.0, 0.0, 3.0, 10.0, 77.0]), rng.choice([None, 7]))
    if r < 0.62:
        return ("group_alive", rng.choice(groups))
    if r < 0.66:
        return ("alive", [x for x in tokens if rng.random() < 0.5])
    if r < 0.68:
        return ("dirty", t)
    if r < 0.70:
        return ("pending", t)
    if r < 0.72:
        return ("clear_pending", t)
    if r < 0.74:
        return ("validated", t)
    if r < 0.745:
        return ("feed_down", [x for x in tokens if rng.random() < 0.2])
    if r < 0.76:
        return ("join", [x for x in tokens if rng.random() < 0.3], rng.choice(groups))
    if r < 0.77:
        return ("lag", rng.choice(groups), rng.choice([None, 10.0, 9000.0]), rng.choice([None, True, False, False]))
    if r < 0.773:
        return ("forget_group", rng.choice(groups))
    if r < 0.78:
        return ("forget", [t])
    if r < 0.79:
        ms = [m for m in pool.values() if rng.random() < 0.3]
        return ("mirrors", {m.no_token_id: m.yes_token_id for m in ms if m.no_token_id != m.yes_token_id})
    if r < 0.80:
        return ("tick", t, rng.choice([0.01, 0.001]))
    if r < 0.83:
        return ("heal",)
    if r < 0.86:
        cid = rng.choice(sorted(pool))
        what = rng.choice(["closed", "accepting", "delay", "resolution", "fees", "fees", "badfee", "back", "back",
                           "fees_off", "fees_off"])
        return ("market", cid, what, rng.choice(FEES))
    if r < 0.93:  # exact steps: a sign of life exactly max_age ago (the freshness limit, inclusive)
        return ("time", rng.choice([0.05, 0.5, 3.0, "whole"]))
    return ("time", rng.choice([0.0, 0.0, 0.0005, 0.001, 0.02, 0.06, 0.4, 3.5]))


def setup_books(rng: random.Random, worlds: list[World], tokens: list[str], groups: list[str], now: float) -> None:
    for t in tokens:
        op = ("snapshot", t, levels(rng, False), levels(rng, True), 1, True, 0.01)
        for w in worlds:
            apply(w, op, now)
    for g in groups:
        members = [t for i, t in enumerate(tokens) if i % len(groups) == groups.index(g)]
        for w in worlds:
            apply(w, ("join", members, g), now)
            apply(w, ("group_alive", g), now)


def apply(world: World, op: tuple, now: float) -> None:
    s = world.store
    world.clock.set(now, 0.0)
    kind = op[0]
    if kind == "snapshot":
        _k, t, bids, asks, ts, alive, tick = op
        s.apply_snapshot(t, bids, asks, exchange_ts_ms=ts, tick_size=tick, min_order_size=5.0, mark_alive=alive)
    elif kind == "level":
        _k, t, side, price, size, ts = op
        s.apply_level(t, side, price, size, ts)
    elif kind == "dirty":
        s.mark_dirty(op[1], "test")
    elif kind == "pending":
        s.mark_pending(op[1], "test")
    elif kind == "clear_pending":
        s.clear_pending(op[1])
    elif kind == "validated":
        s.mark_validated([op[1]])
    elif kind == "feed_down":
        s.mark_feed_down(op[1])
    elif kind == "alive":
        s.mark_feed_alive(op[1])
    elif kind == "join":
        s.join_feed_group(op[1], op[2])
    elif kind == "group_alive":
        s.mark_group_alive(op[1])
    elif kind == "lag":
        s.set_group_lag(op[1], op[2], op[3])
    elif kind == "forget_group":
        s.forget_feed_group(op[1])
    elif kind == "forget":
        s.forget(op[1])
    elif kind == "mirrors":
        s.set_mirrors(op[1])
    elif kind == "tick":
        s.set_tick_size(op[1], op[2])


def change_market(pool: dict[str, Market], op: tuple) -> None:
    _k, cid, what, (rate, exponent) = op
    m = pool[cid]
    if what == "closed":
        m.closed = not m.closed
    elif what == "accepting":
        m.accepting_orders = not m.accepting_orders
    elif what == "delay":
        m.taker_delay_ms = 0 if m.taker_delay_ms else 3000
    elif what == "resolution":
        m.resolution_status = "" if m.resolution_status else "proposed"
    elif what == "fees":
        m.fees_enabled, m.fee_rate, m.fee_exponent = rate > 0, rate, exponent
    elif what == "fees_off":  # new fee fields, an equal (zero) schedule: a new schedule object all the same
        m.fees_enabled, m.fee_rate = False, rate if m.fees_enabled else 0.0
    elif what == "badfee":
        m.fees_enabled, m.fee_rate = True, float("nan")
    else:
        m.closed, m.accepting_orders, m.taker_delay_ms, m.resolution_status = False, True, 0, ""
        if not math.isfinite(m.fee_rate):
            m.fee_rate = 0.0


def compare_stores(a: CoreBookStore, b: CoreBookStore, tokens: list[str], where: str) -> None:
    assert a.epoch == b.epoch, where
    for t in tokens:
        assert a.versions.get(t) == b.versions.get(t), (where, t)
        assert a.top_versions.get(t) == b.top_versions.get(t), (where, t)


def run_seed(seed: int, steps: int) -> dict[str, int]:
    rng = random.Random(seed)
    pool = make_pool(rng)
    rels = make_rels(rng, pool, rng.randint(3, 7))
    tokens = sorted({t for m in pool.values() for t in (m.yes_token_id, m.no_token_id)})
    groups = ["g1", "g2", "g3"]
    wa, wb = World(), World()
    now = 1000.0
    setup_books(rng, [wa, wb], tokens, groups, now)
    seen: dict[str, int] = {}
    for i in range(steps):
        where = f"seed={seed} step={i}"
        op = random_op(rng, tokens, pool, groups)
        if op[0] == "time":
            now = float(math.ceil(now)) if op[1] == "whole" else now + op[1]
        elif op[0] == "market":
            change_market(pool, op)
        elif op[0] == "heal":  # the feed's snapshots of the unusable books, connections back
            for t in [t for t in tokens if wa.store.is_dirty(t)]:
                snap = ("snapshot", t, levels(rng, False), levels(rng, True), 2, True, None)
                apply(wa, snap, now)
                apply(wb, snap, now)
            for g in groups:
                for w in (wa, wb):
                    apply(w, ("lag", g, 10.0, False), now)
                    apply(w, ("group_alive", g), now)
        elif op[0] == "group_alive" and rng.random() < 0.5:  # every connection alive now
            for g in groups:
                apply(wa, ("group_alive", g), now)
                apply(wb, ("group_alive", g), now)
        else:
            apply(wa, op, now)
            apply(wb, op, now)
        compare_stores(wa.store, wb.store, tokens, where)
        for _ in range(rng.choice([1, 1, 2, 3])):
            ri = rng.randrange(len(rels))
            py_fn, rs_fn = rels[ri]
            if rng.random() < 0.03:  # a universe reload: the twin keeps its shape and memo
                twin = copy.copy(py_fn.ev)
                twin.markets = dict(py_fn.ev.markets)
                a2, b2 = py_fn.rebound(twin), rs_fn.rebound(twin)
                assert (a2 is None) == (b2 is None), where
                if a2 is not None:
                    rels[ri] = py_fn, rs_fn = a2, b2
            seen[rs_fn.shape] = seen.get(rs_fn.shape, 0) + 1
            evaluate_both(rng, py_fn, rs_fn, wa, wb, now, f"{where} rel={ri} shape={rs_fn.shape}")
            compare_stores(wa.store, wb.store, tokens, where)
    return seen


def evaluate_both(rng: random.Random, py_fn: GapFunction, rs_fn: GapFunction, wa: World, wb: World, now: float,
                  where: str) -> None:
    dt = rng.choice([0.0, 0.0, 0.0001, 0.002])
    age = rng.choice([50.0, 500.0, 3000.0, 3000.0, 3000.0])
    # the skip test first (the observer asks it before evaluating)
    wa.clock.set(now, dt)
    wb.clock.set(now, dt)
    ua, ub = py_fn.unchanged(wa.store), rs_fn.unchanged(wb.store)
    assert ua == ub, (where, "unchanged before", ua, ub)
    assert wa.clock.n == wb.clock.n, (where, "clock reads in unchanged")
    va, vb = FreshBooks(wa.store, age), FreshBooks(wb.store, age)
    tokens = [t for t in py_fn._tokens if t]
    if tokens and rng.random() < 0.1:  # a view some reader filled first
        for t in rng.sample(tokens, rng.randint(1, len(tokens))):
            wa.clock.set(now, 0.0)
            wb.clock.set(now, 0.0)
            assert snap_key(va.fresh(t)) == snap_key(vb.fresh(t)), where
    wa.clock.set(now, dt)
    wb.clock.set(now, dt)
    ra, rb = py_fn.evaluate(va), rs_fn.evaluate(vb)
    assert wa.clock.n == wb.clock.n, (where, "clock reads in evaluate", wa.clock.n, wb.clock.n)
    assert res_key(ra) == res_key(rb), (where, ra, rb)
    assert py_fn._active == rs_fn._active, (where, py_fn._active, rs_fn._active)
    assert py_fn._inc_core is False and rs_fn._inc_core is True, where
    assert list(va._cache) == list(vb._cache), (where, list(va._cache), list(vb._cache))
    if rng.random() < 0.2 and va._cache:  # the solver path marks a book dirty through the view
        t = rng.choice(list(va._cache))
        wa.clock.set(now, 0.0)
        wb.clock.set(now, 0.0)
        va.mark_dirty(t, "x")
        vb.mark_dirty(t, "x")
    if rng.random() < 0.7:  # the readers after the gap (quick filter, solver, recorder): the same books
        wa.clock.set(now, 0.0)
        wb.clock.set(now, 0.0)
        for t in list(va._cache):
            x, y = va.fresh(t), vb.fresh(t)
            assert y is not LAZY_BOOK, where
            assert snap_key(x) == snap_key(y), (where, t, x, y)
        assert wa.clock.n == wb.clock.n, (where, "clock reads of the readers")
    wa.clock.set(now, dt)
    wb.clock.set(now, dt)
    ua, ub = py_fn.unchanged(wa.store), rs_fn.unchanged(wb.store)
    assert ua == ub, (where, "unchanged after", ua, ub)
    assert wa.clock.n == wb.clock.n, (where, "clock reads in unchanged after")


@pytest.mark.parametrize("seed", range(8))
def test_the_core_evaluation_equals_the_python_evaluation(seed):
    seen = run_seed(seed, STEPS)
    assert sum(seen.values()) >= STEPS, seen


def test_every_shape_is_covered():
    seen: dict[str, int] = {}
    for seed in range(100, 106):
        for k, v in run_seed(seed, 150).items():
            seen[k] = seen.get(k, 0) + v
    assert {"partition", "chain", "vertices", "lp"} <= set(seen), seen


def test_the_view_gets_lazy_entries_only_for_unbuilt_snapshots():
    """A book whose snapshot the store has built goes into the view as that object; an unbuilt
    one as the marker, which the view resolves to what the store returns."""
    import apab_core  # noqa: PLC0415

    rng = random.Random(5)
    pool = make_pool(rng)
    for m in pool.values():
        m.fees_enabled, m.fee_rate = False, 0.0
    ev = RelationshipEvaluator(relationship(["M0", "M1"], ["M0 -> M1"]), {c: pool[c] for c in ("M0", "M1")},
                               relaxed_settings(settings()))
    fn = GapFunction(ev)
    fn._core_eval = True
    part = GapFunction(RelationshipEvaluator(relationship(["M0", "M1"], ["exactly_one(M0, M1)"]),
                                             {c: pool[c] for c in ("M0", "M1")}, relaxed_settings(settings())))
    part._core_eval = True
    w = World()
    for t in ("M0-Y", "M0-N", "M1-Y", "M1-N"):
        w.store.apply_snapshot(t, [(0.3, 10.0)], [(0.45, 10.0)])
    built = w.store.get("M0-Y")  # built now: handed out as the object
    before = apab_core.gap_eval_stats()
    view = FreshBooks(w.store, 3000.0)
    res = fn.evaluate(view)
    assert res.gap is not None and fn.shape == "chain"
    assert view._cache["M0-Y"] is built
    assert view._cache["M1-N"] is LAZY_BOOK
    after = apab_core.gap_eval_stats()
    assert after[3] - before[3] == 3 and after[0] - before[0] == 1
    got = view.fresh("M1-N")
    assert view._cache["M1-N"] is got and snap_key(got) == snap_key(w.store.get("M1-N"))
    assert fn.unchanged(w.store)
    w.store.apply_level("M1-Y", Side.SELL, 0.44, 1.0)  # (a new snapshot, unbuilt)
    view = FreshBooks(w.store, 3000.0)
    part.evaluate(view)  # a partition: its quick filter reads every book, so they are built at once
    assert all(v is not LAZY_BOOK and v is w.store.get(t) for t, v in view._cache.items())


def test_the_setting(monkeypatch):
    from apab.polymarket.books import OrderBookStore  # noqa: PLC0415

    monkeypatch.setattr(gap_mod, "FORCE_CORE_EVAL", None)
    monkeypatch.setattr(gap_mod, "LAST_CORE_EVAL", None)
    assert gap_mod.check_core_eval("python", World().store) == "python"
    assert gap_mod.check_core_eval("auto", World().store) == "rust"
    assert gap_mod.check_core_eval("auto", OrderBookStore()) == "python"
    with pytest.raises(RuntimeError, match="core_eval"):
        gap_mod.check_core_eval("rust", OrderBookStore())
    assert gap_mod.check_core_eval("rust", World().store) == "rust"
    info = gap_mod.core_eval_info(World().store)
    assert info["kind"] == "rust" and info["setting"] == "rust" and "calls" in info
    with pytest.raises(ValueError):
        gap_mod.core_eval_choice("fast")
    monkeypatch.setattr(gap_mod, "FORCE_CORE_EVAL", "rust")
    assert gap_mod.core_eval_choice("python") == "auto"


def test_a_lazy_read_leaves_the_store_as_a_built_snapshot_does():
    """Reading a book lists its sides in the store (``bid_list`` / ``ask_list``), which decides how a
    later change at an invalid price moves ``top_versions``: the core's evaluation does that too
    when it leaves the snapshot unbuilt (the Python path builds it)."""
    rng = random.Random(9)
    pool = make_pool(rng)
    for m in pool.values():
        m.fees_enabled, m.fee_rate = False, 0.0
    ev = RelationshipEvaluator(relationship(["M0", "M1"], ["M0 -> M1"]), {c: pool[c] for c in ("M0", "M1")},
                               relaxed_settings(settings()))
    worlds = []
    for core in (False, True):
        fn = GapFunction(ev)
        assert fn.shape == "chain"  # (a partition's snapshots are built: its quick filter reads them)
        fn._core_eval = core
        w = World()
        w.store.apply_snapshot("M0-Y", [(0.3, 10.0)], [])  # no valid ask at all
        for t in ("M0-N", "M1-Y", "M1-N"):
            w.store.apply_snapshot(t, [(0.3, 10.0)], [(0.6, 10.0)])
        view = FreshBooks(w.store, 3000.0)
        fn.evaluate(view)  # (nobody reads the view afterwards)
        assert not core or view._cache["M0-Y"] is LAZY_BOOK
        w.store.apply_level("M0-Y", Side.SELL, 1.2, 5.0)
        w.store.apply_level("M0-Y", Side.SELL, 1.5, 5.0)  # listed: a top change; unlisted: none
        worlds.append(w)
    assert worlds[0].store.top_versions.get("M0-Y") == worlds[1].store.top_versions.get("M0-Y")
    w = World()  # (the case is real: unread, the store answers otherwise)
    w.store.apply_snapshot("M0-Y", [(0.3, 10.0)], [])
    w.store.apply_level("M0-Y", Side.SELL, 1.2, 5.0)
    w.store.apply_level("M0-Y", Side.SELL, 1.5, 5.0)
    assert w.store.top_versions.get("M0-Y") != worlds[0].store.top_versions.get("M0-Y")


def test_the_arithmetic_is_python_s_on_ties_and_edges(monkeypatch):
    """The pieces alone, against their Python originals, on inputs full of exact ties (a coarse
    price grid, the consistency tolerance hit exactly, equal costs everywhere) and edges (empty
    sides, invalid levels, the max_price cut-off, every fee shape)."""
    import apab_core  # noqa: PLC0415

    import apab.observe.quickfilter as qf  # noqa: PLC0415
    from apab.arb.fees import FeeSchedule  # noqa: PLC0415
    from apab.models import Level  # noqa: PLC0415
    from apab.observe.gap import _ask_cost  # noqa: PLC0415

    inf = math.inf
    rng = random.Random(11)
    grid = [0.0, 0.25, 0.5, 0.75, 1.0, 0.1, 0.2, 0.3, 0.7, 1e-300, -0.25, 1.25, 0.999999, 0.4567,
            0.5 + 0.5e-12, 0.5 + 1.5e-12, 0.75 + 1e-12]  # (the max_price cut-off has a 1e-12 margin)
    for _ in range(20_000):
        lv = [(rng.choice(grid), rng.choice([0.0, 1.0, 5.0, inf, 1e-9, -1.0])) for _ in range(rng.randint(0, 6))]
        if rng.random() < 0.5:
            lv.sort()
        rate, exponent = rng.choice(FEES + [(0.5, 0.0), (2.0, 3.0)])
        max_price = rng.choice([1.0, 0.5, 0.25 - 1e-12, 0.75, 0.0])
        want = _ask_cost([Level(p, s) for p, s in lv], FeeSchedule(rate, exponent), max_price)
        got = apab_core.eval_ask_cost(lv, rate, exponent, max_price)
        assert tuple(map(fx, got)) == tuple(map(fx, want)), (lv, rate, exponent, max_price)
        assert apab_core.eval_best_bid(lv) == qf._best_bid([Level(p, s) for p, s in lv])
        p = rng.choice([x for x in grid if 0.0 < x < 1.0] + [rng.random()])
        assert fx(apab_core.eval_fee(rate, exponent, p)) == fx(FeeSchedule(rate, exponent).taker_fee_per_share(p))
    for tol in (qf.MIRROR_TOL, 0.25, 0.0):
        monkeypatch.setattr(qf, "MIRROR_TOL", tol)
        vals = [inf, 0.0, 0.25, 0.5, 0.75, 1.0, 0.75 - tol, 0.5 + tol, 1.0 - tol]
        for _ in range(5_000):
            ya, na = rng.choice(vals), rng.choice(vals)
            yb, nb = rng.choice(vals[1:] + [None]), rng.choice(vals[1:] + [None])
            both = rng.random() < 0.7
            assert apab_core.eval_inconsistent(ya, yb, na, nb, both, tol) == qf._inconsistent(ya, yb, na, nb, both)

    class Shape:  # what the two solvers read of their GapFunction
        pass

    costs_grid = [inf, inf, 0.25, 0.5, 0.75, 1.0, 0.3, 0.1, 0.2, 0.35]
    for _ in range(20_000):
        k = rng.randint(1, 6)
        costs = [rng.choice(costs_grid) for _ in range(2 * k)]
        sh = Shape()
        sh._members, sh._exact = [None] * k, rng.random() < 0.5
        want = GapFunction._solve_partition(sh, costs)
        got = apab_core.eval_partition(costs, k, sh._exact, __import__("sys").version_info >= (3, 12))
        assert (fx(got[0]), [(i, fx(w)) for i, w in got[1]]) == (fx(want[0]), [(i, fx(w)) for i, w in want[1]]), costs
        n_w = rng.randint(1, 6)
        intervals = []
        for i in range(2 * k):
            if rng.random() < 0.8:
                lo, hi = (0, rng.randrange(n_w)) if rng.random() < 0.5 else (rng.randrange(n_w), n_w - 1)
                intervals.append((i, lo, hi))
        sh._n_w, sh._chain = n_w, intervals
        want = GapFunction._solve_chain(sh, costs)
        got = apab_core.eval_chain(costs, n_w, intervals)
        assert (fx(got[0]), list(got[1])) == (fx(want[0]), list(want[1])), (costs, n_w, intervals)
