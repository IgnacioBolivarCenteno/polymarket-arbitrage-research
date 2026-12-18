"""The gap function (apab.observe.gap): equal to the LP optimum on random relationships and books
(partitions, chains/ladders, pairs, odd world sets), sound as a solver pre-check, and fast."""

from __future__ import annotations

import itertools
import random
import statistics
import time

import numpy as np
import pytest
from scipy.optimize import linprog
from test_observe_core_eval import Clock, settings

from apab.arb.detector import RelationshipEvaluator
from apab.arb.fees import FeeSchedule
from apab.arb.ladders import ask_ladder
from apab.models import Market, Outcome, Relationship, RelationshipKind, RelationshipMarket, Side
from apab.observe.gap import Gap, GapFunction, GapResult, _ask_cost
from apab.observe.recorder import relaxed_settings
from apab.polymarket.books import OrderBookStore

FEES = [(0.02, 1.0), (0.05, 1.0), (0.25, 1.0), (0.1, 2.0), (0.3, 0.5), (1.0, 0.5)]


def mk_market(cid: str, **kw) -> Market:
    return Market(condition_id=cid, question=f"Will {cid}?", yes_token_id=f"{cid}-Y", no_token_id=f"{cid}-N",
                  end_date="2026-11-20T00:00:00Z", min_order_size=5.0, **kw)


def relationship(cids, constraints, kind=RelationshipKind.INTRA_EVENT) -> Relationship:
    return Relationship(id="rel", kind=kind, title="t",
                        markets=[RelationshipMarket(alias=c, condition_id=c) for c in cids], constraints=constraints)


def dnf(cids, worlds) -> str:
    """A constraint whose feasible worlds are exactly ``worlds``."""
    terms = []
    for w in worlds:
        terms.append("(" + " and ".join(c if v else f"not {c}" for c, v in zip(cids, w, strict=True)) + ")")
    return " or ".join(terms)


def random_constraints(rng: random.Random, cids: list[str]) -> list[str]:
    k = len(cids)
    kind = rng.choice(["chain", "chain", "partition", "pair", "odd", "odd", "mixed"])
    if kind == "chain":  # a threshold ladder, some markets in the other direction
        order = rng.sample(cids, k)
        lits = [c if rng.random() < 0.7 else f"not {c}" for c in order]
        return [f"{a} -> {b}" for a, b in itertools.pairwise(lits)] or ["true"]
    if kind == "partition":
        return [f"{rng.choice(['exactly_one', 'at_most_one'])}({', '.join(cids)})"]
    if kind == "pair" and k >= 2:
        a, b = rng.sample(cids, 2)
        return [rng.choice([f"{a} -> {b}", f"not ({a} and {b})", f"{a} or {b}", f"{a} <-> not {b}"])]
    if kind == "mixed" and k >= 3:
        a, b, c = rng.sample(cids, 3)
        return [f"{a} -> {b}", f"at_most_one({b}, {c})"]
    all_worlds = list(itertools.product([False, True], repeat=k))
    n = rng.randint(1, min(len(all_worlds), 7))
    return [dnf(cids, rng.sample(all_worlds, n))]


def random_ladder(rng, top, *, up):
    levels, price = [], top
    for i in range(rng.randint(1, 4)):
        p = round(price, 3)
        if 0.001 <= p <= 0.999:
            levels.append((p, rng.choice([1.0, 6.0, 12.0, 40.0, 150.0]) if i else rng.choice([8.0, 40.0, 300.0])))
        price += (1 if up else -1) * rng.choice([0.001, 0.005, 0.01, 0.03])
    return levels


def random_case(rng: random.Random, k_max: int = 5):
    """A random relationship over 1..k_max markets with books priced around a random
    distribution over its worlds (so that the top of book straddles an arbitrage)."""
    k = rng.randint(1, k_max)
    cids = [f"M{i}" for i in range(k)]
    cons = random_constraints(rng, cids)
    markets = {}
    for cid in cids:
        rate, exponent = rng.choice(FEES) if rng.random() < 0.4 else (0.0, 1.0)
        markets[cid] = mk_market(cid, fees_enabled=rate > 0, fee_rate=rate, fee_exponent=exponent)
    ev = RelationshipEvaluator(relationship(cids, cons), markets, relaxed_settings(settings()))
    probs = np.array([rng.random() ** 2 + 0.01 for _ in ev.space.states])
    probs /= probs.sum()
    fair = {a: float(probs @ ev.space.matrix[:, i]) for i, a in enumerate(ev.space.aliases)}
    store = OrderBookStore(clock=Clock())
    for cid in cids:
        m = markets[cid]
        q = min(0.97, max(0.03, fair[cid]))
        yes_ask = round(min(0.999, max(0.002, q + rng.uniform(-0.04, 0.03))), 3)
        no_ask = round(min(0.999, max(0.002, 1 - q + rng.uniform(-0.04, 0.03))), 3)
        if yes_ask + no_ask < 1.0:  # keep the mirrored books consistent (asks sum >= 1)
            no_ask = round(1.0 - yes_ask + 0.001, 3)
        yes_asks = random_ladder(rng, yes_ask, up=True) if rng.random() > 0.05 else []
        no_asks = random_ladder(rng, no_ask, up=True) if rng.random() > 0.05 else []
        yes_bid = round(1 - no_ask, 3)
        no_bid = round(1 - yes_ask, 3)
        store.apply_snapshot(m.yes_token_id, [(yes_bid, 50)] if 0 < yes_bid < yes_ask else [], yes_asks,
                             min_order_size=5)
        store.apply_snapshot(m.no_token_id, [(no_bid, 50)] if 0 < no_bid < no_ask else [], no_asks,
                             min_order_size=5)
    mode = rng.choice(["none"] * 5 + ["closed", "delay", "stale", "nofee"])
    victim = markets[rng.choice(cids)]
    if mode == "closed":
        victim.closed = True
    elif mode == "delay":
        victim.taker_delay_ms = 3000
    elif mode == "stale":
        store.mark_dirty(rng.choice([victim.yes_token_id, victim.no_token_id]), "t")
    elif mode == "nofee":
        victim.fees_enabled, victim.fee_rate = True, float("nan")
    return store, ev


def reference_lp(ev: RelationshipEvaluator, store: OrderBookStore) -> float:
    """The LP of the module docstring, built independently: costs from ladders.ask_ladder."""
    cols, costs = [], []
    for rm in ev.rel.markets:
        m = ev.markets[rm.condition_id]
        if m.yes_token_id not in ev.token_ids or not m.tradeable or m.taker_delay_ms != 0:
            continue
        try:
            fees = FeeSchedule.for_market(m)
        except ValueError:
            continue
        for outcome in (Outcome.YES, Outcome.NO):
            book = store.get_fresh(m.token_id(outcome), ev.settings.strategy.max_book_age_ms)
            if book is None:
                continue
            ladder = ask_ladder(book, fees, max_price=ev.settings.strategy.max_price, max_levels=1000)
            if not ladder:
                continue
            cols.append(ev.space.payoff_vector(rm.alias, outcome))
            costs.append(min(lv.unit_value for lv in ladder))
    if not cols:
        return np.inf
    a = np.column_stack(cols)
    res = linprog(np.array(costs), A_ub=-a, b_ub=-np.ones(a.shape[0]), bounds=(0, None), method="highs")
    return float(res.fun) if res.status == 0 else np.inf


@pytest.mark.parametrize("seed", [1, 2, 3, 4])
def test_gap_equals_the_lp_optimum(seed):
    rng = random.Random(seed)
    shapes: dict[str, int] = {}
    for _ in range(150):
        store, ev = random_case(rng)
        fn = GapFunction(ev)
        shapes[fn.shape] = shapes.get(fn.shape, 0) + 1
        res = fn.evaluate(store)
        want = reference_lp(ev, store) - 1.0
        if np.isinf(want):
            assert res.bound == np.inf, (fn.shape, res)
        else:
            assert res.bound == pytest.approx(want, abs=1e-7), (fn.shape, ev.rel.constraints, res, want)
        if res.gap is not None:
            assert res.gap.value == res.bound
            if np.isfinite(res.bound):  # the basket really pays 1 in every world at that cost
                assert res.gap.basket and res.gap.size > 0
    assert shapes.get("chain", 0) > 20 and shapes.get("partition", 0) > 10 and shapes.get("vertices", 0) > 20, shapes


def test_basket_and_size_of_known_shapes():
    ms = {c: mk_market(c) for c in "ABC"}
    store = OrderBookStore(clock=Clock())
    for c, (ya, na) in zip("ABC", [(0.30, 0.75), (0.33, 0.72), (0.40, 0.66)], strict=True):
        store.apply_snapshot(f"{c}-Y", [], [(ya, 100.0 if c != "B" else 20.0)])
        store.apply_snapshot(f"{c}-N", [], [(na, 50.0)])
    part = GapFunction(RelationshipEvaluator(relationship(list("ABC"), ["exactly_one(A, B, C)"]), ms,
                                             relaxed_settings(settings())))
    assert part.shape == "partition"
    assert part(store) == Gap(pytest.approx(0.03), ("A-Y", "B-Y", "C-Y"), 20.0)  # min size over legs
    # NO basket of a partition: 1/(m-1) share each, so the size is level size * (m - 1)
    for c in "ABC":
        store.apply_snapshot(f"{c}-Y", [], [(0.50, 100.0)])
    g = part(store)
    assert g.value == pytest.approx((0.75 + 0.72 + 0.66) / 2 - 1) and g.size == pytest.approx(100.0)
    assert set(g.basket) == {"A-N", "B-N", "C-N"}
    chain = GapFunction(RelationshipEvaluator(relationship(list("AB"), ["A -> B"]), ms, relaxed_settings(settings())))
    assert chain.shape == "chain"
    store.apply_snapshot("A-Y", [], [(0.60, 100.0)])
    store.apply_snapshot("A-N", [], [(0.45, 30.0)])
    store.apply_snapshot("B-Y", [], [(0.52, 70.0)])
    g = chain(store)  # NO A + YES B pays 1 in every world of A -> B
    assert (g.value, set(g.basket), g.size) == (pytest.approx(-0.03), {"A-N", "B-Y"}, 30.0)
    store.mark_dirty("A-N", "t")
    res = chain.evaluate(store)
    assert res.gap is None and res.bound == pytest.approx(0.52 + 0.72 - 1)  # B's pair; A's NO unusable


def test_fees_and_unbuyable_markets():
    ms = {"A": mk_market("A", fees_enabled=True, fee_rate=0.25), "B": mk_market("B")}
    store = OrderBookStore(clock=Clock())
    store.apply_snapshot("A-Y", [], [(0.40, 10.0), (0.995, 5.0)])
    store.apply_snapshot("A-N", [], [(0.996, 10.0)])  # above max_price: not buyable
    store.apply_snapshot("B-Y", [], [(0.50, 10.0)])
    store.apply_snapshot("B-N", [], [(0.50, 10.0)])
    ev = RelationshipEvaluator(relationship(["A", "B"], ["A -> B"]), ms, relaxed_settings(settings()))
    fn = GapFunction(ev)
    assert fn(store).value == pytest.approx(0.0)  # B's pair; A-N cannot be bought
    ms["B"].closed = True  # in place: B's tokens are not needed any more, nothing covers
    assert fn(store) == Gap(np.inf, (), 0.0)
    assert fn.evaluate(store).may_have_plan() is False
    raw, eff, size = _ask_cost(store.get("A-Y").asks, FeeSchedule(rate=0.25), 0.995)
    assert (raw, eff, size) == (0.40, pytest.approx(0.40 + 0.25 * 0.24), 10.0)


def test_inconsistent_books_defer_to_the_solver():
    ms = {"A": mk_market("A"), "B": mk_market("B")}
    store = OrderBookStore(clock=Clock())
    store.apply_snapshot("A-Y", [(0.6, 5)], [(0.5, 5)])  # crossed
    store.apply_snapshot("A-N", [], [(0.6, 5)])
    store.apply_snapshot("B-Y", [], [(0.6, 5)])
    store.apply_snapshot("B-N", [], [(0.6, 5)])
    fn = GapFunction(RelationshipEvaluator(relationship(["A", "B"], ["A -> B"]), ms, relaxed_settings(settings())))
    res = fn.evaluate(store)
    assert res.inconsistent and res.bound > 0 and res.may_have_plan()


@pytest.mark.parametrize("seed", [7, 8, 9, 10])
def test_the_gap_never_hides_a_plan(seed):
    """Whenever the gap says "skip" (bound >= 0), the relaxed solver at the probe budget finds no
    plan; and whenever it finds one, the bound is negative."""
    rng = random.Random(seed)
    skipped = near = found = 0
    for _ in range(120):
        store, ev = random_case(rng, k_max=4)
        res = GapFunction(ev).evaluate(store)
        plan = ev.best_plan(store, 1000.0)
        if not res.may_have_plan():
            skipped += 1
            near += 0 <= res.bound < 0.02
            assert plan is None, (seed, ev.rel.constraints, res, plan and plan[0].legs)
        if plan is not None:
            found += 1
            assert res.bound < 0
    assert skipped >= 40 and near >= 5 and found >= 5, (skipped, near, found)


def test_skip_threshold_must_be_non_negative_to_matter():
    r = GapResult(None, 0.001, False, 0.0)
    assert not r.may_have_plan() and not r.may_have_plan(-5.0)  # a negative threshold is clamped to 0
    assert r.may_have_plan(0.01)
    assert GapResult(None, 0.0, False, 1e-6).may_have_plan()  # the LP shape's margin
    assert GapResult(None, float("nan"), False, 0.0).may_have_plan()


def test_large_awkward_shapes_fall_back_to_the_lp(monkeypatch):
    import apab.observe.gap as gap_mod

    monkeypatch.setattr(gap_mod, "VERTEX_COMBOS_MAX", 10)
    rng = random.Random(3)
    seen = 0
    for _ in range(60):
        store, ev = random_case(rng, k_max=4)
        fn = GapFunction(ev)
        if fn.shape != "lp":
            continue
        seen += 1
        res = fn.evaluate(store)
        want = reference_lp(ev, store) - 1.0
        assert res.bound == pytest.approx(want, abs=1e-7) if np.isfinite(want) else res.bound == np.inf
        assert fn.evaluate(store).bound == res.bound  # memoised for the same costs
    assert seen >= 5


# ----------------------------------------------------------------------------- timing (benchmarks)


def _timing_case(k: int, constraints: list[str]):
    ms = {f"M{i}": mk_market(f"M{i}") for i in range(k)}
    store = OrderBookStore(clock=Clock())
    rng = random.Random(k)
    for m in ms.values():
        p = rng.uniform(0.2, 0.6)
        store.apply_snapshot(m.yes_token_id, [(round(p - 0.02, 3), 50)], [(round(p, 3), 50), (round(p + 0.01, 3), 9)])
        store.apply_snapshot(m.no_token_id, [(round(1 - p - 0.02, 3), 50)], [(round(1 - p + 0.01, 3), 50)])
    ev = RelationshipEvaluator(relationship(list(ms), constraints), ms, relaxed_settings(settings()))
    return store, ev, list(ms.values())


def measure(k: int, constraints: list[str], n: int = 400) -> tuple[str, float, float]:
    """(shape, p50 us, p95 us) of one evaluation after a TOP-OF-BOOK change of one token (its best
    ask moves a tick), the other books unchanged since the previous evaluation (memo hits)."""
    store, ev, ms = _timing_case(k, constraints)
    fn = GapFunction(ev)
    fresh = lambda t: store.get_fresh(t, 3000.0)  # noqa: E731
    fn.evaluate(fresh)
    out = []
    for i in range(n):
        m = ms[i % len(ms)]
        best = min(lv.price for lv in store.get(m.yes_token_id).asks)
        store.apply_level(m.yes_token_id, Side.SELL, best, 0)
        store.apply_level(m.yes_token_id, Side.SELL, round(best + (0.001 if i % 2 else -0.001), 3), 20.0)
        t0 = time.perf_counter()
        fn.evaluate(fresh)
        out.append((time.perf_counter() - t0) * 1e6)
    out.sort()
    return fn.shape, statistics.median(out), out[int(0.95 * len(out))]


TIMING_CASES = {
    "pair_implication": (2, ["M0 -> M1"]),
    "pair_exclusion": (2, ["not (M0 and M1)"]),
    "pair_odd": (2, ["M0 or M1"]),
    "triple_odd": (3, ["(M0 and M1) or (not M1 and M2) or (not M0 and not M2)"]),
    "ladder_10": (10, [f"M{i} -> M{i + 1}" for i in range(9)]),
    "partition_10": (10, [f"exactly_one({', '.join(f'M{i}' for i in range(10))})"]),
    "partition_30": (30, [f"at_most_one({', '.join(f'M{i}' for i in range(30))})"]),
}


@pytest.mark.parametrize("name", sorted(TIMING_CASES))
def test_gap_timing(name):
    """Generous bounds (shared CPU): 2 markets under 150 us, 10 under 1.5 ms at the median (the
    targets are 30 / 300 us; see the report for measured values)."""
    k, cons = TIMING_CASES[name]
    shape, p50, p95 = measure(k, cons)
    print(f"{name}: shape={shape} p50={p50:.1f}us p95={p95:.1f}us")
    limit = 150.0 if k <= 3 else 1500.0 if k <= 10 else 5000.0
    assert p50 < limit, (name, shape, p50, p95)
