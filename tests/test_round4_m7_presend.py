"""The pre-send check and the between-legs check count every BUY at the worst case paper
books for it and a live fill may be charged: a fee-free BUY at ``shares x limit`` (all of its
makerAmount), a fee-market BUY at ``ladders.worst_buy_cost`` from the lowest price it can fill at
on the current books. The pre-send check refuses the basket when that worst case leaves less than
``min_profit_usd`` of the guaranteed payout or exceeds the budget.

* A fee-free BUY is not counted as walked: otherwise, after a cheaper ask appears on the fee leg
  of a basket mixing fee and fee-free markets, the basket would pass the check and paper would
  book it FILLED below min_profit (the between-legs check likewise).
* The worst case is compared with the budget: otherwise, after a cheaper ask, batch would book
  over the execution's budget and sequential would stop mid-basket.

On an unchanged fee-free basket the worst case is the plan's ``cost_at_limits``, which the
detector already holds to ``min_profit_usd`` and to the budget.
"""

from __future__ import annotations

import math

import numpy as np
import pytest
from test_exec_entry import Gateway, World, two_level_books
from test_round4_m6_fee_limits import PROBE, put_market, run_paper, world

from apab.arb.detector import RelationshipEvaluator
from apab.arb.fees import FeeSchedule
from apab.arb.ladders import book_inconsistency, worst_buy_cost
from apab.config import ExecutionSettings, GeneralSettings, Settings, StrategySettings
from apab.execution.base import ExecutionContext, Executor
from apab.execution.paper import PaperGateway
from apab.models import ExecutionStatus, Market, Relationship, RelationshipKind, RelationshipMarket, Side
from apab.polymarket.books import OrderBookStore

NOW_MS = 1_793_000_000_000  # 2026-10-27, before the markets' end date
REFUSED = "aborted before sending any order"


async def no_sleep(_):
    return None


def make_market(cid, fee, tick=0.001):
    """``fee``: None (fee-free) or (rate, exponent)."""
    m = Market(condition_id=cid, question=f"Will {cid}?", yes_token_id=f"{cid}-Y", no_token_id=f"{cid}-N",
               neg_risk=True, end_date="2026-11-20T00:00:00Z", min_order_size=5.0, tick_size=tick)
    if fee is not None:
        m.fees_enabled, m.fee_rate, m.fee_exponent = True, fee[0], fee[1]
    return m


def build(tmp_path, submission, fees, books, constraint, *, tick=0.001, **strategy):
    """``books``: name -> {"Y": (bids, asks), "N": (bids, asks)}. Returns (settings, markets, rel,
    store, evaluator, paper gateway), or None for a relationship the evaluator rejects."""
    settings = Settings(general=GeneralSettings(data_dir=str(tmp_path)),
                        strategy=StrategySettings(min_annualized_return=0.0, **strategy),
                        execution=ExecutionSettings(paper_latency_ms=0.0, leg_submission=submission))
    markets = {c: make_market(c, fees[c], tick) for c in books}
    rel = Relationship(id="rel", kind=RelationshipKind.CROSS_EVENT, title="t",
                       markets=[RelationshipMarket(c, c) for c in books], constraints=[constraint])
    store = OrderBookStore(clock=lambda: 1000.0)
    for c, m in markets.items():
        (yb, ya), (nb, na) = books[c]["Y"], books[c]["N"]
        store.apply_snapshot(m.yes_token_id, yb, ya, min_order_size=5)
        store.apply_snapshot(m.no_token_id, nb, na, min_order_size=5)
    try:
        ev = RelationshipEvaluator(rel, markets, settings)
    except Exception:  # an infeasible / unconstrained random relationship
        return None
    by_token = {t: m for m in markets.values() for t in (m.yes_token_id, m.no_token_id)}
    gw = PaperGateway(store, by_token, latency_ms=0.0, sleep=no_sleep)
    return settings, markets, rel, store, ev, gw


async def execute(built, opp, budget):
    settings, markets, rel, store, ev, gw = built
    return await Executor(gw, "paper").execute(opp, ExecutionContext(rel, ev.space, markets, store, settings,
                                                                    budget=budget))


# ------------------------------------------------------------------ a mixed fee / fee-free basket

# exactly_one(A, B). A fee-free: YES_A asks 10 @ 0.40 and A_DEEP @ 0.45. B fee 0.04 (exponent 1):
# YES_B asks 1000 @ 0.50. min_profit 3.5, budget 96: the detector accepts 100 + 100, profit at
# limit prices 100 - 45 - (50 + fee(0.50) x 100) = +4.0, cost at limit prices 96 (binding).
MIXED_FEES = {"A": None, "B": (0.04, 1.0)}


def mixed_books(a_deep=1000.0):
    return {"A": {"Y": ([(0.30, 100)], [(0.40, 10), (0.45, a_deep)]), "N": ([(0.50, 100)], [(0.65, 100)])},
            "B": {"Y": ([(0.25, 100)], [(0.50, 1000)]), "N": ([(0.45, 100)], [(0.75, 100)])}}


def mixed(tmp_path, submission, a_deep=1000.0):
    built = build(tmp_path, submission, MIXED_FEES, mixed_books(a_deep), "exactly_one(A, B)", min_profit_usd=3.5)
    settings, markets, rel, store, ev, gw = built
    opp = ev.evaluate(store, budget=96.0, now_mono=1000.0, now_ms=NOW_MS, book_view=gw.view).opportunity
    assert opp is not None
    assert sorted((lg.token_id, lg.shares, lg.limit_price) for lg in opp.legs) == [("A-Y", 100.0, 0.45),
                                                                                  ("B-Y", 100.0, 0.50)]
    assert opp.guaranteed_payout - opp.cost_at_limits == pytest.approx(4.0)
    return built, opp


@pytest.mark.parametrize("submission,a_deep", [("batch", 1000.0), ("sequential", 1000.0), ("sequential", 5000.0)])
async def test_cheaper_ask_on_the_fee_leg_of_a_mixed_basket_is_refused_before_sending(tmp_path, submission,
                                                                                     a_deep):
    """The verifier's probe: 1000 YES_B asks at 0.30 appear before sending. A FOK BUY of 100 @
    <= 0.50 may now spend its 50 USDC on 166.67 shares, each charged up to fee(0.50): B's worst
    case is 51.6667, and A - fee-free, but booked at 100 x 0.45 = 45 like every FOK BUY - makes
    96.6667: profit +3.3333 < 3.5, and over the budget 96. The check counted A as walked (44.5)
    and let it out: batch booked FILLED at +3.3333; sequential (B first with a_deep 5000) stopped
    mid-basket and recovery ended partial."""
    built, opp = mixed(tmp_path, submission, a_deep)
    store = built[3]
    store.apply_snapshot("B-Y", [(0.25, 100)], [(0.30, 1000), (0.50, 1000)], min_order_size=5)
    out = await execute(built, opp, 96.0)
    assert out.fills == [] and out.status is ExecutionStatus.FAILED, out.notes
    assert out.notes[0].startswith(REFUSED)
    assert "worst case" in out.notes[0] and "costs up to 96.6667" in out.notes[0]
    assert "profit +3.3333 < min_profit 3.5" in out.notes[0]


@pytest.mark.parametrize("submission", ["batch", "sequential"])
async def test_the_mixed_basket_on_unchanged_books_still_goes_out(tmp_path, submission):
    """Its worst case is its cost at limit prices (96, the budget): FILLED at +4.0."""
    built, opp = mixed(tmp_path, submission)
    out = await execute(built, opp, 96.0)
    assert out.status is ExecutionStatus.FILLED, out.notes
    assert out.actual_cost == pytest.approx(96.0) and out.actual_cost <= 96.0 + 1e-6
    assert out.guaranteed_payout - out.actual_cost >= 3.5 - 1e-9


def test_leg_cost_bound_counts_a_fee_free_buy_at_shares_times_limit(tmp_path):
    """The between-legs check bounds a fee-free BUY by all of its makerAmount (what paper books),
    not by the walked book (10 @ 0.40 + 90 @ 0.45 = 44.5); a fee-market BUY by its worst case."""
    built, opp = mixed(tmp_path, "sequential")
    settings, markets, rel, store, ev, gw = built
    store.apply_snapshot("B-Y", [(0.25, 100)], [(0.30, 1000), (0.50, 1000)], min_order_size=5)
    ctx = ExecutionContext(rel, ev.space, markets, store, settings, budget=96.0)
    executor = Executor(gw, "paper")
    legs = {lg.token_id: lg for lg in opp.legs}
    assert executor._leg_cost_bound(legs["A-Y"], ctx) == pytest.approx(45.0)
    assert executor._leg_cost_bound(legs["B-Y"], ctx) == pytest.approx(
        worst_buy_cost(FeeSchedule(rate=0.04), 0.50, 100.0, 0.30))
    assert executor._leg_cost_bound(legs["B-Y"], ctx) == pytest.approx(50 + 0.01 * 50 / 0.30)


@pytest.mark.parametrize("submission", ["batch", "sequential"])
async def test_fee_free_basket_after_a_cheaper_ask_is_unchanged(tmp_path, submission):
    """Fee-free behaviour is unchanged: a cheaper ask lowers neither the shares x limit paper books
    nor the worst case, so the basket goes out and books its cost at limit prices."""
    fees = {"A": None, "B": None}
    books = mixed_books()
    built = build(tmp_path, submission, fees, books, "exactly_one(A, B)", min_profit_usd=3.5)
    settings, markets, rel, store, ev, gw = built
    opp = ev.evaluate(store, budget=95.0, now_mono=1000.0, now_ms=NOW_MS, book_view=gw.view).opportunity
    assert opp is not None and opp.cost_at_limits == pytest.approx(95.0)
    store.apply_snapshot("B-Y", [(0.25, 100)], [(0.30, 1000), (0.50, 1000)], min_order_size=5)
    out = await execute(built, opp, 95.0)
    assert out.status is ExecutionStatus.FILLED, out.notes
    assert out.actual_cost == pytest.approx(opp.cost_at_limits)


async def test_a_fee_free_plan_that_breaks_min_profit_at_its_limit_prices_is_never_sent(tmp_path):
    """tests/test_exec_entry.py's two-level plan (hand-built: the detector would not accept it)
    plans 94 for 100 but books 99 if every leg fills at its limit price, as paper books it. With
    min_profit 2 it must not be sent (it would stop mid-basket once A-N's cheap level went): it is
    refused before any order goes out."""
    w = World(tmp_path, min_profit_usd=2.0)
    opp = two_level_books(w)
    gw = Gateway(w, before={1: lambda: w.lift("A-N", 0.50)})
    result = await Executor(gw, "paper").execute(opp, w.ctx())
    assert gw.calls == [] and result.status is ExecutionStatus.FAILED and result.fills == []
    assert "costs up to 99.0000 for a guaranteed 100.0000: profit +1.0000 < min_profit 2" in result.notes[0]


async def test_a_fee_free_plan_over_the_budget_at_its_limit_prices_is_never_sent(tmp_path):
    """The same plan (A-N 25 @ 0.50 + 25 @ 0.70) costs 99 at its limit prices: over a budget of
    94.5 nothing is sent (sent, it would stop before its second leg)."""
    w = World(tmp_path)
    opp = two_level_books(w, a_asks=((0.50, 25), (0.70, 50)))
    gw = Gateway(w, before={1: lambda: w.lift("A-N", 0.50, size_left=5)})
    result = await Executor(gw, "paper").execute(opp, w.ctx(budget=94.5))
    assert gw.calls == [] and result.status is ExecutionStatus.FAILED and result.fills == []
    assert "costs up to 99.0000, over the budget 94.5000" in result.notes[0]


# ------------------------------------------------------------------ the worst case against the budget


@pytest.mark.parametrize("submission", ["batch", "sequential"])
async def test_cheaper_ask_that_pushes_the_worst_case_over_the_budget_is_refused(tmp_path, submission):
    """The verifier's probe: the all-fee PROBE basket with a budget of 165 binds at limit prices
    (cost at limits 164.9903). 1000 NO_A asks at 0.28 appear: min_profit is still met, but the
    worst case is 165.4348. Batch booked exactly that (FILLED over the budget); sequential stopped
    before its last leg ('over the budget 165.0000') and ended partial after recovery."""
    settings, markets, rel, store, ev = world(tmp_path, submission, PROBE)
    opp = ev.evaluate(store, budget=165.0, now_mono=1000.0, now_ms=NOW_MS).opportunity
    assert opp is not None and opp.cost_at_limits == pytest.approx(164.9903, abs=1e-4)
    put_market(store, markets["A"], yes_bids=[(0.70, 1000), (0.55, 90), (0.388, 1000)], yes_asks=[(0.72, 1000)])
    out = await run_paper(settings, markets, rel, store, ev, opp, 165.0)
    assert out.fills == [] and out.status is ExecutionStatus.FAILED, out.notes
    assert out.notes[0].startswith(REFUSED)
    assert "worst case" in out.notes[0] and "165.4348, over the budget 165.0000" in out.notes[0]


@pytest.mark.parametrize("submission", ["batch", "sequential"])
async def test_the_budget_binding_probe_on_unchanged_books_still_goes_out(tmp_path, submission):
    settings, markets, rel, store, ev = world(tmp_path, submission, PROBE)
    opp = ev.evaluate(store, budget=165.0, now_mono=1000.0, now_ms=NOW_MS).opportunity
    out = await run_paper(settings, markets, rel, store, ev, opp, 165.0)
    assert out.status is ExecutionStatus.FILLED, out.notes
    assert out.actual_cost <= 165.0 + 1e-6
    assert out.guaranteed_payout - out.actual_cost >= settings.strategy.min_profit_usd - 1e-9


# ------------------------------------------------------------------ randomised: books change before sending


def ladder(rng, start, sign, tick):
    levels, price = [], start
    for _ in range(int(rng.integers(1, 6))):
        if not tick <= price <= 1 - tick:
            break
        levels.append((round(price, 3), float(rng.choice([5.0, 6.0, 12.0, 40.0, 90.0, 300.0, 1000.0]))))
        price = round(price + sign * float(rng.choice([tick, 2 * tick, 0.01, 0.03, 0.07, 0.15])), 3)
    return levels


def random_world(rng, names):
    """Independent YES / NO ladders that pass the books' consistency checks, around 'fair'
    probabilities whose sum is often off 1, and a fee schedule per market - fee-free ones mixed
    with fee markets in one basket."""
    tick = float(rng.choice([0.001, 0.01]))
    fair = rng.dirichlet(np.ones(len(names)) * float(rng.choice([0.5, 1.0, 3.0]))) * float(rng.uniform(0.8, 1.2))
    books, fees = {}, {}
    for name, p in zip(names, fair, strict=True):
        p = min(0.985, max(0.015, float(p)))
        spread = float(rng.choice([tick, 2 * tick, 0.01, 0.02, 0.05]))
        ybid = round(min(1 - 2 * tick, max(tick, p - spread / 2)), 3)
        yask = round(min(1 - tick, ybid + max(spread, tick)), 3)
        nask = round(min(1 - tick, 1 - ybid + float(rng.choice([0.0, 0.0, tick, 0.01, 0.04]))), 3)
        nbid = round(max(tick, 1 - yask - float(rng.choice([0.0, 0.0, tick, 0.01, 0.04]))), 3)
        if nbid >= nask:
            nbid = round(nask - tick, 3)
        books[name] = {"Y": (ladder(rng, ybid, -1, tick), ladder(rng, yask, +1, tick)),
                       "N": (ladder(rng, nbid, -1, tick), ladder(rng, nask, +1, tick))}
        fees[name] = None if rng.random() < 0.4 else (float(rng.choice([0.01, 0.04, 0.1, 0.25])),
                                                      float(rng.choice([0.5, 1.0, 1.0, 2.0])))
    return tick, books, fees


def constraint_for(rng, names):
    kind = int(rng.integers(0, 5))
    if kind == 0:
        return f"at_most_one({', '.join(names)})"
    if kind == 1:
        return f"exactly_one({', '.join(names)})"
    if kind == 2:
        return f"implies({names[0]}, {names[1]})"
    if kind == 3:
        return " and ".join(f"implies({a}, {b})" for a, b in zip(names, names[1:], strict=False))
    return f"at_least_one({', '.join(names)})"


def change_books(rng, store, markets, opp, tick):
    """Change the books of the plan's BUY tokens as they can change between detection and sending:
    a cheaper ask appears (above the book's best bid), the levels within the limit shrink or
    vanish - or both - on one leg or on all of them. A change that would leave a market's books
    inconsistent is not made (the exchange's books never are). Returns what changed."""

    def market_of(lg):
        return next(m for m in markets.values() if lg.token_id in (m.yes_token_id, m.no_token_id))

    legs = [lg for lg in opp.legs if Side(lg.side) is Side.BUY]
    fee_legs = [lg for lg in legs if market_of(lg).fees_enabled]
    pool = fee_legs if fee_legs and rng.random() < 0.7 else legs  # a fee leg is where a cheaper ask bites
    picked = legs if rng.random() < 0.3 else [pool[int(rng.integers(0, len(pool)))]]
    changed = []
    for lg in picked:
        book = store.get(lg.token_id)
        bids = [(lv.price, lv.size) for lv in book.bids]
        asks = [(lv.price, lv.size) for lv in book.asks]
        what = str(rng.choice(["cheaper", "cheaper", "cheaper", "shrink", "both"]))
        if what in ("shrink", "both"):
            asks = [(p, round(s * float(rng.choice([0.0, 0.3, 0.7, 0.95, 1.0])), 2))
                    if p <= lg.limit_price + 1e-9 else (p, s) for p, s in asks]
            asks = [(p, s) for p, s in asks if s >= 0.01]
        if what in ("cheaper", "both"):
            best_bid = max((p for p, _ in bids), default=0.0)
            best_ask = min((p for p, _ in asks), default=lg.limit_price + tick)
            lo, hi = best_bid + tick, best_ask - tick
            if lo <= hi:
                price = round(lo + (hi - lo) * float(rng.uniform(0, 1)), 3)
                asks.append((price, float(rng.choice([5.0, 20.0, 90.0, 1000.0, 5000.0]))))
        m = market_of(lg)
        store.apply_snapshot(lg.token_id, bids, asks, min_order_size=5)
        if book_inconsistency(store.get(m.yes_token_id), store.get(m.no_token_id)):
            store.apply_snapshot(lg.token_id, [(lv.price, lv.size) for lv in book.bids],
                                 [(lv.price, lv.size) for lv in book.asks], min_order_size=5)
            continue
        changed.append((lg.token_id, what))
    return changed


def scenario(tmp_path, seed):
    """(world, constraint, budget, min_profit, change seed, how the budget was picked) or None:
    budgets include ones that bind the plan at its limit prices, min_profit thin margins."""
    rng = np.random.default_rng(seed)
    names = ["A", "B", "C", "D"][: int(rng.integers(2, 5))]
    tick, books, fees = random_world(rng, names)
    constraint = constraint_for(rng, names)
    budget = float(rng.choice([12.0, 50.0, 300.0, 2000.0]))
    min_profit = float(rng.choice([0.01, 0.05, 0.3, 1.0]))
    binding, thin = rng.random() < 0.4, rng.random() < 0.6
    shrink_budget, thin_margin = float(rng.choice([0.5, 0.8, 0.95, 1.0])), float(rng.uniform(0.9, 0.999))
    change_seed = int(rng.integers(0, 2**31))

    def detect(budget, min_profit):
        built = build(tmp_path, "batch", fees, books, constraint, tick=tick, min_profit_usd=min_profit)
        if built is None:
            return None
        settings, markets, rel, store, ev, gw = built
        return ev.evaluate(store, budget=budget, now_mono=1000.0, now_ms=NOW_MS, book_view=gw.view).opportunity

    opp = detect(budget, min_profit)
    if opp is None:
        return None
    if binding:  # a budget the plan's cost at limit prices binds
        budget = opp.cost_at_limits * shrink_budget
        opp = detect(budget, min_profit)
        if opp is None:
            return None
    if thin:  # min_profit just under the plan's profit at limit prices
        min_profit = (opp.guaranteed_payout - opp.cost_at_limits) * thin_margin
        if detect(budget, min_profit) is None:
            return None
    return (tick, books, fees), constraint, budget, min_profit, change_seed, binding


STATS = {"runs": 0, "changed": 0, "refused": 0, "filled": 0, "mixed_refused": 0, "mixed_filled": 0,
         "binding_refused": 0, "sequential_filled": 0, "over_budget_refused": 0, "min_profit_refused": 0}
SEEDS = range(90_000, 90_400)


@pytest.mark.parametrize("seed", SEEDS)
async def test_books_changed_before_sending_never_book_a_basket_below_its_promise(tmp_path, seed):
    """Every basket whose books changed between detection and sending is either refused before
    any order goes out, or booked FILLED keeping min_profit within its budget - in batch and in
    sequential submission, on baskets mixing fee and fee-free markets, budget-binding ones too."""
    found = scenario(tmp_path, seed)
    if found is None:
        return
    (tick, books, fees), constraint, budget, min_profit, change_seed, binding = found
    for submission in ("batch", "sequential"):
        built = build(tmp_path, submission, fees, books, constraint, tick=tick, min_profit_usd=min_profit)
        settings, markets, rel, store, ev, gw = built
        opp = ev.evaluate(store, budget=budget, now_mono=1000.0, now_ms=NOW_MS, book_view=gw.view).opportunity
        assert opp is not None
        assert opp.guaranteed_payout - opp.cost_at_limits >= min_profit - 1e-9
        assert opp.cost_at_limits <= budget + 1e-6
        changed = change_books(np.random.default_rng(change_seed), store, markets, opp, tick)
        out = await execute(built, opp, budget)
        STATS["runs"] += 1
        STATS["changed"] += bool(changed)
        kinds = {fees[lg.token_id.split("-")[0]] is None for lg in opp.legs}
        result = out.guaranteed_payout - out.actual_cost
        ctx = (seed, submission, constraint, fees, budget, min_profit, changed,
               [(lg.token_id, lg.shares, lg.limit_price) for lg in opp.legs], out.notes)
        if not out.fills:
            assert out.status is ExecutionStatus.FAILED and out.notes[0].startswith(REFUSED), ctx
            STATS["refused"] += 1
            STATS["mixed_refused"] += len(kinds) == 2
            STATS["binding_refused"] += binding
            STATS["over_budget_refused"] += "over the budget" in out.notes[0]
            STATS["min_profit_refused"] += "< min_profit" in out.notes[0]
            continue
        assert out.status is ExecutionStatus.FILLED, ctx
        assert not any("entry stopped" in n for n in out.notes), ctx
        assert math.isfinite(result) and result >= min_profit - 1e-7, (result, ctx)
        assert out.actual_cost <= budget + 1e-6, (out.actual_cost, ctx)
        STATS["filled"] += 1
        STATS["mixed_filled"] += len(kinds) == 2
        STATS["sequential_filled"] += submission == "sequential"


def test_zz_the_randomised_book_changes_cover_the_interesting_cases():
    """Runs after the seeds above (skipped when only some of them ran): they must have refused
    and filled baskets mixing fee and fee-free legs, refused budget-binding ones over the budget
    and others below min_profit, and filled sequential ones."""
    if STATS["runs"] < 2 * 100:
        pytest.skip("the randomised seeds did not run in this session")
    print("\nSTATS", STATS)
    for key in ("refused", "filled", "mixed_refused", "mixed_filled", "binding_refused", "sequential_filled",
                "over_budget_refused", "min_profit_refused"):
        assert STATS[key] >= 5, (key, STATS)
