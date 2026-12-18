"""Solves the seeded models of tests/test_solver_threads_parity.py in ONE fresh process, with HiGHS'
threads as given (argv: threads models seed); prints one JSON line per model: null (no plan) or
[status, cost, payout, [[token, shares], ...]] with every float as ``float.hex``, and the solve's
wall seconds: ``{"plan": ..., "s": ...}``."""

from __future__ import annotations

import json
import random
import sys
import time

BUDGETS = (10.0, 25.0, 50.0, 100.0, 250.0, 1000.0, 5000.0)


def models(n: int, seed: int):
    """``n`` (space, tokens, budget) of realistic shapes: negRisk-like partitions ("exactly_one",
    2 to 8 markets, YES and some NO tokens: 2 to 16 tokens) and implication ladders ("A -> B", 2 to
    6 markets, YES and NO: 4 to 12 tokens); 1 to 12 ask levels a token at 0.01 ticks; taker fees of
    0, 2 or 5%; budgets from the ladder set. Prices near the no-arbitrage line, so that about half
    have a plan."""
    from apab.arb.fees import FeeSchedule
    from apab.arb.ladders import ask_ladder
    from apab.arb.solver import TokenInput
    from apab.logic.states import enumerate_states
    from apab.models import BookSnapshot, Level, Outcome

    rnd = random.Random(seed)
    for _ in range(n):
        if rnd.random() < 0.5:
            k = rnd.randint(2, 8)
            aliases = [f"M{i}" for i in range(k)]
            constraints = [f"exactly_one({', '.join(aliases)})"]
            raw = [rnd.uniform(0.05, 1.0) for _ in aliases]
            scale = rnd.uniform(0.93, 1.04) / sum(raw)
            yes = [max(0.01, min(0.98, round(p * scale, 2))) for p in raw]
            sides = [(a, Outcome.YES, yes[i]) for i, a in enumerate(aliases)]
            sides += [(a, Outcome.NO, max(0.01, min(0.98, round(1.0 - yes[i] + rnd.uniform(-0.03, 0.03), 2))))
                      for i, a in enumerate(aliases) if rnd.random() < 0.5]
        else:
            k = rnd.randint(2, 6)
            aliases = [f"M{i}" for i in range(k)]
            constraints = [f"{aliases[i]} -> {aliases[i + 1]}" for i in range(k - 1)]
            p = sorted(rnd.uniform(0.05, 0.95) for _ in aliases)
            sides = []
            for i, a in enumerate(aliases):
                sides.append((a, Outcome.YES, round(min(0.98, p[i] + rnd.uniform(-0.04, 0.02)), 2)))
                sides.append((a, Outcome.NO, round(max(0.01, min(0.98, 1.0 - p[i] + rnd.uniform(-0.04, 0.02))), 2)))
        space = enumerate_states(aliases, constraints)
        tokens = []
        for a, outcome, best in sides:
            fees = FeeSchedule(rate=rnd.choice((0.0, 0.02, 0.05)), exponent=1.0)
            n_lv = rnd.randint(1, 12)
            asks = tuple(Level(round(min(0.99, max(0.01, best + 0.01 * j)), 2), float(rnd.choice((5, 10, 25, 60, 150, 500))))
                         for j in range(n_lv))
            book = BookSnapshot(f"{a}-{outcome}", bids=(), asks=asks)
            tokens.append(TokenInput(token_id=f"{a}-{outcome}", alias=a, outcome=outcome, condition_id=a,
                                     asks=tuple(ask_ladder(book, fees, max_price=0.99, max_levels=12)),
                                     min_order_size=5.0, size_step=0.01, min_buy_notional=1.0))
        yield space, tokens, rnd.choice(BUDGETS)


def main() -> None:
    threads, n, seed = int(sys.argv[1]), int(sys.argv[2]), int(sys.argv[3])
    from apab.arb import solver

    solver.set_highs_threads(threads)  # before the first HiGHS run of this process
    h = float.hex
    for space, tokens, budget in models(n, seed):
        t0 = time.perf_counter()
        plan = solver.find_entry(space, tokens, budget, time_limit_s=0.2, min_profit=0.001)
        spent = time.perf_counter() - t0
        out = None if plan is None else [plan.solver_status, h(float(plan.cost)), h(float(plan.worst_case_payout)),
                                         [[leg.token.token_id, h(float(leg.shares))] for leg in plan.legs]]
        print(json.dumps({"plan": out, "s": round(spent, 4)}))


if __name__ == "__main__":
    main()
