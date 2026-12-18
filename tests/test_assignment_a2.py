"""A fresh start balances the workers by size (relationships: memory) as well as by work.

Placing by work alone can give one worker far more relationships than the others (for example
4,619 / 6,988 / 6,989 / 14,532 over four workers at about 0.2 MB per relationship), enough to
pass the memory guard. The universes here are synthetic ones of that shape; a work-only placement
is this rule with every size 0 (then the dominant share is the load share and the chosen worker
the least loaded: a plain greedy)."""

from __future__ import annotations

import asyncio
import logging
import random
import sys

import pytest

from apab.observe.assignment import balance_bound, estimate_loads, plan, share_bound, size_bound

K = 4


def mac_like(seed: int = 7) -> tuple[dict[str, list[str]], dict[str, float]]:
    """About 30,000 relationships in thousands of components: a few hundred hot relationships
    carrying most of the work (a handful of very hot components among them), many thousands of
    cold ones, and one large component of 1,500 relationships."""
    rng = random.Random(seed)
    g: dict[str, list[str]] = {}
    loads: dict[str, float] = {}
    n_tok = 0

    def market() -> list[str]:
        nonlocal n_tok
        n_tok += 1
        return [f"y{n_tok}", f"n{n_tok}"]

    def component(prefix: str, n: int, load) -> None:  # n relationships chained through shared markets
        shared = market()
        for j in range(n):
            rid = f"{prefix}-{j}"
            own = [t for _ in range(rng.randint(0, 2)) for t in market()]
            g[rid] = shared + own
            loads[rid] = load()
            if rng.random() < 0.5:
                shared = own[:2] or shared

    lumps = [1_500_000.0, 1_100_000.0, 800_000.0, 500_000.0]  # four hot components carry 9-27% of the work each
    for c in range(150):  # hot: 300 relationships, most of the work (the largest lump forces its worker over 1/k)
        component(f"hot{c}", 2, lambda c=c: (lumps[c] if c < 4 else 0.0) + rng.paretovariate(1.1) * 2_000.0)
    component("big", 1_500, lambda: rng.uniform(5.0, 80.0))
    c = 0
    while len(g) < 30_000:  # cold: many thousands of small components
        component(f"cold{c}", min(1 + int(rng.expovariate(0.25)), 30), lambda: rng.uniform(0.5, 20.0))
        c += 1
    return g, loads


def shares(xs: list[float]) -> list[float]:
    t = sum(xs)
    return [x / t for x in xs]


def test_the_mac_like_universe_is_what_it_should_be():
    g, loads = mac_like()
    p = plan(g, K, loads=loads)
    comps = set(p.component_of.values())
    hot = sorted(loads.values(), reverse=True)[:300]
    assert 29_000 <= len(g) <= 31_000 and 3_000 <= len(comps) <= 10_000
    assert sum(hot) / sum(loads.values()) > 0.8  # a few hundred relationships carry most of the work
    assert max(p.component_size.values()) == 1_500


def test_a_fresh_start_keeps_work_and_size_near_the_mean_where_the_old_rule_did_not():
    g, loads = mac_like()
    new = plan(g, K, loads=loads)
    old = plan(g, K, loads=loads, sizes=dict.fromkeys(g, 0.0))  # the work-only rule
    n = len(g)
    lump = max(new.component_load.values()) / sum(new.loads)
    assert 0.25 < lump < 0.3
    # a work-only rule balances the work only (as well as the lump allows): the relationships run away
    assert max(old.load_shares()) <= lump + 0.01
    assert max(old.counts()) > 1.4 * n / K and min(old.counts()) < 0.1 * n / K
    # the size-aware rule: neither share more than 1.25 x the mean (the largest hot component holds 27% of
    # the work: its worker carries about that and takes fewer relationships; the others share the rest)
    assert max(new.load_shares()) <= lump + 0.01
    assert max(new.counts()) <= 1.25 * n / K and min(new.counts()) >= 0.5 * n / K
    for s in (new.load_shares(), new.size_shares()):
        assert max(s) <= 1.25 / K
        assert max(s) <= share_bound(new, K) + 1e-12  # the guarantee
    assert new.sizes == [float(x) for x in new.counts()] and sum(new.counts()) == n
    assert max(new.loads) <= balance_bound(new, K) and max(new.sizes) <= size_bound(new, K)


def test_a_new_database_counts_tokens_and_is_balanced_too():
    """No measured work (a new observe.db): the load is the number of tokens."""
    g, _ = mac_like(seed=11)
    p = plan(g, K, loads=estimate_loads(g))
    for s in (p.load_shares(), p.size_shares()):
        assert max(s) <= 1.25 / K and max(s) <= share_bound(p, K) + 1e-12


@pytest.mark.parametrize("seed", range(40))
def test_the_stated_bound_holds_on_random_universes(seed):
    """The guarantee (module docstring): at a fresh start every worker's load share and size share
    is at most 2/k + (1 - 1/k) x the largest dominant share of a component - on adversarial mixes
    (heavy-and-small, light-and-large components, random sizes)."""
    rng = random.Random(seed)
    g: dict[str, list[str]] = {}
    loads: dict[str, float] = {}
    sizes: dict[str, float] = {}
    for i in range(rng.randint(5, 200)):
        kind = rng.random()
        for j in range(rng.randint(1, 40) if kind < 0.3 else 1):
            rid = f"c{i}-{j}"
            g[rid] = [f"t{i}"]
            loads[rid] = rng.paretovariate(0.8) if kind > 0.6 else rng.uniform(0.0, 0.1)
            sizes[rid] = rng.choice([1.0, 1.0, 0.2, 3.0])
    for k in (1, 2, 3, 4, 6, 9):
        p = plan(g, k, loads=loads, sizes=sizes)
        bound = share_bound(p, k)
        assert max(p.load_shares()) <= bound + 1e-9 and max(p.size_shares()) <= bound + 1e-9
        assert abs(sum(p.sizes) - sum(sizes.values())) < 1e-6


def test_a_component_that_forces_it_stays_whole_and_the_rest_go_around_it():
    g = {f"chain{i}": [f"t{i}", f"t{i + 1}"] for i in range(400)}  # 40% of the size in one component
    g.update({f"r{i}": [f"u{i}"] for i in range(600)})
    p = plan(g, K)
    assert len({p.worker_of[f"chain{i}"] for i in range(400)}) == 1
    big = p.worker_of["chain0"]
    assert p.sizes[big] == 400.0  # nothing else joins the worker it forces over the mean
    assert all(abs(s - 200.0) <= 1.0 for i, s in enumerate(p.sizes) if i != big)


def test_hinted_and_sticky_components_are_not_moved_by_the_balance():
    g = {f"r{i}": [f"t{i}"] for i in range(40)}
    p = plan(g, K, previous=dict.fromkeys([f"r{i}" for i in range(20)], 2), hint=dict.fromkeys(["r30", "r31"], 2))
    assert all(p.worker_of[f"r{i}"] == 2 for i in range(20)) and p.worker_of["r30"] == p.worker_of["r31"] == 2
    assert not p.moved
    # the fresh ones went around the 22 on worker 2: none more there
    assert p.counts()[2] == 22 and sum(p.counts()) == 40


def test_deterministic_whatever_the_order_of_the_input():
    g, loads = mac_like(seed=3)
    p = plan(g, K, loads=loads)
    items = list(g.items())
    random.Random(1).shuffle(items)
    q = plan(dict(items), K, loads=dict(reversed(list(loads.items()))))
    assert p.worker_of == q.worker_of and p.loads == q.loads and p.sizes == q.sizes


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX signals")
def test_the_status_and_the_log_line_show_the_split(tmp_path, caplog):
    from test_observe_workers_w4 import _coordinator

    co, db = _coordinator(tmp_path)
    assert co.status_doc()["workers"][0]["size_share"] is None  # before the first plan

    async def scenario() -> None:
        co._open()
        await co._reload()

    with caplog.at_level(logging.INFO):
        asyncio.run(scenario())
    doc = co.status_doc()
    a = doc["assignment"]
    assert a["relationships_per_worker"] == [1, 1] and a["size_share"] == [0.5, 0.5]
    assert abs(sum(a["load_share"]) - 1.0) < 1e-3
    assert [w["size_share"] for w in doc["workers"]] == [0.5, 0.5]
    rec = [r for r in caplog.records if getattr(r, "event", None) == "assignment"][-1]
    assert rec.relationships_per_worker == [1, 1] and "share of the work" in rec.getMessage()
    co._close("stopped")
    db.close()
