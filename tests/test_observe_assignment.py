"""The assignment of relationships to worker processes (apab.observe.assignment): components of the
token graph, balance, stickiness, the move when components join. Property tests on random graphs
(seeded loops: no extra dependency)."""

from __future__ import annotations

import random

import pytest

from apab.observe.assignment import NO_TOKEN, balance_bound, components, estimate_loads, plan

SEEDS = range(60)


def random_graph(rng: random.Random, n_rel: int = 120, n_tok: int = 300) -> dict[str, list[str]]:
    """Relationships over a pool of tokens (each 0-6 tokens), some sharing tokens."""
    out: dict[str, list[str]] = {}
    for i in range(n_rel):
        k = rng.choice([0, 1, 2, 2, 2, 4, 6])
        out[f"r{i}"] = [f"t{rng.randrange(n_tok)}" for _ in range(k)]
    return out


def check_partition(rel_tokens: dict[str, list[str]], worker_of: dict[str, int], k: int) -> None:
    """Every relationship in exactly one worker in range, and every token in exactly one worker."""
    assert set(worker_of) == set(rel_tokens)
    assert all(0 <= w < k for w in worker_of.values())
    token_worker: dict[str, int] = {}
    for rid, toks in rel_tokens.items():
        for t in toks:
            assert token_worker.setdefault(t, worker_of[rid]) == worker_of[rid], f"token {t} in two workers"


def test_components_are_the_connected_parts_of_the_token_graph():
    g = {"a": ["1", "2"], "b": ["2", "3"], "c": ["4"], "d": [], "e": ["3", "9"]}
    c = components(g)
    assert c["a"] == c["b"] == c["e"] == "1"  # the key is the smallest token
    assert c["c"] == "4" and c["d"] == NO_TOKEN + "d"
    assert len({c["a"], c["c"], c["d"]}) == 3


@pytest.mark.parametrize("seed", SEEDS)
def test_every_token_in_exactly_one_worker(seed):
    rng = random.Random(seed)
    g = random_graph(rng)
    k = rng.randint(1, 6)
    p = plan(g, k)
    check_partition(g, p.worker_of, k)
    assert not p.moved and set(p.new) == set(g)


@pytest.mark.parametrize("seed", SEEDS)
def test_sticky_under_added_and_removed_relationships(seed):
    """Adding relationships that join no two components of different workers, or removing any,
    never changes the worker of a relationship that stays."""
    rng = random.Random(seed)
    g = random_graph(rng)
    k = rng.randint(2, 6)
    p0 = plan(g, k)
    g1 = {r: t for r, t in g.items() if rng.random() > 0.2}  # removals (may split components)
    tok_worker = {t: p0.worker_of[r] for r, ts in g.items() for t in ts}
    for i in range(30):  # additions inside one worker's tokens, or on new tokens
        w = rng.randrange(k)
        own = [t for t, x in tok_worker.items() if x == w]
        toks = rng.sample(own, min(len(own), rng.randint(0, 3))) + [f"new{seed}-{i}-{j}" for j in range(rng.randint(0, 2))]
        g1[f"n{i}"] = toks
    p1 = plan(g1, k, previous=p0.worker_of)
    check_partition(g1, p1.worker_of, k)
    assert not p1.moved
    assert all(p1.worker_of[r] == p0.worker_of[r] for r in g1 if r in g)
    assert set(p1.left) == set(g) - set(g1) and set(p1.new) == {r for r in g1 if r not in g}


@pytest.mark.parametrize("seed", SEEDS)
def test_join_moves_the_smaller_component(seed):
    rng = random.Random(seed)
    g = random_graph(rng)
    k = rng.randint(2, 5)
    loads = {r: rng.uniform(0.1, 10.0) for r in g}
    p0 = plan(g, k, loads=loads)
    by_comp: dict[str, list[str]] = {}
    for r, c in p0.component_of.items():
        if g[r]:
            by_comp.setdefault(c, []).append(r)
    pairs = [(a, b) for a in by_comp for b in by_comp
             if a < b and p0.worker_of[by_comp[a][0]] != p0.worker_of[by_comp[b][0]]]
    if not pairs:
        pytest.skip("no two components in different workers")
    a, b = rng.choice(pairs)
    g1 = dict(g)
    g1["joiner"] = [g[by_comp[a][0]][0], g[by_comp[b][0]][0]]
    loads1 = {**loads, "joiner": 0.5}
    p1 = plan(g1, k, previous=p0.worker_of, loads=loads1)
    check_partition(g1, p1.worker_of, k)
    la = sum(loads[r] for r in by_comp[a])
    lb = sum(loads[r] for r in by_comp[b])
    small, big = (a, b) if la < lb else (b, a)
    w_big = p0.worker_of[by_comp[big][0]]
    assert all(p1.worker_of[r] == w_big for r in by_comp[small] + by_comp[big] + ["joiner"])
    assert set(p1.moved) == set(by_comp[small])
    assert all(v == (p0.worker_of[r], w_big) for r, v in p1.moved.items())
    others = [r for r in g if r not in by_comp[small]]
    assert all(p1.worker_of[r] == p0.worker_of[r] for r in others)  # nothing else moves
    assert p1.touched() >= {p0.worker_of[by_comp[small][0]], w_big}


@pytest.mark.parametrize("seed", SEEDS)
def test_balance_within_the_stated_bound_on_a_skewed_load(seed):
    """Pareto-like loads (a few heavy components): the most loaded worker carries at most the
    mean + the heaviest component; and with many light components, at most 1.25 x the mean."""
    rng = random.Random(seed)
    g = random_graph(rng, n_rel=400, n_tok=2000)
    loads = {r: rng.paretovariate(1.2) for r in g}
    for k in (2, 3, 4, 6):
        p = plan(g, k, loads=loads)
        assert max(p.loads) <= balance_bound(p, k) + 1e-9
        assert abs(sum(p.loads) - sum(loads.values())) < 1e-6
    light = {f"x{i}": [f"y{i}a", f"y{i}b"] for i in range(800)}
    light_loads = {r: rng.paretovariate(3.0) for r in light}
    for k in (2, 4, 6):
        p = plan(light, k, loads=light_loads)
        assert max(p.loads) <= 1.25 * sum(p.loads) / k


def test_a_component_too_big_for_one_worker_stays_whole():
    g = {f"r{i}": [f"t{i}", f"t{i + 1}"] for i in range(50)}  # one chain
    g["lone"] = ["z"]
    p = plan(g, 4)
    assert len({p.worker_of[f"r{i}"] for i in range(50)}) == 1
    assert p.worker_of["lone"] != p.worker_of["r0"]


def test_estimate_uses_measurements_then_the_median_rate_per_token():
    g = {"a": ["1", "2"], "b": ["3", "4"], "c": ["5", "6", "7", "8"], "d": []}
    est = estimate_loads(g, {"a": 100.0, "b": 300.0})
    assert est["a"] == 100.0 and est["b"] == 300.0
    assert est["c"] == 4 * 100.0  # median per-token rate (50, 150) = 100
    assert 0 < est["d"] < 10
    assert estimate_loads(g)["c"] == 4.0  # no measurement: the number of tokens


def test_previous_workers_out_of_range_are_reassigned():
    g = {"a": ["1"], "b": ["2"]}
    p = plan(g, 2, previous={"a": 5, "b": 1})
    check_partition(g, p.worker_of, 2)
    assert p.worker_of["b"] == 1 and "a" in p.new


def test_a_relationship_that_comes_back_goes_back_to_its_last_worker():
    g = {f"r{i}": [f"t{i}"] for i in range(8)}
    p0 = plan(g, 4)
    gone = {r: t for r, t in g.items() if r != "r3"}
    p1 = plan(gone, 4, previous=p0.worker_of)
    assert p1.left == {"r3": p0.worker_of["r3"]}
    p2 = plan(g, 4, previous=p1.worker_of, hint=p1.left)
    assert p2.worker_of["r3"] == p0.worker_of["r3"] and p2.new == {"r3": p0.worker_of["r3"]}
