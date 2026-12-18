"""The evaluation pass's scheduling (apab.observe.eval_sched): oldest first, yielding by time,
a re-marked relationship keeping its first dirty time, and lateness recorded as it was."""

from __future__ import annotations

import asyncio

import pytest

from apab.observe.eval_sched import PassStats, eval_order, run_pass


def test_the_order_is_oldest_first_then_by_id_and_the_unstamped_last():
    since = {"c": 1.0, "a": 3.0, "b": 1.0, "z": 0.5}
    assert eval_order({"a", "b", "c", "z", "y", "x"}, since) == ["z", "b", "c", "a", "x", "y"]
    assert eval_order(set(), since) == []


class FakeClock:
    def __init__(self):
        self.t = 0.0

    def __call__(self) -> float:
        return self.t


def _run(order, cost_s: float, budget_s: float, pending=None):
    clock = FakeClock()
    trace: list[tuple[str, float]] = []
    stats = PassStats()

    async def evaluate(rid: str) -> None:
        trace.append((rid, clock.t))
        clock.t += cost_s

    async def give() -> None:
        trace.append(("<yield>", clock.t))

    n = asyncio.run(run_pass(order, evaluate, budget_s=budget_s, clock=clock, yield_=give, stats=stats,
                             pending=pending))
    return n, trace, stats


def test_the_pass_yields_by_time_not_after_every_relationship():
    # 1 ms each, a 2 ms budget: a yield after every second evaluation (the one crossing it included)
    n, trace, stats = _run([f"r{i}" for i in range(6)], 0.001, 0.002)
    assert n == 6
    assert [x for x, _t in trace] == ["r0", "r1", "<yield>", "r2", "r3", "<yield>", "r4", "r5", "<yield>"]
    assert stats.yields == 3 and stats.passes == 1 and stats.evaluated == 6
    assert stats.longest_hold_ms == pytest.approx(2.0)
    # budget 0: a yield after every relationship
    _n, trace0, _s = _run(["a", "b"], 0.001, 0.0)
    assert [x for x, _t in trace0] == ["a", "<yield>", "b", "<yield>"]
    # one slow evaluation: it alone crosses the budget, the yield comes right after it
    _n, trace1, st1 = _run(["slow", "x"], 0.010, 0.002)
    assert [x for x, _t in trace1] == ["slow", "<yield>", "x", "<yield>"] and st1.longest_hold_ms == pytest.approx(10.0)


def test_neither_side_starves_the_feed_runs_at_every_yield_and_the_pass_goes_on():
    """A real event loop: frames scheduled while the pass runs are handled at its next yield
    (at most one budget late), and the pass resumes after one turn of the feed."""

    async def main():
        loop = asyncio.get_running_loop()
        seen: list[str] = []

        def frame(i: int) -> None:
            seen.append(f"f{i}")

        async def evaluate(rid: str) -> None:
            seen.append(rid)
            if rid == "r0":
                for i in range(3):
                    loop.call_soon(frame, i)  # frames that arrive meanwhile

        await run_pass(["r0", "r1", "r2"], evaluate, budget_s=10.0)  # a budget never crossed: no yield
        no_yield = list(seen)
        seen.clear()
        await asyncio.sleep(0)
        seen.clear()
        await run_pass(["r0", "r1", "r2"], evaluate, budget_s=0.0)
        return no_yield, seen

    no_yield, yielding = asyncio.run(main())
    assert no_yield == ["r0", "r1", "r2"]  # the frames waited for the end of the pass
    assert yielding[:5] == ["r0", "f0", "f1", "f2", "r1"]  # handled at the first yield, then the pass goes on


def test_a_relationship_evaluated_now_leaves_the_next_pass_but_keeps_nothing_stale():
    nxt = {"b", "q"}
    n, trace, stats = _run(["a", "b", "c"], 0.001, 1.0, pending=lambda: nxt)
    assert n == 3 and nxt == {"q"} and stats.dropped_repeats == 1


# ------------------------------------------------------------------------------- in the runtime
def _runtime(tmp_path, slice_ms: float = 2.0):
    from test_observe_runtime import Clocks, build

    clocks = Clocks()
    box = build(tmp_path, clock=lambda: clocks.mono, wall_ms=lambda: clocks.wall, tick_interval_s=1.0,
                observe={"eval_slice_ms": slice_ms})
    rt = box.rt
    rt._open_session()
    evaluated: list[tuple[str, float]] = []
    rt.observer.observe = lambda rid, store, **kw: evaluated.append((rid, clocks.mono))
    rt.evaluators = {r: object() for r in ("r1", "r2", "r3")}
    rt._token_rels = {"t1": {"r1"}, "t2": {"r2"}, "t3": {"r3"}}
    return rt, clocks, evaluated


def test_the_runtime_evaluates_oldest_first_and_records_the_lateness_from_the_first_change(tmp_path):
    rt, clocks, evaluated = _runtime(tmp_path)
    assert rt._eval_slice_s == pytest.approx(0.002)
    rt._on_book_change("t3")  # first change of r3 at t = 0
    clocks.advance(0.010)
    rt._on_book_change("t1")  # r1 at 10 ms
    clocks.advance(0.010)
    rt._on_book_change("t3")  # r3 changes again while it waits: it keeps its first dirty time
    rt._on_book_change("t2")  # r2 at 20 ms
    first = rt._dirty_since["r3"]
    assert first == pytest.approx(clocks.mono - 0.020)
    clocks.advance(0.480)  # the pass runs 500 ms after r3's first change

    async def one_pass():
        task = asyncio.ensure_future(rt._eval_loop())
        while len(evaluated) < 3:
            await asyncio.sleep(0)
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    asyncio.run(one_pass())
    assert [r for r, _t in evaluated] == ["r3", "r1", "r2"]  # oldest first (by id: r1, r2, r3)
    # recorded lateness: from each one's FIRST unevaluated change to its evaluation (fake clock)
    p50, p95, n = rt.load.current_lag()
    assert n == 3
    assert sorted(rt.load._lag) == pytest.approx([0.480, 0.490, 0.500])
    assert not rt._dirty_since and rt.eval_sched.passes == 1
    assert rt.status()["eval_sched"]["slice_ms"] == pytest.approx(2.0)


def test_the_lateness_is_recorded_the_same_with_the_loop_before_s2(tmp_path):
    """The same marks evaluated by ``RuntimeCore._eval_loop`` (sorted by id, a yield after each):
    another order, the same recorded lateness per relationship (each from its first change)."""
    from apab.runtime.core import RuntimeCore

    rt, clocks, evaluated = _runtime(tmp_path)
    rt._on_book_change("t3")
    clocks.advance(0.010)
    rt._on_book_change("t1")
    clocks.advance(0.010)
    rt._on_book_change("t3")
    rt._on_book_change("t2")
    clocks.advance(0.480)

    async def one_pass():
        task = asyncio.ensure_future(RuntimeCore._eval_loop(rt))
        while len(evaluated) < 3:
            await asyncio.sleep(0)
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    asyncio.run(one_pass())
    assert [r for r, _t in evaluated] == ["r1", "r2", "r3"]
    assert sorted(rt.load._lag) == pytest.approx([0.480, 0.490, 0.500])
