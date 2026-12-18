"""The slow REST sweep of shed relationships (apab.observe.sweep): batching, pacing, back-off,
the throwaway books, obs_sweep rows and promotion to the controller. A fake HTTP client; no
network."""

from __future__ import annotations

import asyncio

import pytest

from apab.config import ControllerSettings, Settings
from apab.models import BookSnapshot, Level
from apab.observe.controller import PRE_S2_RULES, Controller, RelInput, Signals
from apab.observe.gap import Gap
from apab.observe.store import ObservationStore
from apab.observe.sweep import Sweep, SweepTarget
from apab.polymarket.books import OrderBookStore
from apab.polymarket.http import ApiError


class FakeClock:
    def __init__(self) -> None:
        self.t = 100.0
        self.slept: list[float] = []

    def __call__(self) -> float:
        return self.t

    async def sleep(self, s: float) -> None:
        self.slept.append(s)
        self.t += s


class FakeClob:
    """``get_books`` like ``ClobPublicClient``: answers from ``asks`` (token -> (price, size)),
    or raises the queued errors first."""

    def __init__(self, asks: dict[str, tuple[float, float]], clock: FakeClock, ts_ms: int = 1_000) -> None:
        self.asks = asks
        self.clock = clock
        self.ts_ms = ts_ms
        self.calls: list[tuple[float, list[str]]] = []
        self.errors: list[ApiError] = []

    async def get_books(self, token_ids):
        self.calls.append((self.clock(), list(token_ids)))
        if self.errors:
            raise self.errors.pop(0)
        return {t: BookSnapshot(t, (), (Level(*self.asks[t]),), exchange_ts_ms=self.ts_ms)
                for t in token_ids if t in self.asks}


def pair_gap(a: str, b: str):
    """A pair whose two YES asks cover every world: gap = ask(a) + ask(b) - 1."""

    def gap(fresh):
        x, y = fresh(a), fresh(b)
        if x is None or y is None:
            return None
        return Gap(x.asks[0].price + y.asks[0].price - 1.0, (a, b), min(x.asks[0].size, y.asks[0].size))

    return gap


def target(rid: str, a: str, b: str) -> SweepTarget:
    return SweepTarget(rid, (a, b), pair_gap(a, b))


def make(asks, *, wall=lambda: 5_000, **kw):
    clock = FakeClock()
    clob = FakeClob(asks, clock)
    kw.setdefault("sleep", clock.sleep)
    sw = Sweep(clob, wall_ms=wall, clock=clock, **kw)
    return sw, clob, clock


ASKS = {f"t{i}": (0.5, 10.0 * (i + 1)) for i in range(10)}


async def test_batches_are_whole_relationships_rotating_in_id_order():
    sw, clob, _clock = make(ASKS, batch_tokens=4)
    sw.set_targets([target("C", "t4", "t5"), target("A", "t0", "t1"), target("B", "t2", "t3"),
                    target("D", "t5", "t6")])
    seen = []
    for _ in range(4):
        res = await sw.sweep_once()
        seen.append([r.rid for r in res])
    assert seen == [["A", "B"], ["C", "D"], ["A", "B"], ["C", "D"]]
    assert clob.calls[1][1] == ["t4", "t5", "t6"]  # a shared token is asked once
    # new targets: the rotation goes on after the last relationship swept (D)
    sw.set_targets([target("B", "t2", "t3"), target("E", "t7", "t8"), target("F", "t0", "t9")])
    assert [t.rid for t in sw.next_batch()] == ["E", "F"]
    # a relationship larger than the batch still goes, alone
    sw.set_targets([SweepTarget("G", tuple(f"t{i}" for i in range(6)), lambda f: None)])
    assert [t.rid for t in sw.next_batch()] == ["G"]


async def test_pacing_at_most_requests_per_s():
    sw, clob, clock = make(ASKS, requests_per_s=2.0, batch_tokens=2)
    sw.set_targets([target(f"R{i}", f"t{i}", f"t{i + 1}") for i in range(5)])
    for _ in range(6):
        await sw.sweep_once()
    times = [t for t, _ in clob.calls]
    assert [round(b - a, 9) for a, b in zip(times, times[1:], strict=False)] == [0.5] * 5
    # time spent elsewhere counts towards the pace
    clock.t += 2.0
    await sw.sweep_once()
    assert clob.calls[-1][0] == pytest.approx(times[-1] + 2.0)


async def test_backoff_on_429_and_5xx_retries_the_same_batch_and_resets():
    sw, clob, clock = make(ASKS, requests_per_s=2.0, batch_tokens=2, backoff_base_s=1.0, backoff_max_s=4.0)
    sw.set_targets([target("A", "t0", "t1"), target("B", "t2", "t3")])
    clob.errors = [ApiError(429, "slow down"), ApiError(503, "x"), ApiError(None, "reset"), ApiError(500, "x")]
    for _ in range(4):
        assert await sw.sweep_once() is None
    res = await sw.sweep_once()
    assert [r.rid for r in res] == ["A"]  # the same batch, retried
    times = [t for t, _ in clob.calls]
    assert [b - a for a, b in zip(times, times[1:], strict=False)] == [1.0, 2.0, 4.0, 4.0]  # doubling, capped
    assert sw.backoff_s == 0.0 and sw.n["backoffs"] == 4
    await sw.sweep_once()
    assert clob.calls[-1][0] - clob.calls[-2][0] == 0.5  # back to the normal pace
    # a refusal (4xx other than 429) skips the batch without backing off
    clob.errors = [ApiError(400, "bad")]
    assert await sw.sweep_once() is None
    assert sw.backoff_s == 0.0 and sw.n["skipped"] == 1
    assert [r.rid for r in await sw.sweep_once()] == ["B"]
    assert clock.slept and max(clock.slept) <= 4.0


async def test_books_stay_in_a_throwaway_store_and_results_are_recorded(tmp_path):
    live = OrderBookStore()
    store = ObservationStore(tmp_path / "observe.db")
    asks = {"a": (0.40, 100.0), "b": (0.58, 30.0), "c": (0.70, 5.0), "d": (0.50, 5.0)}
    sw, clob, _clock = make(asks, store=store, session_id=3, promote_gap=0.03)
    sw.set_targets([target("NEAR", "a", "b"), target("FAR", "c", "d"), target("MISSING", "a", "zz")])
    res = {r.rid: r for r in await sw.sweep_once()}
    assert res["NEAR"].gap == pytest.approx(-0.02) and res["NEAR"].size == 30.0
    assert res["FAR"].gap == pytest.approx(0.20)
    assert res["MISSING"].gap is None and res["MISSING"].book_age_ms == 4_000
    assert res["NEAR"].book_age_ms == 4_000  # wall 5000 - exchange ts 1000
    assert live.tokens() == set()  # the live store never sees a REST book
    store.flush()
    rows = store.query("SELECT rid, gap, size, book_age_ms, session_id FROM obs_sweep ORDER BY rid")
    assert [(r["rid"], r["gap"] is None, r["session_id"]) for r in rows] == [
        ("FAR", False, 3), ("MISSING", True, 3), ("NEAR", False, 3)]
    assert sw.take_promotions() == [("NEAR", pytest.approx(-0.02), 30.0)]
    assert sw.take_promotions() == []
    store.close()


async def test_a_failing_gap_function_is_counted_not_fatal():
    sw, _clob, _clock = make(ASKS)

    def boom(fresh):
        raise RuntimeError("x")

    sw.set_targets([SweepTarget("A", ("t0",), boom), target("B", "t1", "t2")])
    res = await sw.sweep_once()
    assert [(r.rid, r.gap is None) for r in res] == [("A", True), ("B", False)]
    assert sw.n["gap_errors"] == 1


async def test_idle_when_nothing_is_shed():
    sw, clob, clock = make(ASKS, idle_s=5.0)
    stop = asyncio.Event()
    calls = 0

    async def sleep(s):
        nonlocal calls
        calls += 1
        clock.t += s
        if calls >= 3:
            stop.set()

    sw.sleep = sleep
    assert sw.idle and await sw.sweep_once() is None
    await sw.run(stop)
    assert clob.calls == [] and calls == 3
    # targets arriving end an idle wait at once (the sleep would last an hour)
    sw2, clob2, _c = make(ASKS, idle_s=3600.0, sleep=asyncio.sleep)
    task = asyncio.create_task(sw2.run())
    await asyncio.sleep(0.01)
    sw2.set_targets([target("A", "t0", "t1")])
    for _ in range(100):
        if clob2.calls:
            break
        await asyncio.sleep(0.01)
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)
    assert clob2.calls


def test_from_settings_respects_the_clients_chunk():
    s = Settings.model_validate({"observe": {"controller": {"sweep_requests_per_s": 4.0, "sweep_batch_tokens": 80}}})

    class Client:
        books_chunk_size = 50

    sw = Sweep.from_settings(s, Client(), wall_ms=lambda: 0)
    assert sw.interval_s == 0.25 and sw.batch_tokens == 50


async def test_sweep_promotion_reaches_the_controller_at_the_next_period():
    c = Controller(ControllerSettings(**{**PRE_S2_RULES, "min_shed_s": 300}), cpu_per_msg=1e-3)
    rels = [RelInput("P", frozenset({"p"}), panel=True), RelInput("A", frozenset({"a1", "a2"}), gap=0.0, size_usd=1.0),
            RelInput("B", frozenset({"b1", "b2"}), gap=0.1, size_usd=1.0)]
    rates = dict.fromkeys(["p", "a1", "a2", "b1", "b2"], 100.0)
    for i in range(2):
        c.step(Signals(ts_ms=i * 5000, wait_ms=1200.0), rels, rates)  # (the process's own wait)
    assert c.shed_ids() == ["B"]
    sw, _clob, _clock = make({"b1": (0.45, 50.0), "b2": (0.54, 50.0)})
    sw.set_targets([target(rid, *sorted(next(r.tokens for r in rels if r.rid == rid))) for rid in c.shed_ids()])
    await sw.sweep_once()
    c.promote(sw.take_promotions())
    d = c.step(Signals(ts_ms=10_000, wait_ms=100.0), rels, rates)
    assert [(a.kind, a.rid, a.reason) for a in d.actions] == [("readd", "B", "promote")]
    assert sw.next_batch() and c.shed_ids() == []
