"""A CLOB check is applied as soon as its answer arrives (fees merged in place, the observer
told, or the market excluded), not at the next reload; the package exports."""

from __future__ import annotations

import asyncio
import dataclasses

from test_observe_runtime import FakeClob, FakeObserver, build, clob_record, no_trading, stop, wait_for  # noqa: F401

import apab.observe as observe_pkg


class CheckingObserver(FakeObserver):
    def __init__(self, *a, **kw):
        super().__init__(*a, **kw)
        self.check_calls: list[tuple[str, int | None]] = []

    def set_market_check(self, cid, fetched_ms):
        self.check_calls.append((cid, fetched_ms))


class GatedClob(FakeClob):
    """Answers at once, except ``slow``, which waits for ``release`` (so the batch - and the
    reload its end would wake - cannot finish meanwhile)."""

    def __init__(self, records, slow: str):
        super().__init__(records)
        self.slow, self.release = slow, asyncio.Event()

    async def get_market_info(self, cid):
        if cid == self.slow:
            await self.release.wait()
        return await super().get_market_info(cid)


async def test_each_clob_answer_is_applied_at_once_not_at_the_next_reload(tmp_path, no_trading):  # noqa: F811
    records = {c: clob_record(c) for c in ("0xa1", "0xa2", "0xa3", "0xb1", "0xb2", "0xc1", "0xc2")}
    records["0xa1"] = dataclasses.replace(records["0xa1"], fee_rate=0.02, fee_exponent=1.0)  # the CLOB charges fees
    records["0xb2"] = clob_record("0xb2", wrong=True)  # contradicts the catalog
    clob = GatedClob(records, slow="0xc2")
    box = build(tmp_path, clob=clob)
    observers: list[CheckingObserver] = []

    def observer_factory(settings, db, store, *, session_id):
        box.observer = CheckingObserver(settings, db, store, session_id=session_id)
        observers.append(box.observer)
        return box.observer

    box.rt._observer_factory = observer_factory
    rt = box.rt
    task = asyncio.create_task(rt.run())
    try:
        await wait_for(lambda: box.observer is not None and len(clob.info_calls) >= 6, task)
        await wait_for(lambda: {c for c, _ in box.observer.check_calls} >= {"0xa1", "0xa2", "0xa3", "0xb1"}, task)
        assert rt.stats.reloads == 0 and not clob.release.is_set()  # the batch is still running
        checked = dict(box.observer.check_calls)
        assert "0xb2" not in checked and all(isinstance(v, int) for v in checked.values())
        assert {c: rt.market_checks[c] for c in checked} == checked
        a1 = rt.universe.markets["0xa1"]  # the object the evaluators hold
        assert (a1.fees_enabled, a1.fee_rate) == (True, 0.02)
        assert any(ev.markets.get("0xa1") is a1 for ev in rt.evaluators.values())
        b2 = rt.universe.markets["0xb2"]
        assert not b2.tradeable and "0xb2" in rt.market_problems and "0xb2" not in rt.market_checks
        assert box.observer.checks["0xa1"] is None  # what the last reload passed: never checked then
    finally:
        clob.release.set()
        await stop(box, task)


def test_observe_package_exports_the_hook_implementations():
    from apab.observe.landscape import Landscape
    from apab.observe.virtual import VirtualPositions, sell_proceeds

    assert observe_pkg.Landscape is Landscape and observe_pkg.VirtualPositions is VirtualPositions
    assert observe_pkg.sell_proceeds is sell_proceeds
    assert {"Landscape", "VirtualPositions", "sell_proceeds"} <= set(observe_pkg.__all__)
