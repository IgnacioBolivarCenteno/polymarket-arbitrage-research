"""The universe reload of a worker rebuilds only when its inputs changed (apab.observe.runtime
``_reload_stamp``): a 5-minute rebuild every time would hold each worker's loop for 0.5-1.5 s, in all
workers at once. Recorded rows stay what a full rebuild records; the workers' periods are spread."""

from __future__ import annotations

import asyncio
import logging
import sqlite3
import threading

import pytest

from apab.observe.stall_bench import StallBench, synthetic_catalog
from apab.runtime.core import RuntimeCore


@pytest.fixture()
def worker(tmp_path):
    synthetic_catalog(tmp_path / "apab.db", 120)
    bench = StallBench(tmp_path, minutes=0.1, frames_per_s=10.0, overrides={"observe": {"max_markets": 10_000_000}},
                       reload_s=0.0)
    bench.worker = (0, 1)
    bench._build()
    yield bench
    bench.loop.close()
    bench.db.close()


def _universe_rows(rt) -> list[tuple]:
    rt.obs_store.flush()
    return [tuple(r) for r in sqlite3.connect(rt.db_path).execute(
        "SELECT * FROM obs_universe ORDER BY rowid").fetchall()]


def test_an_unchanged_reload_rebuilds_nothing_and_records_what_a_rebuild_records(worker):
    rt = worker.rt
    assert rt.role is not None and rt._last_reload_stamp is not None
    u, evaluators, rows = rt.universe, dict(rt.evaluators), _universe_rows(rt)
    threads: list[str] = []
    real = rt._prepare

    def prepare(*a, **kw):
        threads.append(threading.current_thread().name)
        return real(*a, **kw)

    rt._prepare = prepare
    tokens = worker.loop.run_until_complete(rt._load_universe())
    assert tokens == rt.subscribed and rt.universe is u and rt.evaluators == evaluators
    assert threads == [] and rt.reload_counts == {"rebuilt": 1, "unchanged": 1}
    assert _universe_rows(rt) == rows
    # a forced rebuild of the same inputs records nothing new either: the skip lost nothing
    rt._last_reload_stamp = None
    tokens2 = worker.loop.run_until_complete(rt._load_universe())
    assert tokens2 == tokens and set(rt.evaluators) == set(evaluators)
    assert threads == ["apab-reload"]  # the heavy part in a thread named for the stall recorder
    assert _universe_rows(rt) == rows and rt.reload_counts["rebuilt"] == 2


def test_a_catalog_commit_by_another_connection_rebuilds_with_its_reason(worker):
    rt = worker.rt
    other = sqlite3.connect(worker.catalog)
    with other:
        other.execute("UPDATE markets SET updated_at = updated_at || ' ' WHERE condition_id = "
                      "(SELECT min(condition_id) FROM markets)")
    other.close()
    worker.loop.run_until_complete(rt._load_universe())
    assert rt.reload_counts == {"rebuilt": 2, "unchanged": 0} and rt.reload_last_reason == "catalog"
    worker.loop.run_until_complete(rt._load_universe())
    assert rt.reload_counts["unchanged"] == 1


def test_a_new_assignment_resolved_market_or_pending_record_rebuilds(worker):
    rt = worker.rt
    loop = worker.loop
    store = rt.obs_store
    rid = sorted(rt.evaluators)[0]
    store.record_assignment(rt.role.session_id, rt._wall_ms(), [], {rid: "left"})
    loop.run_until_complete(rt._load_universe())
    assert rt.reload_last_reason == "assignment" and rid not in rt.evaluators
    cid = next(iter(next(iter(rt.evaluators.values())).markets))
    rt._resolved.add(cid)  # a market resolved: rebuilt at once (its tokens out, its relationships' members)
    loop.run_until_complete(rt._load_universe())
    assert rt.reload_last_reason == "resolved"
    rt._records_for_reload += 1
    loop.run_until_complete(rt._load_universe())
    assert rt.reload_last_reason == "clob_records"
    loop.run_until_complete(rt._load_universe())
    assert rt.reload_counts == {"rebuilt": 4, "unchanged": 1}


def test_a_resolution_with_another_change_rebuilds_at_once(worker):
    rt = worker.rt
    cid = next(iter(next(iter(rt.evaluators.values())).markets))
    rt._resolved.add(cid)
    rt._records_for_reload += 1
    worker.loop.run_until_complete(rt._load_universe())
    assert rt.reload_last_reason == "resolved,clob_records"


def test_the_one_process_and_time_screens_always_rebuild(worker):
    rt = worker.rt
    role = rt.role
    rt.role = None
    assert rt._reload_stamp() is None
    rt.role = role
    rt.settings = rt.settings.model_copy(update={"observe": rt.settings.observe.model_copy(
        update={"max_days_to_resolution": 30.0})})
    assert rt._reload_stamp() is None


def test_the_workers_reload_periods_are_spread_by_index():
    from apab.observe.runtime import reload_offset_s

    assert [reload_offset_s(i, 4, 300.0) for i in range(4)] == [0.0, 37.5, 75.0, 112.5]
    assert reload_offset_s(0, 1, 300.0) == 0.0 and reload_offset_s(2, 4, float("inf")) == 0.0


def test_the_reload_loop_waits_its_offset_first_and_after_a_wake():
    """The core's loop: the first period is longer by the offset, a wake waits the offset."""
    calls: list[float] = []

    class Core:
        reload_offset_s = 0.05
        reload_wake_delay_s = 0.05
        reload_interval_s = 0.1
        _reload_loop = RuntimeCore._reload_loop

        def __init__(self):
            self._reload_wake = asyncio.Event()

        async def _sleep(self, s):
            await asyncio.sleep(s)

        async def reload(self):
            calls.append(asyncio.get_running_loop().time())

    async def main():
        core = Core()
        t0 = asyncio.get_running_loop().time()
        task = asyncio.create_task(core._reload_loop())
        await asyncio.sleep(0.2)
        assert len(calls) == 1 and calls[0] - t0 >= 0.15  # 0.1 + 0.05
        core._reload_wake.set()
        t1 = asyncio.get_running_loop().time()
        await asyncio.sleep(0.08)
        assert len(calls) == 2 and calls[1] - t1 >= 0.05
        task.cancel()

    asyncio.run(main())


# ---------------------------------------------------------------- check_resolutions
class _M:
    def __init__(self, cid: str):
        self.condition_id, self.yes_token_id, self.no_token_id, self.closed = cid, cid + "y", cid + "n", False


class _Ev:
    def __init__(self, markets):
        self.markets = {m.condition_id: m for m in markets}


class _Core:
    _stop_trading_market = RuntimeCore._stop_trading_market
    _stop_trading_markets = RuntimeCore._stop_trading_markets

    def __init__(self, n: int):
        self.markets = [_M(f"c{i}") for i in range(n)]
        self.evaluators = {f"r{i}": _Ev(self.markets[i:i + 3]) for i in range(n)}
        self.markets_by_token = {t: m for m in self.markets for t in (m.yes_token_id, m.no_token_id)}
        self._resolved: set[str] = set()
        self._unsaved_resolved: set[str] = set()
        self.dirty: set[str] = set()
        self.saves = 0

    def _save_resolved(self):
        self.saves += 1
        self._unsaved_resolved.clear()

    def _mark_dirty(self, rids):
        self.dirty |= set(rids)


def test_many_markets_resolved_at_once_close_as_one_by_one_in_one_pass_and_one_line(caplog):
    caplog.set_level(logging.INFO)
    one, batch = _Core(300), _Core(300)
    items = [(f"c{i}", []) for i in range(0, 300, 3)] + [("", ["c7y"])]
    for cid, assets in items:
        one._stop_trading_market(cid, assets)
    caplog.clear()
    batch._stop_trading_markets(items)
    assert batch._resolved == one._resolved and batch.dirty == one.dirty
    assert [m.closed for m in batch.markets] == [m.closed for m in one.markets]
    assert batch.saves == 1 and one.saves == len(items)
    lines = [r for r in caplog.records if "resolved" in r.getMessage()]
    assert len(lines) == 1 and lines[0].getMessage().startswith(f"{len(items)} markets resolved")


def test_the_day_change_reads_the_days_rows_in_a_thread_and_writes_the_same_rows_after(tmp_path):
    """``daily_done`` runs in a thread named ``apab-daily-done``, not ON the loop through the store's
    lock (behind a long flush that would wait seconds), the rows following at a later tick."""
    from types import SimpleNamespace

    from apab.observe.runtime import ObserveRuntime
    from apab.observe.store import ObservationStore

    store = ObservationStore(tmp_path / "observe.db")
    real = store.daily_done
    seen: list[str] = []

    def daily_done(day):
        seen.append(threading.current_thread().name)
        return real(day)

    store.daily_done = daily_done
    rt = object.__new__(ObserveRuntime)
    market = SimpleNamespace(condition_id="0xa", yes_token_id="1", no_token_id="2", event_id=None, end_date=None)
    rt.obs_store, rt.feed, rt.store, rt.observer, rt.session_id = store, None, None, None, 1
    rt.universe = SimpleNamespace(event_liquidity={}, event_volume={}, event_tags={})
    rt.evaluators = {rid: SimpleNamespace(markets={"0xa": market}) for rid in ("r1", "r2")}
    rt.coverage = SimpleNamespace(covered=lambda rid: True)
    rt._error = lambda what: (_ for _ in ()).throw(AssertionError(what))
    day1 = 20_000 * 86_400_000

    async def main():
        rt._daily_traits(day1 + 1000)
        assert real(day1) == set()  # not yet: the query runs in its thread
        while rt._daily_done is None:
            await asyncio.sleep(0.01)
            rt._daily_traits(day1 + 2000)
        rt._daily_traits(day1 + 3000)

    asyncio.run(main())
    assert seen == ["apab-daily-done"] and real(day1) == {"r1", "r2"}
    store.close()
