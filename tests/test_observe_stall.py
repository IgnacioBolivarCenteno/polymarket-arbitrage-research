"""The stall recorder (apab.observe.stall): a blocked loop gives ONE loop_stall event naming
the blocking function and the job; the hourly cap; gc timing; the status fields; TimedJob."""

from __future__ import annotations

import asyncio
import gc
import logging
import time

import pytest

from apab.observe.stall import StallRecorder, TimedJob, describe_stack


def _block_for(seconds: float) -> None:
    """A function that holds the event loop (pure Python, so the watchdog can sample it)."""
    end = time.perf_counter() + seconds
    x = 0
    while time.perf_counter() < end:
        x += 1


def _events(caplog, name: str) -> list[logging.LogRecord]:
    return [r for r in caplog.records if getattr(r, "event", None) == name]


async def _run_with(rec: StallRecorder, body) -> None:
    rec.start()
    try:
        await asyncio.sleep(0.12)  # a few heartbeats first
        await body()
        await asyncio.sleep(0.25)  # the loop turns again: the event is logged
    finally:
        rec.stop()


def test_a_blocked_loop_logs_one_stall_event_with_the_blocking_function(caplog):
    caplog.set_level(logging.WARNING, logger="apab.observe.stall")
    rec = StallRecorder(150, poll_s=0.02)

    async def body():
        _block_for(0.6)

    asyncio.run(_run_with(rec, body))
    stalls = _events(caplog, "loop_stall")
    assert len(stalls) == 1
    ev = stalls[0]
    assert 450 <= ev.stall_ms <= 3000  # generous: a slow CI machine
    assert ev.samples >= 1
    assert any("_block_for" in f for f in ev.frames)
    st = rec.status()
    assert st["session"]["count"] == 1 and st["last_hour"]["count"] == 1
    assert st["last_hour"]["worst_ms"] == ev.stall_ms
    assert st["causes"][0]["n"] == 1
    assert st["last"]["stall_ms"] == ev.stall_ms
    assert rec.take_period_worst() == ev.stall_ms and rec.take_period_worst() is None


def test_short_blocks_under_the_threshold_log_nothing(caplog):
    caplog.set_level(logging.WARNING, logger="apab.observe.stall")
    rec = StallRecorder(400, poll_s=0.02)

    async def body():
        for _ in range(3):
            _block_for(0.05)
            await asyncio.sleep(0.06)

    asyncio.run(_run_with(rec, body))
    assert _events(caplog, "loop_stall") == []
    assert rec.status()["session"]["count"] == 0


def test_the_job_of_a_periodic_runner_is_named(caplog):
    """The ``name`` of RuntimeCore._periodic on the loop thread's stack names the job."""
    caplog.set_level(logging.WARNING, logger="apab.observe.stall")
    rec = StallRecorder(150, poll_s=0.02)

    async def _periodic(name, job):  # the same function name as RuntimeCore._periodic
        await job()

    async def slow_job():
        _block_for(0.5)

    async def body():
        await _periodic("landscape_test", slow_job)

    asyncio.run(_run_with(rec, body))
    (ev,) = _events(caplog, "loop_stall")
    assert ev.job == "landscape_test" and ev.cause == "landscape_test"


def test_the_hourly_cap_counts_the_rest(caplog):
    caplog.set_level(logging.WARNING, logger="apab.observe.stall")
    rec = StallRecorder(100, poll_s=0.02, lines_per_hour=2)

    async def body():
        for _ in range(4):
            _block_for(0.25)
            await asyncio.sleep(0.15)

    asyncio.run(_run_with(rec, body))
    assert len(_events(caplog, "loop_stall")) == 2
    st = rec.status()
    assert st["session"]["count"] == 4 and st["suppressed"] == 2


def test_a_garbage_collection_inside_a_stall_is_named(caplog):
    caplog.set_level(logging.WARNING, logger="apab.observe.stall")
    rec = StallRecorder(100, poll_s=0.02)
    junk = [[i] for i in range(300_000)]  # a heap that takes a while to traverse

    async def body():
        t = time.perf_counter()
        while time.perf_counter() - t < 0.3:
            gc.collect(2)

    asyncio.run(_run_with(rec, body))
    del junk
    (ev,) = _events(caplog, "loop_stall")
    assert ev.gc and all(g["gen"] == 2 and g["loop_thread"] for g in ev.gc)
    assert ev.gc_ms > 0
    assert rec.status()["gc"]["gen2"]["n"] >= 1


def test_off_when_the_threshold_is_zero():
    rec = StallRecorder(0)

    async def body():
        rec.start()
        assert not rec.started
        _block_for(0.05)

    asyncio.run(body())
    assert rec.status()["enabled"] is False


def test_describe_stack_names_the_outermost_coroutine():
    seen = {}

    async def _eval_loop():
        import sys  # noqa: PLC0415

        seen["d"] = describe_stack(sys._getframe())

    asyncio.run(_eval_loop())
    frames, job = seen["d"]
    assert job == "evaluate"
    assert frames[0].endswith(f":_eval_loop:{frames[0].rsplit(':', 1)[1]}")


def test_timed_job_measures_the_time_held_not_the_time_waited():
    async def job():
        _block_for(0.12)
        await asyncio.sleep(0.3)  # waiting: the loop is free
        _block_for(0.05)
        return 7

    async def main():
        t = TimedJob(job())
        assert await t == 7
        return t

    t = asyncio.run(main())
    assert 0.15 <= t.held_s < 0.3
    assert t.wall_s >= 0.45


def test_timed_job_passes_exceptions_and_cancellation():
    async def boom():
        await asyncio.sleep(0)
        raise ValueError("x")

    async def forever():
        await asyncio.sleep(10)

    async def main():
        with pytest.raises(ValueError):
            await TimedJob(boom())
        task = asyncio.ensure_future(_await(TimedJob(forever())))
        await asyncio.sleep(0.01)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    async def _await(t):
        return await t

    asyncio.run(main())


def test_job_slow_is_logged_when_a_job_held_the_loop(caplog):
    caplog.set_level(logging.WARNING, logger="apab.observe.stall")
    rec = StallRecorder(250)

    async def main():
        rec.start()
        try:
            rec.job_held("status", 0.05, 0.5)  # waited, did not hold: nothing
            rec.job_held("status", 0.3, 0.35)
        finally:
            rec.stop()

    asyncio.run(main())
    (ev,) = _events(caplog, "job_slow")
    assert ev.job == "status" and ev.held_ms == 300.0
    assert rec.status()["jobs_slow"] == {"status": {"n": 1, "worst_ms": 300.0}}


# ------------------------------------------------------------------------------------- the gc policy


def test_gc_freeze_collects_freezes_and_stops_automatic_full_collections():
    from apab.observe.stall import FULL_GC_OFF, YOUNG_THRESHOLDS, GcFreeze  # noqa: PLC0415

    before = gc.get_threshold()
    now = [100.0]
    pol = GcFreeze(True, 3600.0, clock=lambda: now[0])
    assert not pol.maybe()  # not armed: the start-up runs
    pol.arm()
    assert pol.maybe()
    assert gc.get_freeze_count() > 0 and gc.get_threshold() == (*YOUNG_THRESHOLDS, FULL_GC_OFF)
    assert pol.freezes == 1 and pol.status()["automatic_full"] is False
    assert not pol.maybe()
    now[0] += 3600.0
    assert pol.maybe() and pol.freezes == 2  # the deliberate full collection
    pol.stop()
    assert gc.get_threshold() == before
    gc.unfreeze()


def test_gc_freeze_off_does_nothing():
    from apab.observe.stall import GcFreeze  # noqa: PLC0415

    before = gc.get_threshold()
    pol = GcFreeze(False, 3600.0)
    pol.arm()
    assert not pol.maybe() and gc.get_freeze_count() == 0 and gc.get_threshold() == before


def test_without_a_deliberate_interval_one_freeze_only():
    from apab.observe.stall import GcFreeze  # noqa: PLC0415

    now = [0.0]
    pol = GcFreeze(True, 0.0, clock=lambda: now[0])
    pol.arm()
    assert pol.maybe()
    now[0] += 1e9
    assert not pol.maybe() and pol.freezes == 1
    pol.stop()
    gc.unfreeze()


def test_the_freeze_changes_nothing_recorded(tmp_path):
    """The synthetic replay of the replay benchmark (pinned digest) records the same rows with
    the gc policy on (it freezes once the start-up gap closed) and off."""
    from test_observe_replay_bench import SYNTHETIC_DIGEST, run, seed_catalog, write_recording  # noqa: PLC0415

    archive, catalog = tmp_path / "archive", tmp_path / "apab.db"
    seed_catalog(catalog)
    write_recording(archive)
    rp_on, on = run((archive, catalog), tmp_path / "on", observe={"gc_freeze": True})
    assert rp_on.rt.gc_freeze.freezes >= 1
    gc.unfreeze()
    rp_off, off = run((archive, catalog), tmp_path / "off", observe={"gc_freeze": False})
    assert rp_off.rt.gc_freeze.freezes == 0
    assert on.digest == off.digest == SYNTHETIC_DIGEST
    st = rp_on.rt.status_publisher.snapshot()
    assert st["stall"]["gc_freeze"]["freezes"] >= 1 and st["stall"]["threshold_ms"] == 250.0


def test_the_coordinator_merges_the_workers_stalls():
    from apab.observe.status import merge_stalls  # noqa: PLC0415

    a = {"last_hour": {"count": 2, "worst_ms": 400.0}, "session": {"count": 5, "worst_ms": 900.0},
         "causes": [{"cause": "gc2", "n": 4, "worst_ms": 900.0}, {"cause": "status", "n": 1, "worst_ms": 300.0}]}
    b = {"last_hour": {"count": 1, "worst_ms": 700.0}, "session": {"count": 1, "worst_ms": 700.0},
         "causes": [{"cause": "gc2", "n": 1, "worst_ms": 700.0}]}
    m = merge_stalls({0: a, 1: b, 2: {}})
    assert m["last_hour"] == {"count": 3, "worst_ms": 700.0, "worst_worker": 1}
    assert m["session"] == {"count": 6, "worst_ms": 900.0, "worst_worker": 0}
    assert m["causes"][0] == {"cause": "gc2", "n": 5, "worst_ms": 900.0}


def test_the_controller_signals_carry_the_worst_stall_only_when_there_is_one():
    from apab.observe.controller import Signals  # noqa: PLC0415

    assert "stall_ms" not in Signals(ts_ms=1).as_dict()  # rows without a recorder: as before
    assert Signals(ts_ms=1, stall_ms=512.0).as_dict()["stall_ms"] == 512.0


def test_the_doctor_warns_on_a_stall_at_the_backlog_mark():
    from apab.observe.doctor import WARN, check_stalls  # noqa: PLC0415

    assert check_stalls({}) == []
    ok = check_stalls({"stall": {"last_hour": {"count": 3, "worst_ms": 180.0}, "causes": []}})
    assert ok[0].name == "loop_stall" and ok[0].level != WARN
    (warn,) = check_stalls({"stall": {"last_hour": {"count": 1, "worst_ms": 1200.0, "worst_worker": 2},
                                      "causes": [{"cause": "gc2", "n": 1, "worst_ms": 1200.0}]}})
    assert warn.level == WARN and "worker 2" in warn.detail and "gc2 x1" in warn.detail


def test_the_stall_bench_times_every_job_on_a_small_synthetic_universe(tmp_path):
    """The offline reproduction tool (apab.observe.stall_bench): a synthetic catalog, synthetic
    frames through the real pipeline, every job and collection timed; no network."""
    from apab.observe.stall_bench import StallBench, synthetic_catalog  # noqa: PLC0415

    info = synthetic_catalog(tmp_path / "apab.db", 60)
    assert info["markets"] == 60 and info["relationships"] >= 10
    b = StallBench(tmp_path, minutes=0.5, frames_per_s=50, overrides={"observe": {"max_markets": 1000}},
                   sample_every_min=0.25, reload_s=20.0)
    rep = b.run_bench()
    gc.unfreeze()
    assert rep["frames"] > 1000 and rep["universe"]["tokens"] == 120
    for job in ("tick", "flush", "status", "evaluate", "reload_install", "tick.observer", "status.loop_part"):
        assert rep["jobs"][job]["n"] >= 1, job
    assert {"gen0", "gen1", "gen2"} <= set(rep["gc"]) and rep["samples"]
    assert rep["gc_freeze"]["freezes"] >= 1 and rep["leaked"] >= 0


def test_the_rest_resync_yields_to_the_loop_between_slices(monkeypatch):
    """A worker's 30,000 REST books are applied RESYNC_SLICE at a time, other tasks running in
    between, every book applied (in one go they hold the loop 1-1.5 s every 4 minutes)."""
    from types import SimpleNamespace  # noqa: PLC0415

    import apab.observe.runtime as rtmod  # noqa: PLC0415
    from apab.models import BookSnapshot, Level  # noqa: PLC0415
    from apab.polymarket.books import OrderBookStore  # noqa: PLC0415

    monkeypatch.setattr(rtmod, "RESYNC_SLICE", 3)
    tokens = [f"t{i}" for i in range(10)]
    books = {t: BookSnapshot(t, (Level(0.4, 5.0),), (Level(0.6, 5.0),), exchange_ts_ms=1) for t in tokens}

    class Clob:
        async def get_books(self, toks):
            return {t: books[t] for t in toks}

    fake = SimpleNamespace(_rest_tokens=lambda: list(tokens), stats=SimpleNamespace(resyncs=0, resync_errors=0,
                           resync_applied=0), clob=Clob(), archive=None, store=OrderBookStore(),
                           subscribed=set(tokens))
    turns = []

    async def main():
        async def spin():
            while True:
                turns.append(1)
                await asyncio.sleep(0)

        spinner = asyncio.create_task(spin())
        await asyncio.sleep(0)
        before = len(turns)
        n = await rtmod.ObserveRuntime.resync_books(fake)
        spinner.cancel()
        return n, len(turns) - before

    n, between = asyncio.run(main())
    assert n == 10 and fake.stats.resync_applied == 10
    assert between >= 3  # 10 books in slices of 3: three yields
    assert all(fake.store.get(t) is not None for t in tokens)


def test_count_unusable_answers_as_is_dirty_and_is_pending_token_by_token():
    import random  # noqa: PLC0415

    from apab.polymarket.books import OrderBookStore  # noqa: PLC0415

    rng = random.Random(3)
    store = OrderBookStore()
    tokens = [f"t{i}" for i in range(400)]
    for t in tokens[:350]:
        store.apply_snapshot(t, [(0.4, 5.0)], [(0.6, 5.0)])
    for t in rng.sample(tokens[:350], 60):
        store.mark_dirty(t, "test")
    for t in rng.sample(tokens[:350], 60):
        store.mark_pending(t, "test")
    store.mark_feed_down(rng.sample(tokens[:350], 30))
    store.set_mirrors({"m1": "t1", "m2": "t5", "m3": "t399"})  # derived -> source
    probe = [*tokens, "m1", "m2", "m3", "unknown"]
    want = (sum(1 for t in probe if store.is_dirty(t)), sum(1 for t in probe if store.is_pending(t)))
    assert store.count_unusable(probe) == want and want[0] > 100 and want[1] > 10
