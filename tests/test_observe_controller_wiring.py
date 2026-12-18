"""The load controller wired into ``apab observe`` (apab.observe.controller_wiring, the runtime
hooks): live shed and re-add, the universe reload, the cap, the sweep's promotion, the switch,
the signals adapter and the idle cost. Fake feed, fake CLOB, scripted signals; no network."""

from __future__ import annotations

import asyncio
import sqlite3
import time
from types import SimpleNamespace

import pytest

from apab.config import ControllerSettings, Settings
from apab.models import BookSnapshot, Level
from apab.observe.controller import PRE_S2_RULES, Controller, RelInput, Signals
from apab.observe.controller_signals import SignalsAdapter, feed_lag_ms, frames_per_s, loop_delay_p95_ms
from apab.observe.controller_wiring import ControllerWiring

HIGH = Signals(ts_ms=0, wait_ms=1200.0)  # frames wait in this process above the default high mark (1000)
LOW = Signals(ts_ms=0, wait_ms=50.0, cpu_pct=10.0)
X_TOKENS = ("301", "302", "303", "304")  # x-ai: implies(0xc1, 0xc2)
FAST = {**PRE_S2_RULES, "period_s": 0.02, "confirm_periods": 1, "shed_step": 1.0, "readd_after_s": 0.05, "readd_after_max_s": 1.0,
        "min_shed_s": 0.0, "min_tracked_s": 0.0, "probation_s": 0.0, "grace_after_gap_s": 0.0}


def read(path, sql):
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    try:
        return [dict(r) for r in conn.execute(sql)]
    finally:
        conn.close()


def box(tmp_path, controller: dict | None = None, observe: dict | None = None, clob=None):
    from test_observe_runtime import FakeClob, FakeFeed, FakeGamma, FakeObserver, make_settings, seed

    from apab.observe.runtime import ObserveRuntime
    from apab.storage.db import Database

    class Observer(FakeObserver):
        def __init__(self, *a, **kw):
            super().__init__(*a, **kw)
            self.shed_calls: list[list[str]] = []

        def shed(self, rids, now_ms):
            self.shed_calls.append(sorted(rids))

        def latest_gap(self, rid):
            return None

    obs = {"panel_rates": {"partition|*|*": 1.0, "default": 0.0}, "coverage_blip_s": 0.0, **(observe or {})}
    if controller is not None:
        obs["controller"] = controller
    settings = make_settings(tmp_path, **obs)
    db = Database(settings.general.db_path)
    seed(db)
    b = SimpleNamespace(db=db, feeds=[], settings=settings, observer=None)

    def observer_factory(settings, db, store, *, session_id):
        b.observer = Observer(settings, db, store, session_id=session_id)
        return b.observer

    def feed_factory(store, on_event):
        feed = FakeFeed(store, on_event)
        b.feeds.append(feed)
        return feed

    b.rt = ObserveRuntime(settings, db, gamma=FakeGamma(), clob=clob or FakeClob(), observer_factory=observer_factory,
                          feed_factory=feed_factory, debounce_s=0.0, reload_interval_s=1000.0,
                          resolution_interval_s=1000.0, status_interval_s=1000.0, window_recheck_s=0.02,
                          tick_interval_s=0.02)
    return b


def script(b, signals: list[Signals]) -> None:
    """The controller's signals from now on: ``signals[0]`` (replaced by assigning the list)."""
    b.rt._ctl.signals.gather = lambda feed, dirty, now_ms: _with_ts(signals[0], now_ms)


def _with_ts(s: Signals, now_ms: int) -> Signals:
    return Signals(ts_ms=now_ms, lag_ms=s.lag_ms, loop_delay_p95_ms=s.loop_delay_p95_ms,
                   backlog_age_ms=s.backlog_age_ms, cpu_pct=s.cpu_pct, frames_s=s.frames_s, wait_ms=s.wait_ms)


def push_all(feed, tokens) -> None:
    for t in tokens:
        feed.push(t, [(0.30, 100)], [(0.32, 100)])


async def test_live_shed_and_readd_with_coverage_universe_log_and_decision_rows(tmp_path):
    from test_observe_runtime import wait_for

    b = box(tmp_path, FAST)
    rt = b.rt
    sig = [LOW]
    script(b, sig)
    task = asyncio.create_task(rt.run())
    await wait_for(lambda: b.feeds and rt.coverage is not None, task)
    feed = b.feeds[0]
    assert set(X_TOKENS) <= set(feed.assets)
    push_all(feed, [t for t in feed.assets])
    await wait_for(lambda: rt.coverage.covered("x-ai") and rt.coverage.covered("nr-big"), task)
    sig[0] = HIGH  # overloaded: x-ai (the only one outside the panel) goes, live
    await wait_for(lambda: "x-ai" not in rt.evaluators, task)
    assert "x-ai" in rt._ctl.held and b.observer.shed_calls == [["x-ai"]]
    assert "x-ai" not in rt.coverage.tracked()  # (in the same step as the shed itself)
    await wait_for(lambda: not rt._ctl.busy, task)  # (the rest of the action over the next turns)
    assert not set(X_TOKENS) & set(feed.assets) and not set(X_TOKENS) & rt.subscribed
    assert {"nr-big", "nr-small"} <= set(rt.evaluators)  # the panel stays
    assert "x-ai" not in rt.coverage.tracked()
    sig[0] = LOW  # recovering: re-added after readd_after_s
    await wait_for(lambda: "x-ai" in rt.evaluators, task)
    await wait_for(lambda: not rt._ctl.busy, task)
    assert set(X_TOKENS) <= set(feed.assets) and "x-ai" in b.observer.evaluators
    assert "x-ai" in rt.coverage.tracked()
    b.observer.observed.clear()
    push_all(feed, X_TOKENS)
    await wait_for(lambda: rt.coverage.covered("x-ai") and "x-ai" in b.observer.observed, task)
    st = rt.controller_status()
    assert st["enabled"] and st["applied"] == {"shed": 1, "readd": 1} and st["level"] in ("ok", "recovering")
    rt.stop()
    await asyncio.wait_for(task, 5)
    path = rt.db_path
    cov = [(r["relationship_id"], r["end_reason"]) for r in read(path, "SELECT * FROM obs_coverage ORDER BY id")
           if r["relationship_id"] == "x-ai"]
    assert cov[0] == ("x-ai", "shed") and cov[-1] == ("x-ai", "session_end")
    uni = [r["tracked"] for r in read(path, "SELECT * FROM obs_universe WHERE relationship_id = 'x-ai' ORDER BY rowid")]
    assert uni == [1, 0, 1]
    ctl = read(path, "SELECT action, rid, reason, level FROM obs_controller ORDER BY id")
    acts = [(r["action"], r["rid"], r["reason"]) for r in ctl if r["action"] != "level"]
    assert acts == [("shed", "x-ai", "overload"), ("readd", "x-ai", "recover")]
    assert ("level", None, "ok") in [(r["action"], r["rid"], r["reason"]) for r in ctl]
    b.db.close()


async def test_a_reload_keeps_the_controllers_set_with_and_without_the_panel(tmp_path):
    from test_observe_runtime import wait_for

    for observe in ({}, {"panel_rates": {}}):
        b = box(tmp_path / str(len(observe)), {**FAST, "readd_after_s": 3600, "readd_after_max_s": 3600}, observe)
        rt = b.rt
        sig = [LOW]
        script(b, sig)
        task = asyncio.create_task(rt.run())
        await wait_for(lambda b=b, rt=rt: b.feeds and rt.evaluators, task)
        push_all(b.feeds[0], list(b.feeds[0].assets))  # the startup gap closes (the controller holds while it is open)
        sig[0] = HIGH
        await wait_for(lambda rt=rt: rt._ctl.held, task)
        held = set(rt._ctl.held)
        sig[0] = LOW
        await rt.reload()
        assert set(rt._ctl.held) == held and not held & set(rt.evaluators)
        toks = {t for rid in held for t in rt._ctl.held[rid].token_ids} - {
            t for ev in rt.evaluators.values() for t in ev.token_ids}
        assert toks and not toks & set(b.feeds[0].assets)
        if not observe:
            assert held == {"x-ai"}  # the panel is never shed
        rt.stop()
        await asyncio.wait_for(task, 5)
        b.db.close()


async def test_max_tracked_tokens_applies_before_anything_is_subscribed(tmp_path):
    from test_observe_runtime import wait_for

    b = box(tmp_path, {"max_tracked_tokens": 10})  # the panel needs 10 tokens: x-ai does not fit
    rt = b.rt
    task = asyncio.create_task(rt.run())
    await wait_for(lambda: b.feeds and b.feeds[0].set_calls, task)
    assert not set(X_TOKENS) & set(b.feeds[0].set_calls[0])
    assert "x-ai" in rt._ctl.held and rt._ctl.ctl.out["x-ai"].reason == "cap"
    rt.stop()
    await asyncio.wait_for(task, 5)
    rows = read(rt.db_path, "SELECT action, rid, reason FROM obs_controller")
    assert ("shed", "x-ai", "cap") in [(r["action"], r["rid"], r["reason"]) for r in rows]
    b.db.close()


async def test_the_sweep_prices_a_held_relationship_and_promotes_it(tmp_path):
    from test_observe_runtime import FakeClob, wait_for

    class BookClob(FakeClob):
        asks = {"301": 0.6, "302": 0.40, "303": 0.58, "304": 0.5}  # NO(a) + YES(b) = 0.98: gap -0.02

        async def get_books(self, tokens):
            self.book_calls += 1
            return {t: BookSnapshot(t, (Level(self.asks[t] - 0.02, 50.0),), (Level(self.asks[t], 50.0),),
                                    exchange_ts_ms=1) for t in tokens if t in self.asks}

    clob = BookClob()
    b = box(tmp_path, {**FAST, "readd_after_s": 3600, "readd_after_max_s": 3600, "sweep_requests_per_s": 50.0},
            clob=clob)
    rt = b.rt
    sig = [HIGH]
    script(b, sig)
    task = asyncio.create_task(rt.run())
    await wait_for(lambda: b.feeds and b.feeds[0].assets, task)
    push_all(b.feeds[0], list(b.feeds[0].assets))  # the startup gap closes (the controller holds while it is open)
    await wait_for(lambda: "x-ai" in rt._ctl.held, task)
    await wait_for(lambda: rt._ctl.sweep.n["results"] >= 2, task)  # still overloaded: never promoted
    assert rt._ctl.sweep.latest["x-ai"].gap == pytest.approx(-0.02)
    assert "x-ai" in rt._ctl.held
    sig[0] = LOW  # headroom: promoted at the next period (readd_after_s is an hour away)
    # (the action is applied in slices and its row is written when the last one is done: wait for that)
    await wait_for(lambda: "x-ai" in rt.evaluators and not rt._ctl.busy, task)
    rt.stop()
    await asyncio.wait_for(task, 5)
    sweep = read(rt.db_path, "SELECT rid, gap FROM obs_sweep")
    assert sweep and sweep[0]["rid"] == "x-ai" and sweep[0]["gap"] == pytest.approx(-0.02)
    acts = [(r["action"], r["reason"]) for r in read(rt.db_path, "SELECT action, reason FROM obs_controller")
            if r["action"] != "level"]
    assert acts[-1] == ("readd", "promote")
    b.db.close()


async def test_disabled_leaves_the_runtime_as_it_was(tmp_path):
    from test_observe_runtime import wait_for

    b = box(tmp_path, {"enabled": False})
    rt = b.rt
    assert rt._ctl is None and rt.controller_status() == {"enabled": False}
    task = asyncio.create_task(rt.run())
    await wait_for(lambda: b.feeds and rt.evaluators, task)
    assert "controller" not in rt.jobs and "sweep" not in rt.jobs
    assert set(X_TOKENS) <= set(b.feeds[0].assets)
    rt.stop()
    await asyncio.wait_for(task, 5)
    assert read(rt.db_path, "SELECT * FROM obs_controller") == []
    b.db.close()


# ------------------------------------------------------------------------------- signals adapter


def test_signals_adapter_reads_the_feed_cheaply_with_fallbacks():
    sh = [SimpleNamespace(connected=True, lag_hist=[(0, 100.0, []), (1, 300.0, []), (2, 200.0, [])], lag_cur=[900.0],
                          lag_ms=900.0, pong_rtt_ms=50.0, frames_rate=10.0),
          SimpleNamespace(connected=True, lag_hist=[], lag_cur=[], lag_ms=None, pong_rtt_ms=400.0, frames_rate=5.5),
          SimpleNamespace(connected=False, lag_hist=[(0, 5000.0, [])], lag_cur=[], lag_ms=5000.0, pong_rtt_ms=None,
                          frames_rate=1.0)]
    mon = SimpleNamespace(stats=lambda: {"p50": 1.0, "p95": 12.5, "max": 40.0})
    feed = SimpleNamespace(_shards=sh, loop_monitor=mon)
    assert feed_lag_ms(feed) == 400.0  # medians 250 and (pong) 400; the down socket ignored
    assert frames_per_s(feed) == 16.5 and loop_delay_p95_ms(feed) == 12.5
    health = SimpleNamespace(health=lambda: {"shards": [{"connected": True, "lag_ms": 80.0},
                                                         {"connected": False, "lag_ms": 9e9}]})
    assert feed_lag_ms(health) == 80.0 and frames_per_s(health) is None and loop_delay_p95_ms(health) is None
    assert feed_lag_ms(object()) is None
    t = [10.0]
    pt = [1.0]
    a = SignalsAdapter(clock=lambda: t[0], process_time=lambda: pt[0])
    s = a.gather(feed, {"r1": 9.5, "r2": 9.9}, 123)
    assert s.ts_ms == 123 and s.backlog_age_ms == pytest.approx(500.0) and s.cpu_pct is None
    t[0], pt[0] = 15.0, 3.0
    s = a.gather(None, {}, 124)
    assert s.cpu_pct == pytest.approx(40.0) and s.backlog_age_ms == 0.0 and s.lag_ms is None


def test_signals_against_the_real_feed():
    from apab.polymarket.books import OrderBookStore
    from apab.polymarket.ws import MarketFeed

    feed = MarketFeed("wss://example.invalid", OrderBookStore(), max_feed_lag_ms=1500)
    assert feed_lag_ms(feed) is None and frames_per_s(feed) is None
    assert loop_delay_p95_ms(feed) is None or isinstance(loop_delay_p95_ms(feed), float)


# ------------------------------------------------------------------------------- idle cost


class _Ev:
    __slots__ = ("token_ids", "markets")

    def __init__(self, tokens):
        self.token_ids = tokens
        self.markets = {}


def synthetic(n: int = 30_000):
    """A runtime-shaped object with ``n`` relationships over 2n tokens (a fifth of them shared)."""
    evaluators = {f"r{i:05d}": _Ev(frozenset({f"t{i}", f"t{(i * 7) % (n // 5) + n}"})) for i in range(n)}
    loads = {t: (float(len(t) % 7 + 1), 0.0, 0.0) for ev in evaluators.values() for t in ev.token_ids}
    store = SimpleNamespace(token_load=loads.__getitem__, mirrors=dict)
    observer = SimpleNamespace(recheck_ids=set, latest_gap=lambda rid: None)
    entries = [SimpleNamespace(relationship_id=rid, panel=i % 10 == 0, panel_key=rid, panel_stratum="pair|code|10k+",
                               provenance="code") for i, rid in enumerate(evaluators)]
    rt = SimpleNamespace(settings=Settings.model_validate({"observe": {"controller": dict(PRE_S2_RULES)}}), clob=None,
                         _clock=time.monotonic, _process_time=time.process_time,
                         _wall_ms=lambda: int(time.time() * 1000), _sleep=asyncio.sleep, evaluators=evaluators,
                         store=store, observer=observer, subscribed=set(loads), feed=None, _dirty_since={},
                         obs_store=None, session_id=None, universe=None)
    w = ControllerWiring(rt)
    w.entries = {e.relationship_id: e for e in entries}
    return w


async def test_an_idle_period_builds_nothing_and_costs_almost_nothing():
    w = synthetic()
    calls = []
    real = w._build
    w._build = lambda snap: calls.append(1) or real(snap)  # type: ignore[method-assign]
    w.signals.gather = lambda feed, dirty, now_ms: Signals(ts_ms=now_ms, wait_ms=100.0)  # type: ignore
    idle = []
    for _ in range(20):
        t0 = time.perf_counter()
        await w.period()
        idle.append(time.perf_counter() - t0)
    assert calls == [] and w.ctl.inputs_built == 0
    st = w.status()  # idle: the counts come from the runtime, not 0
    assert (st["tracked"], st["panel"], st["shed"], st["share_tracked"]) == (30_000, 3_000, 0, 1.0)
    # a deciding period (overloaded twice: a shed step) builds them once; nothing to apply here
    w.apply = lambda d, now: asyncio.sleep(0)  # type: ignore[method-assign]
    w.signals.gather = lambda feed, dirty, now_ms: Signals(ts_ms=now_ms, wait_ms=1200.0)  # type: ignore
    await w.period()
    t0 = time.perf_counter()
    await w.period()
    deciding = time.perf_counter() - t0
    assert calls == [1] and w.ctl.out
    idle_ms = sorted(idle)[len(idle) // 2] * 1000
    print(f"30k relationships: idle period {idle_ms:.3f} ms, deciding period {deciding * 1000:.0f} ms "
          f"(inputs {w.last_inputs_ms:.0f} ms; on the event loop {w.last_snapshot_ms:.1f} ms, the rest in a thread)")
    assert idle_ms < 1.0  # generous: measured ~0.03 ms
    assert deciding < 10.0 and w.last_snapshot_ms < 200.0


def test_controller_step_without_inputs_never_calls_them():
    c = Controller(ControllerSettings(**PRE_S2_RULES))
    called = []

    def inputs():
        called.append(1)
        return [RelInput("A", frozenset({"a"}))], {"a": 1.0}

    for i in range(50):
        c.step(Signals(ts_ms=i * 5000, wait_ms=100.0), inputs=inputs)
    c.step(Signals(ts_ms=999_000, wait_ms=700.0), inputs=inputs)  # the band
    c.step(Signals(ts_ms=1_000_000, wait_ms=1200.0), inputs=inputs)  # one period above: not yet
    assert called == []
    c.step(Signals(ts_ms=1_005_000, wait_ms=1200.0), inputs=inputs)
    assert called == [1]


def test_the_cpu_signal_is_the_event_loop_threads_not_the_whole_process():
    """A reload's preparation thread used 60% of a core next to the loop's 40% on the live feed:
    process CPU crossed high_cpu_pct with the loop idle and shed ~45% of the relationships."""
    w = synthetic()
    assert w.signals.process_time is time.thread_time
    import threading

    stop = threading.Event()

    def burn():
        while not stop.is_set():
            sum(range(1000))

    w.signals.cpu_pct()  # baseline
    th = threading.Thread(target=burn)
    th.start()
    t0 = time.monotonic()
    while time.monotonic() - t0 < 0.3:
        time.sleep(0.01)  # the loop thread idles while another thread works
    pct = w.signals.cpu_pct()
    stop.set()
    th.join()
    assert pct is not None and pct < 30.0
    injected = lambda: 1.0  # noqa: E731 - a runtime's own process_time (tests) is kept
    w.rt._process_time = injected
    assert ControllerWiring(w.rt).signals.process_time is injected


def test_the_pause_the_controller_holds_for():
    """Process-wide interruptions only: startup, every socket down, a lag gap over every socket,
    a recorded sleep gap or a clock jump between two periods; one socket down or lagging is not."""
    clock = [100.0]
    shards = [{"index": i} for i in range(3)]
    rt = SimpleNamespace(settings=Settings(), clob=None, _clock=lambda: clock[0], _process_time=time.process_time,
                         _wall_ms=lambda: int(clock[0] * 1000), _sleep=asyncio.sleep, gap_counts={}, _gaps={},
                         _gap_detail={}, _feed_stats={"connections": 3, "shards": shards})
    w = ControllerWiring(rt)

    def pause(**gaps):
        clock[0] += 5.0
        rt._gaps = dict.fromkeys(gaps, 1)
        rt._gap_detail = {k: v for k, v in gaps.items() if v}
        return w._pause(int(clock[0] * 1000))

    assert pause() is None
    assert pause(startup={}) == "startup"
    assert pause(feed_down={"connections": 3, "down": 1}) is None
    assert pause(feed_down={"connections": 3, "down": 1, "max_down": 3}) == "feed_down"
    assert pause(lag={"max_sockets": 2}) is None
    assert pause(lag={"max_sockets": 3}) == "lag"
    rt.gap_counts["sleep"] = 1  # the runtime recorded a sleep since the last period
    assert pause() == "sleep" and pause() is None
    clock[0] += 40.0  # this job itself ran 40 s late
    assert pause() == "sleep" and pause() is None


def test_a_start_up_that_ended_before_the_first_period_is_held_for_once():
    """Live (one process, 5,000 tokens): the jobs start after a 12 s load and the books are in
    4 s later, so the controller's first period comes after the startup gap closed; without a
    hold it shed 726 relationships 16 s after the start-up instead of waiting its grace."""
    clock = [100.0]
    rt = SimpleNamespace(settings=Settings(), clob=None, _clock=lambda: clock[0], _process_time=time.process_time,
                         _wall_ms=lambda: int(clock[0] * 1000), _sleep=asyncio.sleep, gap_counts={}, _gaps={},
                         _gap_detail={}, _feed_stats={}, _startup_done=True)
    w = ControllerWiring(rt)
    assert w._pause(100_000) == "startup"
    clock[0] += 5.0
    assert w._pause(105_000) is None
    seen = ControllerWiring(SimpleNamespace(**{**vars(rt), "_startup_done": False, "_gaps": {"startup": 1}}))
    assert seen._pause(110_000) == "startup"
    seen.rt._gaps, seen.rt._startup_done = {}, True
    assert seen._pause(115_000) is None  # seen while open: its grace runs from there, no second hold
