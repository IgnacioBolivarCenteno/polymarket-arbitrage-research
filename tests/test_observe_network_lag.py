"""A network stall is not overload. The load controller sheds on what THIS process does
(frames waiting after their receipt, loop delay, backlog, CPU), never on how late the network
delivers (the feed lag: a ``lag`` gap and a reconnect). A network stall reproduced
with fakes (one connection 20 s behind, 48 lagging, the process idle): nothing shed; a real
overload: shed, never a panel member; the same in worker processes; a change of network
(every connection down at once, then back): nothing shed. The receive stamp is checked against
the installed ``websockets`` on a loopback socket (no network)."""

from __future__ import annotations

import asyncio
import json
import logging
import sqlite3
import time
from collections import deque

import pytest
from test_observe_controller import P, controller, sheds, small_world

from apab.observe.controller import PRE_S2_RULES, Signals
from apab.observe.controller_signals import SignalsAdapter
from apab.polymarket.books import OrderBookStore
from apab.polymarket.feed_health import TokenBucket
from apab.polymarket.ws import MarketFeed, _stamp_receipts

SMALL_RATES = {"pa": 100.0, "a": 100.0, "b": 100.0, "c": 100.0, "d": 100.0, "e": 100.0}

# a network stall: the worst socket 22.8 s behind, the process idle (CPU 37%, loop p95 2 ms)
STALL = dict(lag_ms=22_839.0, wait_ms=3.0, loop_delay_p95_ms=2.0, backlog_age_ms=0.0, cpu_pct=37.0)
OVERLOAD = dict(lag_ms=1_400.0, wait_ms=1_300.0, loop_delay_p95_ms=400.0, backlog_age_ms=50.0, cpu_pct=99.0)


# ------------------------------------------------------------------ the decision core


def test_network_lag_alone_never_sheds_nor_reaches_an_emergency():
    c = controller()
    rels = small_world()
    ds = [c.step(Signals(ts_ms=i * P, **STALL), rels, SMALL_RATES) for i in range(60)]  # 5 minutes
    assert not sheds(ds) and {d.level for d in ds} == {"ok"}
    assert c.why(Signals(ts_ms=0, **STALL)) == ""


def test_a_real_overload_still_sheds_and_never_the_panel():
    c = controller()
    rels = small_world()
    ds = [c.step(Signals(ts_ms=i * P, **OVERLOAD), rels, SMALL_RATES) for i in range(8)]
    assert sheds(ds, "overload") and "overloaded" in {d.level for d in ds}
    assert all(a.rid != "P" for a in sheds(ds))
    assert "wait_ms 1300 > 1000" in c.why(Signals(ts_ms=0, **OVERLOAD))
    # sustained for emergency_s (20 s) above the emergency mark: everything but the panel
    c = controller()
    ds = [c.step(Signals(ts_ms=i * P, **{**OVERLOAD, "wait_ms": 2_000.0, "loop_delay_p95_ms": 10.0,
                                         "cpu_pct": 50.0}), rels, SMALL_RATES) for i in range(6)]
    assert sheds(ds, "emergency") and all(c.is_tracked(r) == (r == "P") for r in "PABCDE")
    assert c.why(Signals(ts_ms=0, **{**OVERLOAD, "wait_ms": 2_000.0})).startswith("emergency: wait_ms 2000")


def test_the_catch_up_burst_after_a_stall_is_not_a_backlog():
    """After the stall the late frames arrive at once: their exchange time stamps are 20 s old
    (lag), but each waits only while the ones before it are handled (a few ms, one second at
    most); the decision signal is the median of the per-second p95 over 5 s, so one second of
    burst moves it little, and confirm_periods (2) more."""
    c = controller()
    rels = small_world()
    burst = [Signals(ts_ms=i * P, lag_ms=20_000.0, wait_ms=60.0, loop_delay_p95_ms=30.0, backlog_age_ms=150.0,
                     cpu_pct=80.0) for i in range(3)]
    ds = [c.step(s, rels, SMALL_RATES) for s in burst]
    assert not sheds(ds) and {d.level for d in ds} == {"ok"}


def test_without_a_wait_signal_the_other_process_signals_still_shed():
    """A connection without receive stamps (another library): wait_ms is None (ignored); the loop
    delay, the backlog and the CPU still see an overload."""
    c = controller()
    rels = small_world()
    ds = [c.step(Signals(ts_ms=i * P, **{**OVERLOAD, "wait_ms": None}), rels, SMALL_RATES) for i in range(4)]
    assert sheds(ds, "overload")


# ------------------------------------------------------------------ the feed: receive stamp, frame wait


class Clocks:
    def __init__(self) -> None:
        self.mono = 1000.0
        self.wall = 1_700_000_000_000.0

    def advance(self, seconds: float) -> None:
        self.mono += seconds
        self.wall += seconds * 1000.0


def change(token: str, ts: float) -> str:
    return json.dumps({"event_type": "price_change", "market": "m", "timestamp": str(int(ts)), "price_changes": [
        {"asset_id": token, "price": "0.41", "size": "5", "side": "BUY", "best_bid": "0.41", "best_ask": "0.60"}]})


def fed(**kw):
    c = Clocks()
    store = OrderBookStore(clock=lambda: c.mono, wall_ms=lambda: int(c.wall))
    feed = MarketFeed("wss://test", store, clock=lambda: c.mono, wall_ms=lambda: c.wall, monitor_loop=False, **kw)
    asyncio.run(feed.set_assets(["Y", "N"]))
    shard = feed._shards[0]
    shard.connected = True
    store.set_group_up(shard, True)
    off = feed.clock_offset
    off.http_ms, off.http_lo, off.http_hi, off.http_error_ms = 0.0, 0.0, 0.0, 0.0
    feed._set_offset(0.0)
    return c, store, feed, shard


def test_a_late_network_frame_is_lag_not_wait_and_a_waiting_frame_is_wait():
    c, store, feed, shard = fed()
    shard.rx = deque()
    # the network delivered a frame 20 s late; this process handled it at once
    shard.rx.append(c.wall)
    feed._process_frame(shard, change("Y", c.wall - 20_000))
    assert shard.lagging  # the books of that connection are unusable (as before)
    c.advance(1.0)
    feed._roll(force=True)
    assert feed.frame_wait_ms() == pytest.approx(0.0)
    # now the process is behind: frames received 1.2 s before they are handled
    for _ in range(5):
        for _ in range(10):
            shard.rx.append(c.wall - 1_200.0)
            feed._process_frame(shard, change("Y", c.wall - 1_250.0))
        c.advance(1.0)
        feed._roll(force=True)
    assert feed.frame_wait_ms() == pytest.approx(1_200.0)
    st = feed.stats()["frame_wait_ms"]
    assert st["p95_max"] == pytest.approx(1_200.0) and st["n"] == 51
    adapter = SignalsAdapter(clock=lambda: c.mono, process_time=lambda: 0.0)
    assert adapter.gather(feed, {}, 1).wait_ms == pytest.approx(1_200.0)
    c.advance(10.0)  # the window: no sample in the last 5 s
    assert feed.frame_wait_ms() is None


def test_a_connection_without_stamps_gives_no_wait_samples():
    c, store, feed, shard = fed()
    assert shard.rx is None
    feed._process_frame(shard, change("Y", c.wall - 10))
    feed._roll(force=True)
    assert feed.frame_wait_ms() is None and feed.stats()["frame_wait_ms"] is None
    assert _stamp_receipts(object(), time.time) is None


def test_the_receive_stamp_on_the_installed_websockets_library():
    """On a loopback socket: the stamp is taken where ``websockets`` queues each message read off
    the socket, one per message, and a message queued before the hook gets a placeholder."""
    websockets = pytest.importorskip("websockets")

    async def main() -> list:
        async def handler(ws):
            await ws.send('{"early": 1}')
            await asyncio.sleep(0.3)
            await ws.send("PONG")
            await ws.send("x" * 70_000)
            await asyncio.sleep(1.0)

        async with websockets.serve(handler, "127.0.0.1", 0) as srv:
            port = srv.sockets[0].getsockname()[1]
            async with websockets.connect(f"ws://127.0.0.1:{port}", proxy=None, max_queue=16) as conn:
                await asyncio.sleep(0.15)  # the first message is queued already
                n = [0]

                def now() -> float:
                    n[0] += 1
                    return float(n[0])

                stamps = _stamp_receipts(conn, now)
                await asyncio.sleep(0.5)
                got = list(stamps)
                assert [await conn.recv() for _ in range(3)][:2] == ['{"early": 1}', "PONG"]
                return got

    assert asyncio.run(asyncio.wait_for(main(), 20)) == [None, 1.0, 2.0]


# ------------------------------------------------------------------ a network stall in the runtime


def _feed_class(state: dict):
    from test_observe_runtime import FakeFeed

    class Feed(FakeFeed):
        """120 connections; ``state['mode']``: "stall" (48 lagging, one 22.8 s behind, the process
        idle), "overload" (the process behind), "down" (every connection down), "ok"."""

        def health(self) -> dict:
            mode = state["mode"]
            up = 0 if mode == "down" else 120
            shards = [{"index": i, "assets": len(self.assets) if i == 0 else 100, "connected": mode != "down",
                       "lagging": mode == "stall" and i < 48,
                       "lag_ms": 22_839.0 if (mode == "stall" and i == 0) else 60.0} for i in range(120)]
            return {"connections": 120, "connected": up, "shards": shards}

        def frame_wait_ms(self) -> float | None:
            return {"overload": 1_300.0, "down": None}.get(state["mode"], 3.0)

        @property
        def loop_monitor(self):
            p95 = 400.0 if state["mode"] == "overload" else 2.0
            return type("Loop", (), {"stats": staticmethod(lambda: {"p50": 1.0, "p95": p95, "max": p95})})()

    return Feed


def _rows(path, sql):
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    try:
        return [dict(r) for r in conn.execute(sql)]
    finally:
        conn.close()


FAST = {**PRE_S2_RULES, "period_s": 0.02, "confirm_periods": 1, "shed_step": 1.0, "emergency_s": 0.1, "readd_after_s": 1000.0,
        "readd_after_max_s": 1000.0, "min_shed_s": 0.0, "min_tracked_s": 0.0, "probation_s": 0.0,
        "grace_after_gap_s": 0.0}


async def _run_mode(tmp_path, modes: list[tuple[str, float]], caplog):
    import observe_worker_fakes as fakes
    from test_observe_controller_wiring import box, push_all
    from test_observe_runtime import wait_for

    state = {"mode": "ok"}
    b = box(tmp_path, FAST)
    Feed = _feed_class(state)
    b.rt._feed_factory = lambda store, on_event: b.feeds.append(Feed(store, on_event)) or b.feeds[-1]
    rt = b.rt
    fakes._quiet_cpu(rt)
    task = asyncio.create_task(rt.run())
    await wait_for(lambda: b.feeds and rt.coverage is not None, task)
    push_all(b.feeds[0], list(b.feeds[0].assets))
    await wait_for(lambda: rt.coverage.covered("x-ai") and rt.coverage.covered("nr-big"), task)
    seen = []
    for mode, seconds in modes:
        state["mode"] = mode
        end = time.monotonic() + seconds
        while time.monotonic() < end:
            seen.append((mode, rt._ctl.ctl.level))
            await asyncio.sleep(0.01)
    rt.stop()
    await asyncio.wait_for(task, 10)
    return b, rt, seen


async def test_the_trial_stall_sheds_nothing_and_records_the_lag_gap(tmp_path, caplog):
    caplog.set_level(logging.INFO)
    b, rt, seen = await _run_mode(tmp_path, [("stall", 1.5), ("ok", 0.3)], caplog)
    assert rt._ctl.periods > 20  # many periods, emergency_s (0.1 s) many times over
    assert not {lvl for _m, lvl in seen} & {"emergency", "overloaded"}
    assert rt._ctl.applied == {"shed": 0, "readd": 0} and "x-ai" in rt.evaluators
    acts = _rows(rt.db_path, "SELECT action FROM obs_controller WHERE action != 'level'")
    assert acts == []
    gaps = _rows(rt.db_path, "SELECT kind, detail, end_ms FROM obs_gaps WHERE kind = 'lag'")
    assert len(gaps) == 1 and gaps[0]["end_ms"] is not None
    detail = json.loads(gaps[0]["detail"])
    assert detail["max_sockets"] == 48 and detail["peak_lag_ms"] == 22_839.0  # the lag gap as today
    b.db.close()


async def test_a_real_overload_in_the_runtime_sheds_logs_one_line_and_never_the_panel(tmp_path, caplog):
    caplog.set_level(logging.INFO, logger="apab.observe.controller_wiring")
    b, rt, seen = await _run_mode(tmp_path, [("overload", 1.0)], caplog)
    assert "x-ai" not in rt.evaluators and {"nr-big", "nr-small"} <= set(rt.evaluators)
    acts = _rows(rt.db_path, "SELECT action, rid, reason FROM obs_controller WHERE action != 'level'")
    assert acts and all(a["rid"] == "x-ai" and a["action"] == "shed" for a in acts)
    lines = [r.getMessage() for r in caplog.records if r.getMessage().startswith("controller: level")]
    shed_lines = [x for x in lines if "shed 1," in x]
    assert len(shed_lines) == 1, lines  # one line for the batch
    assert "why: " in shed_lines[0] and "wait_ms" in shed_lines[0] and "signals lag_ms=" in shed_lines[0]
    b.db.close()


async def test_a_change_of_network_every_connection_down_then_back_sheds_nothing(tmp_path, caplog):
    b, rt, seen = await _run_mode(tmp_path, [("down", 1.0), ("ok", 0.5)], caplog)
    assert rt._ctl.applied == {"shed": 0, "readd": 0}
    assert ("down", "hold") in seen  # every connection down: the controller holds
    gaps = _rows(rt.db_path, "SELECT kind, start_ms, end_ms FROM obs_gaps WHERE kind = 'feed_down'")
    assert len(gaps) == 1 and gaps[0]["end_ms"] is not None
    assert 700 <= gaps[0]["end_ms"] - gaps[0]["start_ms"] <= 3_000  # the time down (1 s), tick resolution
    b.db.close()


@pytest.mark.parametrize("connections", [120, 600])
def test_the_paced_reconnect_of_every_connection_takes_connections_over_the_pace(connections):
    """After a change of network every connection opens again through the token bucket
    (polymarket.ws_opens_per_s = 10, burst 10): the last one opens after (n - 10) / 10 s; with K
    workers each takes its slot of the same pace (feed_health.TokenBucket)."""
    t = [0.0]

    async def sleep(s: float) -> None:
        t[0] += s

    bucket = TokenBucket(10.0, clock=lambda: t[0], sleep=sleep)

    async def all_open() -> float:
        for _ in range(connections):
            await bucket.acquire()
        return t[0]

    took = asyncio.run(all_open())
    assert took == pytest.approx((connections - 10) / 10.0, abs=0.01)  # 11 s for 120, 59 s for 600


# ------------------------------------------------------------------ worker processes: each its own controller


def _workers_run(tmp_path, parts: str, seconds: float):
    import observe_worker_fakes as fakes
    from test_observe_workers import q, until

    from apab.observe.workers import Coordinator
    from apab.storage.db import Database

    settings = fakes.make_settings(tmp_path, workers=2, panel_rates={"partition|*|*": 1.0, "default": 0.0},
                                   controller={**FAST, "period_s": 0.05, "emergency_s": 0.3})
    db = Database(settings.general.db_path)
    fakes.seed_x(db)
    obs_db = settings.data_path / "observe.db"
    co = Coordinator(settings, db, parts=parts, start_method="spawn", reload_interval_s=1000.0, check_s=0.1,
                     status_interval_s=0.2)

    async def scenario() -> None:
        task = asyncio.create_task(co.run(None))

        def covered() -> set[str]:
            if not obs_db.exists():
                return set()
            return {r["relationship_id"] for r in q(obs_db, "SELECT relationship_id FROM obs_coverage")}

        await until(lambda: covered() >= {"nr-a", "nr-b", "x-ai"}, task, what="every relationship covered once")
        await asyncio.sleep(seconds)
        co.stop()
        await asyncio.wait_for(task, 60)

    asyncio.run(scenario())
    db.close()
    return obs_db, q


def test_with_two_workers_network_lag_sheds_nothing_and_an_overload_sheds_in_its_worker(tmp_path):
    obs_db, q = _workers_run(tmp_path / "lag", "observe_worker_fakes:parts_net_lag", 2.0)
    levels = [r["level"] for r in q(obs_db, "SELECT level FROM obs_controller WHERE action = 'level'")]
    assert levels and not set(levels) & {"emergency", "overloaded"}  # the start-up hold and its grace only
    assert q(obs_db, "SELECT COUNT(*) AS n FROM obs_controller WHERE action != 'level'")[0]["n"] == 0
    assert q(obs_db, "SELECT COUNT(*) AS n FROM obs_gaps WHERE kind = 'lag' AND worker IS NOT NULL")[0]["n"] >= 2
    obs_db, q = _workers_run(tmp_path / "overload", "observe_worker_fakes:parts_overload", 2.0)
    shed = q(obs_db, "SELECT rid, worker FROM obs_controller WHERE action = 'shed'")
    assert shed and {r["rid"] for r in shed} == {"x-ai"}  # never a panel member
    owner = q(obs_db, "SELECT worker FROM obs_assignment WHERE relationship_id = 'x-ai'")[0]["worker"]
    assert {r["worker"] for r in shed} == {owner}  # its own worker's controller


# ------------------------------------------------------------------ item 2: what a lag gap covers


def _clean(tmp_path, gaps, hours=10):
    from test_observe_workers_units import HOUR, T0

    from apab.observe.analysis import _coverage, _reading, _sessions
    from apab.observe.store import ObservationStore

    p = tmp_path / "observe.db"
    s = ObservationStore(p)
    sid = s.start_session(apab_version="t", settings={}, started_ms=T0)
    s.end_session(sid, ended_ms=T0 + hours * HOUR, reason="stopped", counters={})
    for kind, start, end, detail in gaps:
        s.insert("obs_gaps", {"session_id": sid, "kind": kind, "start_ms": T0 + start, "end_ms": T0 + end,
                              "detail": detail})
    s.flush()
    s.close()
    with _reading(p) as r:
        return _coverage(r, _sessions(r), T0, T0 + hours * HOUR)


MIN_MS = 60_000


def test_a_partial_lag_gap_takes_its_share_of_connections_off_the_clean_hours(tmp_path):
    """A lag gap over 48 of 120 connections leaves only their tokens unusable, so it is not the
    whole process lost: it takes duration x 48/120 (never over-claimed:
    a full gap, or a row without the number of connections, still takes all of it)."""
    cov = _clean(tmp_path / "a", [("lag", 0, 10 * MIN_MS, {"max_sockets": 48, "connections": 120})], hours=1)
    assert cov["observed_h"] * 60 - cov["clean_h"] * 60 == pytest.approx(4.0)  # 10 min x 0.4
    assert cov["partial_lost_h"] * 60 == pytest.approx(4.0)
    kinds = {k["kind"]: k for k in cov["gaps"]}
    assert kinds["lag"]["partial_hours"] * 60 == pytest.approx(10.0) and kinds["lag"]["hours"] == 0.0
    full = _clean(tmp_path / "b", [("lag", 0, 10 * MIN_MS, {"max_sockets": 120, "connections": 120})], hours=1)
    assert 60 - full["clean_h"] * 60 == pytest.approx(10.0)
    old = _clean(tmp_path / "c", [("feed_down", 0, 10 * MIN_MS, {"down": 1})], hours=1)
    assert 60 - old["clean_h"] * 60 == pytest.approx(10.0)


def test_overlapping_partial_gaps_sum_their_shares_capped_and_days_add_up(tmp_path):
    from test_observe_workers_units import HOUR

    cov = _clean(tmp_path, [
        ("lag", 0, 60 * MIN_MS, {"max_sockets": 90, "connections": 120}),  # 0.75
        ("feed_down", 30 * MIN_MS, 90 * MIN_MS, {"max_down": 60, "connections": 120}),  # 0.5: 1.25 -> 1 overlapped
        ("sleep", 80 * MIN_MS, 100 * MIN_MS, {}),  # a full gap over the end of the second
        # across the UTC midnight of the test's day (T0 = 2027-01-15 08:00 UTC): 16 h later
    ] + [("lag", 15 * HOUR + 30 * MIN_MS, 16 * HOUR + 30 * MIN_MS, {"max_sockets": 12, "connections": 120})],
        hours=20)
    lost_min = (cov["observed_h"] - cov["clean_h"]) * 60
    # 0-30: 0.75 x 30 = 22.5; 30-60: capped 30; 60-80: 0.5 x 20 = 10; 80-100 the sleep: 20; 60 x 0.1 = 6
    assert lost_min == pytest.approx(22.5 + 30 + 10 + 20 + 6)
    assert sum(d["clean_h"] for d in cov["days"]) == pytest.approx(cov["clean_h"])
    assert len(cov["days"]) == 2


# ------------------------------------------------------------------ a requirement: no late book evaluated


def test_a_late_frame_makes_its_connection_unusable_before_its_own_data_is_applied():
    """``_on_price_change`` takes the lag sample and marks the connection lagging BEFORE it
    applies the frame's entries: the late data never reaches ``get_fresh`` (what the observer's
    evaluations and the trading runtime's detector read)."""
    c, store, feed, shard = fed()
    feed._process_frame(shard, json.dumps({"event_type": "book", "asset_id": "Y", "market": "m",
                                           "timestamp": str(int(c.wall)), "bids": [{"price": "0.40", "size": "10"}],
                                           "asks": [{"price": "0.60", "size": "10"}]}))
    assert store.get_fresh("Y", 3000) is not None
    feed._process_frame(shard, change("Y", c.wall - 1_600))  # 1.6 s late (limit 1.5 s)
    assert shard.lagging and store.get_fresh("Y", 3000) is None and store.get_fresh("N", 3000) is None
    assert store.get("Y").bids[0].price == pytest.approx(0.41)  # applied, but not usable


def test_an_unanswered_ping_makes_a_silent_connection_unusable_at_the_limit_not_a_check_later():
    """A stalled connection delivers nothing: no late frame tells. Its PING's PONG queues behind
    everything the server sent before it, so a PING unanswered for longer than the limit means
    the connection is behind by more than the limit: unusable at that moment (timer), not at the
    next once-a-second check (which left up to a second more)."""
    c, store, feed, shard = fed()
    feed._process_frame(shard, json.dumps({"event_type": "book", "asset_id": "Y", "market": "m",
                                           "timestamp": str(int(c.wall)), "bids": [{"price": "0.40", "size": "10"}],
                                           "asks": [{"price": "0.60", "size": "10"}]}))
    sent = c.mono
    shard.pings.append(sent)
    c.advance(1.4)
    feed._ping_overdue(shard, sent)
    assert not shard.lagging and store.usable("Y")
    c.advance(0.2)  # 1.6 s unanswered
    feed._ping_overdue(shard, sent)
    assert shard.lagging and not store.usable("Y") and store.get_fresh("Y", 3000) is None
    # answered in time: nothing happens
    c2, store2, feed2, shard2 = fed()
    shard2.pings.append(c2.mono)
    c2.advance(0.3)
    feed2._process_frame(shard2, "PONG")
    c2.advance(1.5)
    feed2._ping_overdue(shard2, c2.mono - 1.8)
    assert not shard2.lagging


def test_the_ping_loop_arms_the_timer():
    c, store, feed, shard = fed(ping_interval_s=0.01, max_feed_lag_ms=50.0)
    asyncio.run(_arm(c, feed, shard))
    assert shard.lagging


async def _arm(c, feed, shard) -> None:

    class Conn:
        async def send(self, text):
            pass

    shard.last_frame_mono = c.mono
    real = asyncio.sleep

    async def sleep(s):
        await real(0.01)

    feed._sleep = sleep
    task = asyncio.create_task(feed._ping_loop(shard, Conn()))
    await real(0.03)
    assert shard.pings
    c.advance(0.2)  # the fake clock: the PING is 200 ms old when the 50 ms timer fires
    await real(0.1)
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)
