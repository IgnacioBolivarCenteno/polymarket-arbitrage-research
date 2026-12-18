"""The stall rule. An event loop that did not turn for at least observe.stall_gap_ms (default:
polymarket.max_feed_lag_ms) records a ``stall`` gap over the span and ends every coverage interval
of the process at its start: coverage never claims a span in which no book was evaluated in time."""

from __future__ import annotations

import asyncio
import sys
import time
from pathlib import Path

import pytest

from apab.observe.stall import StallRecorder

sys.path.insert(0, str(Path(__file__).parent))


def test_the_recorder_hands_over_every_stall_at_or_over_the_limit_logged_or_not():
    now = [100.0]
    seen = []
    rec = StallRecorder(0.0, clock=lambda: now[0], gap_ms=1000.0, cpu=None, proc_cpu=None, rusage=None)
    rec.on_gap = lambda start, blocked, end: seen.append((round(start, 3), round(blocked, 3), round(end, 3)))
    assert rec.enabled  # the rule alone keeps the heartbeat on
    rec._beat = now[0]
    for stall in (0.3, 1.5, 6.0):
        now[0] += rec.beat_s + stall
        rec._heartbeat()
    assert [b for _s, b, _e in seen] == [1.5, 6.0]  # 0.3 s: under the limit, books still evaluated in time
    start, blocked, end = seen[0]
    assert end - start == pytest.approx(blocked)
    assert rec.count == 0  # nothing logged (stall_log_ms 0): the gap does not depend on the log


def _overlaps(cov, gaps):
    return [(c, g) for c in cov for g in gaps
            if c["start_ms"] < g["end_ms"] and (c["end_ms"] if c["end_ms"] is not None else 2**62) > g["start_ms"]]


async def test_stalls_in_the_steady_state_and_at_start_up_leave_coverage_that_claims_nothing_unobserved(tmp_path):
    from test_observe_coverage import read, runtime_box
    from test_observe_runtime import wait_for

    box = runtime_box(tmp_path, {"panel_rates": {"partition|*|*": 1.0, "default": 0.0}, "coverage_blip_s": 0.0,
                                 "stall_gap_ms": 1000.0})
    rt = box.rt
    real_start = rt._start

    async def slow_start():  # the start-up holds the loop 1.5 s (a universe build, the first collection)
        time.sleep(1.5)
        await real_start()

    rt._start = slow_start
    task = asyncio.create_task(rt.run())
    await wait_for(lambda: box.feeds and rt.coverage is not None, task)
    feed = box.feeds[0]

    def push_all():
        for t in list(feed.assets):
            feed.push(t, [(0.30, 100)], [(0.32, 100)])

    push_all()
    await wait_for(lambda: rt.coverage.covered("x-ai"), task)
    for stall in (0.3, 1.5, 6.0):  # the steady state: the loop blocked by this test's own sleep
        time.sleep(stall)
        await asyncio.sleep(0.2)
        push_all()
        await asyncio.sleep(0.3)
    for _ in range(100):  # the books confirmed again after the last stall: covered again
        push_all()
        if rt.coverage.covered("x-ai"):
            break
        await asyncio.sleep(0.1)
    rt.stop()
    await asyncio.wait_for(task, 10)
    gaps = read(rt.db_path, "SELECT * FROM obs_gaps WHERE kind = 'stall' ORDER BY start_ms")
    lengths = sorted(round((g["end_ms"] - g["start_ms"]) / 1000.0, 1) for g in gaps)
    assert len(gaps) == 3 and lengths[0] >= 1.4 and lengths[1] >= 1.4 and lengths[2] >= 5.9  # start-up, 1.5, 6
    startup = read(rt.db_path, "SELECT * FROM obs_gaps WHERE kind = 'startup' AND worker IS NULL")[0]
    assert gaps[0]["start_ms"] >= startup["start_ms"] - 50  # the start-up's own stall: recorded too
    cov = read(rt.db_path, "SELECT * FROM obs_coverage")
    assert cov and not _overlaps(cov, gaps)
    assert any(c["end_reason"] == "sleep" for c in cov)  # intervals ended at the stall's start ...
    assert any(c["start_ms"] >= gaps[-1]["end_ms"] for c in cov)  # ... and new ones began after it
    box.db.close()
