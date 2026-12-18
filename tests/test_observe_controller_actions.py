"""Cheap controller actions: ``ControllerWiring.apply`` is sliced over turns of the event loop,
sorts the subscription order in a worker thread, and records the same rows as an unsliced apply: a worker's
universe rows of the changed relationships only (the same rows, in the same order, as the full
comparison), the shed relationship's coverage ending in the first step."""

from __future__ import annotations

import asyncio
import sqlite3

from apab.observe.store import ObservationStore


def _rows(path, sql):
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    try:
        return [dict(r) for r in conn.execute(sql)]
    finally:
        conn.close()


def _row(rid: str, tracked: bool, panel: bool = False) -> dict:
    return {"relationship_id": rid, "kind": "implication", "stratum": "top", "k": 2, "event_id": None,
            "event_liquidity": 1.0, "event_volume": 2.0, "panel": int(panel), "pi": None, "panel_stratum": None,
            "panel_key": None, "provenance": "code", "rel_created_ms": None, "markets_created_first_ms": None,
            "markets_created_last_ms": None, "tracked": int(tracked), "rel_status": "verified"}


def _universe(path, partial: bool) -> list[dict]:
    store = ObservationStore(path, worker=0)
    sid = store.start_session(apab_version="t", settings={}, started_ms=1000)
    full = [_row(f"r{i}", True, panel=i == 0) for i in range(6)]
    store.record_universe(sid, full, 2000)
    # a shed of r2 and r4 at 3000, then the re-add of r4 at 4000
    after = [r if r["relationship_id"] not in ("r2", "r4") else {**r, "tracked": 0} for r in full]
    if partial:
        store.record_universe(sid, [r for r in after if r["relationship_id"] in ("r2", "r4")], 3000, partial=True)
    else:
        store.record_universe(sid, after, 3000)
    back = [r if r["relationship_id"] != "r4" else {**r, "tracked": 1} for r in after]
    if partial:
        store.record_universe(sid, [r for r in back if r["relationship_id"] == "r4"], 4000, partial=True)
    else:
        store.record_universe(sid, back, 4000)
    store.flush()
    store.close()
    return _rows(path, "SELECT relationship_id, tracked, valid_from_ms, valid_to_ms FROM obs_universe ORDER BY rowid")


def test_a_workers_partial_universe_record_writes_the_same_rows_as_the_full_one(tmp_path):
    full = _universe(tmp_path / "full.db", partial=False)
    part = _universe(tmp_path / "part.db", partial=True)
    assert part == full
    assert [(r["relationship_id"], r["tracked"], r["valid_from_ms"], r["valid_to_ms"]) for r in full
            if r["relationship_id"] == "r4"] == [("r4", 1, 2000, 3000), ("r4", 0, 3000, 4000), ("r4", 1, 4000, None)]


def test_partial_is_for_a_worker_only(tmp_path):
    import pytest

    store = ObservationStore(tmp_path / "x.db")
    sid = store.start_session(apab_version="t", settings={}, started_ms=1000)
    with pytest.raises(ValueError):
        store.record_universe(sid, [_row("a", True)], 2000, partial=True)
    store.close()


async def test_apply_is_sliced_over_turns_and_sorts_in_a_thread(tmp_path, monkeypatch):
    """The live shed / re-add of test_observe_controller_wiring, watched from the loop: the action
    gives the loop back between its steps, the subscription order is sorted in a worker thread,
    and the coverage of the shed relationship ends ``shed`` in the step that removes it."""
    from test_observe_controller_wiring import FAST, HIGH, LOW, X_TOKENS, box, push_all, script
    from test_observe_runtime import wait_for

    import apab.observe.controller_wiring as cw

    threaded: list[str] = []
    real = asyncio.to_thread

    async def to_thread(fn, *a, **kw):
        threaded.append(getattr(fn, "__name__", str(fn)))
        return await real(fn, *a, **kw)

    monkeypatch.setattr(cw.asyncio, "to_thread", to_thread)
    b = box(tmp_path, FAST)
    rt = b.rt
    sig = [LOW]
    script(b, sig)
    task = asyncio.create_task(rt.run())
    await wait_for(lambda: b.feeds and rt.coverage is not None, task)
    feed = b.feeds[0]
    push_all(feed, list(feed.assets))
    await wait_for(lambda: rt.coverage.covered("x-ai"), task)
    steps: list[tuple[bool, bool, bool]] = []  # per turn while busy: (x-ai evaluated, tokens subscribed, covered)

    async def watch():
        while True:
            if rt._ctl.busy:
                steps.append(("x-ai" in rt.evaluators, bool(set(X_TOKENS) & rt.subscribed),
                              "x-ai" in rt.coverage.tracked()))
            await asyncio.sleep(0)

    w = asyncio.ensure_future(watch())
    sig[0] = HIGH
    await wait_for(lambda: "x-ai" in rt._ctl.held and not rt._ctl.busy, task)
    w.cancel()
    rt.stop()
    await asyncio.wait_for(task, 5)
    b.db.close()
    shed_turns = [s for s in steps if not s[0]]
    assert len(shed_turns) >= 2  # the shed gave the loop back at least once before it was done
    assert all(not covered for _ev, _sub, covered in shed_turns)  # coverage ended with the shed itself
    assert "_subscription_order" in threaded
    assert set(rt._ctl.last_apply) >= {"shed", "subscribe_total", "record"}
