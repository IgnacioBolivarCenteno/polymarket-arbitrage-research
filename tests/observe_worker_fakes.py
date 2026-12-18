"""Offline fakes for the worker-process tests (tests/test_observe_workers.py): imported by the
spawned worker processes through ``parts`` (``"observe_worker_fakes:parts"``), so they live in a
module of their own. Two negRisk partitions on disjoint markets (two components); the feed puts a
book on every subscribed token with an opportunity (asks 0.45 + 0.45 < 1) and keeps it alive."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from pathlib import Path

from apab.config import ExecutionSettings, GeneralSettings, PolymarketSettings, Settings, StrategySettings
from apab.models import Event, Market, Relationship, RelationshipKind, RelationshipMarket, RelationshipStatus
from apab.polymarket.clob import ClobMarketInfo
from apab.storage.db import Database

END = (datetime.now(UTC) + timedelta(days=10)).strftime("%Y-%m-%dT%H:%M:%SZ")
EVENTS = {"E1": {"0xa1": ("101", "102"), "0xa2": ("103", "104")},
          "E2": {"0xb1": ("201", "202"), "0xb2": ("203", "204")}}
X_EVENTS = {"E3": {"0xc1": ("301", "302")}, "E4": {"0xc2": ("303", "304")}}  # seed_x: a third, non-partition one
MARKETS = {cid: toks for ms in (*EVENTS.values(), *X_EVENTS.values()) for cid, toks in ms.items()}
RIDS = {"E1": "nr-a", "E2": "nr-b"}
WORKER_KWARGS = {"debounce_s": 0.0, "reload_interval_s": 1000.0, "resolution_interval_s": 1000.0,
                 "status_interval_s": 1000.0, "window_recheck_s": 0.05, "tick_interval_s": 0.05}


def make_settings(tmp_path: Path, **observe) -> Settings:
    data = tmp_path / "data"
    return Settings(
        general=GeneralSettings(data_dir=str(data), db_path=str(data / "apab.db")),
        polymarket=PolymarketSettings(gamma_url="https://gamma.test", clob_url="https://clob.test",
                                      rest_resync_interval_s=1000.0),
        strategy=StrategySettings(min_roi=0.5),
        execution=ExecutionSettings(mode="paper"),
        observe={"sample_interval_s": 0.05, "status_every_s": 0.2, "worker_stagger_s": 0.0, "stop_timeout_s": 10.0,
                 "hang_timeout_s": 60.0, **observe},
    )


def seed(db: Database) -> None:
    for eid, markets in EVENTS.items():
        db.upsert_events([Event(event_id=eid, slug=eid.lower(), title=f"{eid}?", neg_risk=True, liquidity=50_000.0,
                                volume=90_000.0, tags=("Politics",))])
        db.upsert_markets([Market(condition_id=c, question=f"Will {c} win?", yes_token_id=y, no_token_id=n,
                                  event_id=eid, neg_risk=True, end_date=END, min_order_size=5.0)
                           for c, (y, n) in markets.items()])
        aliases = [f"m{i}" for i in range(len(markets))]
        db.save_relationship(Relationship(
            id=RIDS[eid], kind=RelationshipKind.NEGRISK_PARTITION, title=f"{eid}?",
            markets=[RelationshipMarket(a, c) for a, c in zip(aliases, markets, strict=True)],
            constraints=[f"exactly_one({', '.join(aliases)})"], status=RelationshipStatus.VERIFIED,
            verification={"event_id": eid}))


def seed_x(db: Database) -> None:
    """:func:`seed` and a cross-event relationship ``x-ai`` (implies) on two markets of their own:
    a third component, outside a panel of partitions."""
    seed(db)
    for eid, markets in X_EVENTS.items():
        db.upsert_events([Event(event_id=eid, slug=eid.lower(), title=f"{eid}?", neg_risk=False, liquidity=50_000.0,
                                volume=90_000.0, tags=("Politics",))])
        db.upsert_markets([Market(condition_id=c, question=f"Will {c} happen?", yes_token_id=y, no_token_id=n,
                                  event_id=eid, neg_risk=False, end_date=END, min_order_size=5.0)
                           for c, (y, n) in markets.items()])
    db.save_relationship(Relationship(id="x-ai", kind=RelationshipKind.CROSS_EVENT, title="x",
                                      markets=[RelationshipMarket("a", "0xc1"), RelationshipMarket("b", "0xc2")],
                                      constraints=["implies(a, b)"], status=RelationshipStatus.ACTIVE))


class FakeFeed:
    def __init__(self, store, on_event):
        self.store = store
        self.on_event = on_event
        self.assets: list[str] = []
        self.frames = 0
        self.running = False

    async def set_assets(self, tokens) -> None:
        new = set(tokens) - set(self.assets)
        self.assets = list(tokens)
        if new and self.running:  # as the market feed does: a snapshot of each newly subscribed token
            self._put_all()

    def _put_all(self) -> None:
        mine = set(self.assets)
        for yes, no in MARKETS.values():
            if yes in mine or no in mine:
                self.frames += 1
                self.store.apply_snapshot(yes, [(0.40, 100.0)], [(0.45, 100.0)], min_order_size=5)
                self.store.apply_snapshot(no, [(0.55, 100.0)], [(0.60, 100.0)], min_order_size=5)

    async def run(self) -> None:
        self.running = True
        self._put_all()
        while True:
            self.store.mark_feed_alive(self.assets)
            await asyncio.sleep(0.02)

    def stats(self) -> dict:
        return {"connected": 1, "connections": 1, "frames": self.frames, "lag_ms": 3.0,
                "shards": [{"index": 0, "assets": len(self.assets), "connected": True, "lag_ms": 3.0}]}


class FakeClob:
    async def get_market_info(self, cid: str) -> ClobMarketInfo | None:
        yes, no = MARKETS[cid]
        nr = not any(cid in ms for ms in X_EVENTS.values())
        return ClobMarketInfo(condition_id=cid, tick_size=0.01, min_order_size=5.0, neg_risk=nr, fee_rate=0.0,
                              fee_exponent=1.0, fee_taker_only=True, accepting_orders=True,
                              tokens={"YES": yes, "NO": no})

    async def get_books(self, tokens):
        return {}


class FakeGamma:
    async def get_markets(self, *, condition_ids=(), **filters):
        return [{"conditionId": c, "closed": False} for c in condition_ids]


def parts(settings: Settings, index: int) -> dict:
    return {"db": Database(settings.general.db_path), "gamma": FakeGamma(), "clob": FakeClob(),
            "feed_factory": FakeFeed, "runtime_kwargs": WORKER_KWARGS}


# ------------------------------------------------------------------------------- lock-wait measurement


def writer(path: str, index: int, k: int, seconds: float, rows_per_s: int, queue, stagger_s: float = 0.25) -> None:
    """One worker's writing on its own event loop, as the runtime does it: rows buffered on the
    loop, ``store.flush`` every second in a thread (staggered by worker index), the coverage
    checkpoint every 2 s in a thread; a 10 ms ticker measures how late the loop runs (a write
    that blocked the loop would show here). Puts its numbers on ``queue``."""
    import time  # noqa: PLC0415

    from apab.observe.store import ObservationStore  # noqa: PLC0415

    store = ObservationStore(path, worker=index, id_slot=index + 1, id_stride=k + 1, migrate=False,
                             busy_timeout_ms=60_000)
    lags: list[float] = []
    waits_ms: list[float] = []

    async def run() -> None:
        loop = asyncio.get_running_loop()
        cov = [store.insert("obs_coverage", {"session_id": 1, "relationship_id": f"w{index}-r{i}", "start_ms": 1})
               for i in range(2000)]
        wid = [store.insert("obs_windows", {"session_id": 1, "relationship_id": f"w{index}-r{i}", "kind": "k", "k": 2,
                                            "opened_ms": 1, "last_seen_ms": 1}) for i in range(200)]
        end = loop.time() + seconds
        per_tick = max(1, rows_per_s // 100)
        next_flush = loop.time() + stagger_s * index
        next_cp = loop.time() + 0.5 + 0.4 * index
        n = 0
        while loop.time() < end:
            t = loop.time()
            await asyncio.sleep(0.01)
            lags.append(loop.time() - t - 0.01)
            for _ in range(per_tick):
                n += 1
                store.insert("obs_samples", {"window_id": wid[n % len(wid)], "ts_ms": n, "cost": 1.0, "payout": 1.1,
                                             "profit": 0.1})
            store.update("obs_windows", wid[n % len(wid)], {"last_seen_ms": n})
            if loop.time() >= next_flush:
                next_flush += 1.0
                before = store.counters()["lock_wait_ms_total"]
                await asyncio.to_thread(store.flush)
                waits_ms.append(store.counters()["lock_wait_ms_total"] - before)
            if loop.time() >= next_cp:
                next_cp += 2.0
                await asyncio.to_thread(store.checkpoint_coverage, 1, n, [(cov[0], n, 0)])

    asyncio.run(run())
    store.close()
    c = store.counters()
    lags.sort()
    queue.put({"worker": index, "transactions": c["transactions"], "lock_wait_ms_max": c["lock_wait_ms_max"],
               "lock_wait_ms_total": c["lock_wait_ms_total"], "lock_waits_over_100ms": c["lock_waits_over_100ms"],
               "rows_written": c["rows_written"], "flush_errors": c["flush_errors"],
               "flush_wait_ms_p50": sorted(waits_ms)[len(waits_ms) // 2] if waits_ms else None,
               "loop_lag_ms_p99": 1000 * lags[int(len(lags) * 0.99)], "loop_lag_ms_max": 1000 * lags[-1],
               "at": time.time()})


# ------------------------------------------------------------------------------- workers that die (P8c item 8)


def _dying_store(when: int):
    """An ObservationStore whose worker 1 exits (os._exit, as a SIGKILL would end it: nothing
    closed) at its ``when``-th read of the assignment (1: during its start-up; 2: during its
    first reload), once per data directory (a marker file next to observe.db)."""
    import os  # noqa: PLC0415

    from apab.observe.store import ObservationStore  # noqa: PLC0415

    class DyingStore(ObservationStore):
        reads = 0

        def read_assignment(self, session_id, worker=None):
            DyingStore.reads += 1
            marker = Path(self.path).parent / "died-w1"
            if self.worker == 1 and DyingStore.reads == when and not marker.exists():
                marker.write_text(str(os.getpid()))
                os._exit(1)
            return super().read_assignment(session_id, worker)

    def factory(path, *, max_db_bytes, **kw):
        return DyingStore(path, max_db_bytes=max_db_bytes, **kw)

    return factory


def parts_die_at_start(settings: Settings, index: int) -> dict:
    return {**parts(settings, index), "store_factory": _dying_store(1)}


def parts_die_in_reload(settings: Settings, index: int) -> dict:
    return {**parts(settings, index), "store_factory": _dying_store(2),
            "runtime_kwargs": {**WORKER_KWARGS, "reload_interval_s": 1.5}}


# ------------------------------------------------------------------------------- network lag vs load


class LaggingFeed(FakeFeed):
    """A network stall as the controller's signals see it: one connection 22.8 s behind
    the exchange (48 of 120 lagging), while this process is idle (frames wait 3 ms after their
    receipt, loop delay p95 2 ms). ``OVERLOADED``: the process itself is behind (frames wait 1.3 s
    after their receipt, loop delay p95 400 ms) and the network is on time."""

    OVERLOADED = False

    def health(self) -> dict:
        lag = 40.0 if self.OVERLOADED else 22_839.0
        shards = [{"index": i, "assets": len(self.assets) if i == 0 else 100, "connected": True,
                   "lagging": (not self.OVERLOADED) and i < 48, "lag_ms": lag if i == 0 else 60.0}
                  for i in range(120)]
        return {"connections": 120, "connected": 120, "shards": shards}

    def frame_wait_ms(self) -> float:
        return 1300.0 if self.OVERLOADED else 3.0

    @property
    def loop_monitor(self):
        p95 = 400.0 if self.OVERLOADED else 2.0
        return type("Loop", (), {"stats": staticmethod(lambda: {"p50": 1.0, "p95": p95, "max": p95})})()


class OverloadedFeed(LaggingFeed):
    OVERLOADED = True


def _quiet_cpu(rt) -> None:
    """The event loop's CPU share at a moderate 37%: not above any mark (a test machine's own
    load must not decide)."""
    if rt._ctl is not None:
        t = [0.0]

        def cpu() -> float:
            t[0] += 0.37 * rt._ctl.cfg.period_s
            return t[0]

        rt._ctl.signals.process_time = cpu


def parts_net_lag(settings: Settings, index: int) -> dict:
    return {**parts(settings, index), "feed_factory": LaggingFeed, "runtime_kwargs": WORKER_KWARGS}


def parts_overload(settings: Settings, index: int) -> dict:
    return {**parts(settings, index), "feed_factory": OverloadedFeed, "runtime_kwargs": WORKER_KWARGS}
