"""Hot-path guarantees behind observe mode's CPU budget (also used by trading, same semantics):

* an order book's snapshot (levels sorted) is built once and reused until the book changes;
* the feed's price_change path never builds one (``has_snapshot`` / ``top`` instead);
* cached snapshots and top-of-book answers always equal a fresh build;
* the faster number / frame parsing gives exactly what the Decimal-based parsing gave;
* a loose throughput floor for the feed path on deep books.
"""

from __future__ import annotations

import asyncio
import json
import math
import random
import time
from decimal import Decimal, InvalidOperation

import apab.polymarket.books as books_module
from apab.arb.detector import RelationshipEvaluator
from apab.config import Settings
from apab.models import Market, Relationship, RelationshipKind, RelationshipMarket, Side
from apab.polymarket.books import OrderBookStore
from apab.polymarket.ws import MarketFeed, _num, parse_frame


class Clock:
    def __init__(self, t: float = 1000.0):
        self.t = t

    def __call__(self) -> float:
        return self.t


def count_snapshots(monkeypatch) -> list[int]:
    """Count the BookSnapshot objects the store builds."""
    built = [0]
    real = books_module.BookSnapshot

    def make(*args, **kwargs):
        built[0] += 1
        return real(*args, **kwargs)

    monkeypatch.setattr(books_module, "BookSnapshot", make)
    return built


# ------------------------------------------------------------------------------------- snapshots


def test_a_snapshot_is_built_once_and_reused_until_the_book_changes(monkeypatch):
    built = count_snapshots(monkeypatch)
    clock = Clock()
    s = OrderBookStore(clock=clock)
    s.apply_snapshot("t", [(0.40, 10), (0.39, 5)], [(0.42, 7), (0.45, 1)])
    assert built[0] == 0  # nothing is built until somebody reads the book
    first = s.get("t")
    assert s.get_fresh("t", 3000) is first and s.get("t") is first and built[0] == 1
    assert [lv.price for lv in first.bids] == [0.40, 0.39] and [lv.price for lv in first.asks] == [0.42, 0.45]
    # liveness, dirt and a dropped connection do not change the levels: same snapshot
    clock.t += 1
    s.mark_feed_alive(["t"])
    s.mark_dirty("t", "test")
    assert s.get("t") is first and s.get_fresh("t", 3000) is None
    s.apply_snapshot("t", [(0.40, 10), (0.39, 5)], [(0.42, 7), (0.45, 1)])  # healed by a new snapshot
    changes = [
        lambda: s.apply_level("t", Side.BUY, 0.41, 3),
        lambda: s.apply_level("t", "SELL", 0.45, 0),
        lambda: s.set_tick_size("t", 0.001),
        lambda: s.mark_validated(["t"]),
        lambda: s.apply_snapshot("t", [(0.3, 1)], [(0.5, 2)], mark_alive=False),
    ]
    for change in changes:
        before = s.get("t")
        n = built[0]
        clock.t += 0.5
        change()
        after = s.get("t")
        assert after is not before and after != before
        assert s.get("t") is after and built[0] == n + 1  # rebuilt once, then reused
    s.forget(["t"])
    assert s.get("t") is None and not s.has_snapshot("t") and s.top("t") is None


def _random_op(rng: random.Random, tokens: list[str]):
    t = rng.choice(tokens)
    price = lambda: rng.choice([0.0, 1.0, -0.2, float("nan"), *[round(rng.uniform(0.01, 0.99), 2)] * 8])  # noqa: E731
    kind = rng.random()
    if kind < 0.15:
        levels = lambda: [(price(), rng.choice([0, 5, 12.5, float("inf"), 3]))  # noqa: E731
                          for _ in range(rng.randint(0, 6))]
        bids, asks, alive, ts = levels(), levels(), rng.random() < 0.8, rng.randint(1, 9)
        return lambda s: s.apply_snapshot(t, bids, asks, exchange_ts_ms=ts, mark_alive=alive)
    if kind < 0.75:
        side = rng.choice([Side.BUY, Side.SELL, "BUY", "SELL"])
        p, size, ts = price(), rng.choice([0.0, 0.0, 4.0, 10.0, 2.5]), rng.randint(1, 9)
        return lambda s: s.apply_level(t, side, p, size, ts)
    if kind < 0.8:
        tick = rng.choice([0.01, 0.001])
        return lambda s: s.set_tick_size(t, tick)
    if kind < 0.85:
        return lambda s: s.mark_validated([t])
    if kind < 0.9:
        return lambda s: s.mark_dirty(t, "random")
    if kind < 0.95:
        return lambda s: s.mark_feed_down([t])
    if kind < 0.98:
        return lambda s: s.mark_feed_alive([t])
    return lambda s: s.forget([t])


def test_cached_snapshots_and_top_of_book_always_equal_a_fresh_build():
    """Store A is read after every change (its cache must follow); store B replays the same
    changes and is read once, so each of its snapshots is built fresh."""
    for seed in range(40):
        rng = random.Random(seed)
        tokens = ["a", "b", "c"]
        clock = Clock()
        a = OrderBookStore(clock=clock)
        ops = []
        for _ in range(60):
            op = _random_op(rng, tokens)
            clock.t += rng.choice([0.0, 0.25, 1.0])
            ops.append((clock.t, op))
            op(a)
            for t in tokens:
                snap = a.get(t)
                assert a.has_snapshot(t) is (snap is not None)
                if snap is None:
                    assert a.top(t) is None
                else:
                    assert a.top(t) == (snap.bids[0].price if snap.bids else None,
                                        snap.asks[0].price if snap.asks else None)
                    assert list(snap.bids) == sorted(snap.bids, key=lambda lv: -lv.price)
                    assert list(snap.asks) == sorted(snap.asks, key=lambda lv: lv.price)
            fresh_clock = Clock()
            b = OrderBookStore(clock=fresh_clock)
            for at, replay in ops:
                fresh_clock.t = at
                replay(b)
            for t in tokens:
                assert a.get(t) == b.get(t), (seed, t)
                assert a.get_fresh(t, 3000) == b.get_fresh(t, 3000), (seed, t)
                assert a.top(t) == b.top(t)


class _AliveReference:
    """The per-token liveness the store had before feed groups: a frame of a connection marked
    every token it carried alive (mark_feed_alive of all of them)."""

    def __init__(self, clock):
        self.clock = clock
        self.alive: dict[str, float] = {}
        self.members: dict[object, set[str]] = {}

    def join(self, tokens, group):
        for t in tokens:
            for members in self.members.values():
                members.discard(t)
            self.members.setdefault(group, set()).add(t)

    def group_alive(self, group):
        for t in self.members.get(group, ()):
            self.alive[t] = self.clock()

    def own(self, tokens):
        for t in tokens:
            self.alive[t] = self.clock()

    def down(self, tokens):
        for t in tokens:
            self.alive.pop(t, None)

    def forget(self, tokens):
        for t in tokens:
            self.alive.pop(t, None)
            for members in self.members.values():
                members.discard(t)

    def silence_ms(self, t):
        at = self.alive.get(t)
        return None if at is None else max(0.0, (self.clock() - at) * 1000.0)


def test_feed_groups_vouch_for_their_books_exactly_like_marking_each_book_alive():
    for seed in range(60):
        rng = random.Random(seed)
        clock = Clock()
        store = OrderBookStore(clock=clock)
        ref = _AliveReference(clock)
        tokens = [f"t{i}" for i in range(6)]
        groups = ["g0", "g1", "g2"]
        for _ in range(120):
            kind = rng.random()
            some = rng.sample(tokens, rng.randint(1, 3))
            if kind < 0.15:
                g = rng.choice(groups)
                store.join_feed_group(some, g)
                ref.join(some, g)
            elif kind < 0.45:
                g = rng.choice(groups)
                store.mark_group_alive(g)
                ref.group_alive(g)
            elif kind < 0.55:
                store.mark_feed_alive(some)
                ref.own(some)
            elif kind < 0.62:
                t, alive = some[0], rng.random() < 0.7
                store.apply_snapshot(t, [(0.4, 1)], [(0.6, 1)], mark_alive=alive)
                if alive:  # the feed's own snapshot is a sign of life, a REST one is not
                    ref.own([t])
            elif kind < 0.67:
                t, had = some[0], store.has_snapshot(some[0])
                store.apply_level(t, Side.BUY, 0.41, 2)
                if had:  # a delta is a sign of life (one without a snapshot marks the book dirty)
                    ref.own([t])
            elif kind < 0.75:
                store.mark_feed_down(some)
                ref.down(some)
            elif kind < 0.8:
                store.forget(some)
                ref.forget(some)
            else:
                clock.t += rng.choice([0.0, 0.001, 0.5, 2.0])
            for t in tokens:
                assert store.silence_ms(t) == ref.silence_ms(t), (seed, t)
                assert (store.get_fresh(t, 1000.0) is None) == (
                    store.get(t) is None or store.is_dirty(t) or ref.silence_ms(t) is None
                    or ref.silence_ms(t) > 1000.0), (seed, t)


def test_an_evaluation_reads_each_book_once_and_reuses_it_until_it_changes(monkeypatch):
    clock = Clock()
    store = OrderBookStore(clock=clock)
    markets = {}
    for c in "ABC":
        m = Market(condition_id=c, question=c, yes_token_id=f"{c}-Y", no_token_id=f"{c}-N", neg_risk=True,
                   end_date="2099-01-01T00:00:00Z", min_order_size=5.0, event_id="E")
        markets[c] = m
        store.apply_snapshot(m.yes_token_id, [(0.30, 100), (0.29, 50)], [(0.31, 100), (0.32, 40)], min_order_size=5)
        store.apply_snapshot(m.no_token_id, [(0.69, 100), (0.68, 40)], [(0.70, 100), (0.71, 50)], min_order_size=5)
    rel = Relationship(id="r", kind=RelationshipKind.NEGRISK_PARTITION, title="r",
                       markets=[RelationshipMarket(c, c) for c in "ABC"], constraints=["exactly_one(A, B, C)"])
    ev = RelationshipEvaluator(rel, markets, Settings())
    built = count_snapshots(monkeypatch)
    first = ev.evaluate(store, budget=50.0, now_mono=clock(), now_ms=0)
    assert built[0] == 6  # each of the six books once
    second = ev.evaluate(store, budget=50.0, now_mono=clock(), now_ms=0)
    assert built[0] == 6 and second.reason == first.reason  # nothing changed: nothing rebuilt
    store.apply_level("A-Y", Side.SELL, 0.31, 60)
    ev.evaluate(store, budget=50.0, now_mono=clock(), now_ms=0)
    assert built[0] == 7  # only the changed book


# ------------------------------------------------------------------------------------- feed


class _Conn:
    def __init__(self) -> None:
        self.queue: asyncio.Queue = asyncio.Queue()
        self.sent: list[str] = []

    async def send(self, text: str) -> None:
        self.sent.append(text)

    async def close(self) -> None:
        pass

    def __aiter__(self):
        return self

    async def __anext__(self) -> str:
        return await self.queue.get()


def _deep_book(asset: str, mid: float, depth: int) -> dict:
    bids = [{"price": f"{mid - 0.001 * (i + 1):.3f}", "size": f"{10 + i}"} for i in range(depth)]
    asks = [{"price": f"{mid + 0.001 * (i + 1):.3f}", "size": f"{10 + i}"} for i in range(depth)]
    return {"event_type": "book", "asset_id": asset, "market": "0x1", "timestamp": "1", "hash": "h",
            "bids": bids, "asks": asks}


def _price_changes(rng: random.Random, assets: list[str], mids: dict[str, float], books: dict[str, dict]) -> str:
    """One price_change frame: two consistent entries (best_bid / best_ask as the book will be)."""
    entries = []
    for asset in rng.sample(assets, 2):
        side = rng.choice(["BUY", "SELL"])
        offset = 0.001 * rng.randint(2, 30)
        price = round(mids[asset] - offset if side == "BUY" else mids[asset] + offset, 3)
        size = rng.choice(["0", "15", "40"])
        levels = books[asset]["bids" if side == "BUY" else "asks"]
        if size == "0":
            levels.pop(price, None)
        else:
            levels[price] = size
        entries.append({"asset_id": asset, "price": f"{price:.3f}", "size": size, "side": side, "hash": "h",
                        "best_bid": f"{max(books[asset]['bids']):.3f}", "best_ask": f"{min(books[asset]['asks']):.3f}"})
    return json.dumps({"event_type": "price_change", "market": "0x1", "timestamp": "2", "price_changes": entries})


async def _run_feed(frames_after_books: int, depth: int, rng: random.Random):
    clock = Clock()
    store = OrderBookStore(clock=clock)
    conn = _Conn()

    async def connect(url):
        return conn

    async def never(_s):
        await asyncio.Event().wait()

    feed = MarketFeed("wss://x", store, connect=connect, clock=clock, sleep=never)
    assets = [f"a{i}" for i in range(20)]
    await feed.set_assets(assets)
    mids = {a: round(rng.uniform(0.2, 0.8), 3) for a in assets}
    books = {}
    for a in assets:
        frame = _deep_book(a, mids[a], depth)
        books[a] = {"bids": {float(lv["price"]): lv["size"] for lv in frame["bids"]},
                    "asks": {float(lv["price"]): lv["size"] for lv in frame["asks"]}}
        conn.queue.put_nowait(json.dumps(frame))
    texts = [_price_changes(rng, assets, mids, books) for _ in range(frames_after_books)]
    task = asyncio.create_task(feed.run())
    try:
        started = time.perf_counter()
        for text in texts:
            conn.queue.put_nowait(text)
        while not conn.queue.empty() or feed.stats()["frames"] < len(texts) + len(assets):
            await asyncio.sleep(0)
        elapsed = time.perf_counter() - started
        dirty = {a for a in assets if store.is_dirty(a)}  # before the stop marks every book down
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
    return store, books, dirty, elapsed


async def test_the_feed_applies_price_changes_without_building_snapshots(monkeypatch):
    built = count_snapshots(monkeypatch)
    store, books, dirty, _ = await _run_feed(300, depth=40, rng=random.Random(7))
    assert built[0] == 0  # the integrity checks read has_snapshot() / top(), never a whole snapshot
    assert dirty == set()  # every best_bid / best_ask check passed
    for a in books:
        snap = store.get(a)
        assert {lv.price: lv.size for lv in snap.bids} == {p: float(s) for p, s in books[a]["bids"].items()}
        assert {lv.price: lv.size for lv in snap.asks} == {p: float(s) for p, s in books[a]["asks"].items()}


async def test_feed_throughput_floor_on_deep_books():
    """Loose floor (catches a return of per-entry snapshot builds on deep books, not jitter):
    1,500 price_change frames over 20 books of 150 levels a side."""
    *_, elapsed = await _run_feed(1500, depth=150, rng=random.Random(3))
    assert elapsed / 1500 < 0.0015, f"{elapsed / 1500 * 1e6:.0f} us per frame"


# ------------------------------------------------------------------------------------- parsing


def _num_reference(value):
    """The Decimal-based parser the feed used before (kept here as the reference)."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int | float):
        f = float(value)
        return f if math.isfinite(f) else None
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        f = float(Decimal(value.strip()))
    except (InvalidOperation, ValueError):
        return None
    return f if math.isfinite(f) else None


def test_number_parsing_is_exactly_the_decimal_parsing():
    cases = ["0.48", ".48", "48", "48.", "1e-3", "1E+2", " 0.5 ", "\t0.25\n", " 0.75 ", "", "   ", "abc",
             "nan", "NaN", "-nan", "inf", "-Infinity", "sNaN", "1_000.5", "1__0", "_1", "0x10", "1e400", "-1e400",
             "1e-400", "-0", "+0.5", "0.1234567890123456789", "12345678901234567890.5", "٣.٥", "0.5.1",
             "1 0", None, True, False, 0, 7, 0.25, float("nan"), float("inf"), Decimal("0.5"), [], {}]
    rng = random.Random(11)
    for _ in range(3000):
        digits = rng.randint(1, 20)
        cases.append(f"{rng.uniform(0, 10 ** rng.randint(0, 6)):.{digits}f}")
        cases.append(f"{rng.uniform(1, 9):.{digits}f}e{rng.randint(-30, 30)}")
    for value in cases:
        got, want = _num(value), _num_reference(value)
        assert got == want or (got is None and want is None), (value, got, want)
        if got is not None:
            assert math.copysign(1.0, got) == math.copysign(1.0, want)


def _parse_frame_reference(text):
    s = text.strip() if isinstance(text, str) else ""
    if not s or s[0] not in "[{":
        return []
    try:
        data = json.loads(s)
    except ValueError:
        return []
    if isinstance(data, dict):
        return [data]
    if isinstance(data, list):
        return [e for e in data if isinstance(e, dict)]
    return []


def test_frame_parsing_is_unchanged():
    frames = ['{"a": 1}', ' {"a": 1}', '{"a": 1}\n', '\n[{"a": 1}, 2, "x", {"b": 2}]\r\n', "PONG", " PONG ", "",
              "   ", "[", "{", "[1, 2]", "3", '"x"', "null", '{"a": 1} trailing', None, b'{"a": 1}', 5]
    for text in frames:
        assert parse_frame(text) == _parse_frame_reference(text), text


async def test_feed_health_is_the_connection_part_of_stats_without_per_book_work(monkeypatch):
    store = OrderBookStore(clock=Clock())
    feed = MarketFeed("wss://x", store, max_assets_per_connection=3)
    await feed.set_assets([f"a{i}" for i in range(7)])
    feed._shards[1].connected = True
    calls = []
    monkeypatch.setattr(store, "is_dirty", lambda t: calls.append(t) or True)
    health = feed.health()
    assert calls == []  # no per-asset work
    stats = feed.stats()
    assert health == {"connections": stats["connections"], "connected": stats["connected"],
                      "shards": [{k: s[k] for k in ("index", "assets", "connected", "lagging", "lag_ms")}
                                 for s in stats["shards"]]}
    assert (health["connections"], health["connected"]) == (3, 1)
