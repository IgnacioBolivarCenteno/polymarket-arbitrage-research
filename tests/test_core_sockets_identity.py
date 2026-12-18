"""Identity of the two sockets: the same scripted, seeded per-connection streams (20
connections: snapshots, level changes and removals, consistent and inconsistent tops, tick
changes, unsolicited snapshots as resync answers bring them, broadcasts, arrays, unsubscribed
tokens, garbage and benign text) fed through a loopback TLS server to a MarketFeed reading with
Python's sockets (websockets) and with the core's (CoreSockets): the final book of every token,
the per-token change counts, the ORDER of the changes and of the usability changes per
connection, and the feed's counters are identical.

Across connections the interleaving is not defined (it is the network's and the scheduler's,
with either sockets), so only per-connection orders are compared. Timing-dependent inputs are
switched off for the comparison (no PING, lag limit off, resync requests off: the streams carry
their own resync answers), because they depend on when the loop runs, not on the sockets."""

from __future__ import annotations

import asyncio
import json
import random
import threading
import time
from pathlib import Path

import pytest
from ws_loopback import LoopbackServer, Peer

from apab.polymarket.books import OrderBookStore
from apab.polymarket.core_sockets import CoreSockets
from apab.polymarket.ws import WS_CONNECT_OPTIONS, MarketFeed, PythonSockets

apab_core = pytest.importorskip("apab_core")
if not hasattr(apab_core, "Net"):
    pytest.skip("apab_core without its sockets (0.2.0 or later)", allow_module_level=True)

PER_CONN = 6
CONNS = 20
MESSAGES = 150


def _px(rng: random.Random) -> str:
    return f"{rng.randint(1, 99) / 100:.2f}"


def script_for(tokens: list[str]) -> list[str]:
    """The stream of one connection (seeded by its tokens)."""
    rng = random.Random("|".join(tokens))
    books: dict[str, dict[str, dict[str, float]]] = {}
    out: list[str] = []

    def snapshot(t: str, ts: int) -> dict:
        bids = {f"{rng.randint(1, 45) / 100:.2f}": float(rng.randint(1, 50)) for _ in range(rng.randint(0, 6))}
        asks = {f"{rng.randint(55, 99) / 100:.2f}": float(rng.randint(1, 50)) for _ in range(rng.randint(0, 6))}
        books[t] = {"BUY": bids, "SELL": asks}
        return {"event_type": "book", "asset_id": t, "market": "m" + t, "timestamp": str(ts), "hash": f"h{ts}",
                "bids": [{"price": p, "size": f"{s:g}"} for p, s in bids.items()],
                "asks": [{"price": p, "size": f"{s:g}"} for p, s in asks.items()]}

    def top(t: str) -> tuple[str, str]:
        b, a = books[t]["BUY"], books[t]["SELL"]
        bb = max((p for p, s in b.items() if s > 0), key=float, default="0")
        ba = min((p for p, s in a.items() if s > 0), key=float, default="1")
        return bb, ba

    ts = 1_700_000_000_000
    for t in tokens:
        if rng.random() < 0.85:
            out.append(json.dumps(snapshot(t, ts)))
    for _ in range(MESSAGES):
        ts += rng.randint(0, 3)
        r = rng.random()
        if r < 0.55:
            entries = []
            for t in rng.sample(tokens, rng.randint(1, 3)):
                side = rng.choice(["BUY", "SELL"])
                price = f"{rng.randint(1, 45) / 100:.2f}" if side == "BUY" else f"{rng.randint(55, 99) / 100:.2f}"
                size = "0" if rng.random() < 0.25 else str(rng.randint(1, 80))
                if t in books:
                    books[t][side][price] = float(size)
                bb, ba = top(t) if t in books else ("0", "1")
                if rng.random() < 0.12:  # a top that disagrees (pending, then confirmed or not)
                    bb = _px(rng)
                entries.append({"asset_id": t, "price": price, "size": size, "side": side, "hash": "x",
                                "best_bid": bb, "best_ask": ba})
            if rng.random() < 0.05:
                entries.append({"asset_id": "unsubscribed", "price": "0.5", "size": "1", "side": "BUY"})
            out.append(json.dumps({"event_type": "price_change", "market": "m", "timestamp": str(ts),
                                   "price_changes": entries}))
        elif r < 0.65:
            t = rng.choice(tokens)
            out.append(json.dumps(snapshot(t, ts)))  # (as a resync's answer brings it)
        elif r < 0.70:
            t = rng.choice(tokens)
            out.append(json.dumps({"event_type": "tick_size_change", "asset_id": t, "market": "m",
                                   "old_tick_size": "0.01", "new_tick_size": rng.choice(["0.001", "0.01", "2"])}))
        elif r < 0.78:
            t = rng.choice(tokens)
            if t in books:
                bb, ba = top(t)
                out.append(json.dumps({"event_type": "best_bid_ask", "asset_id": t, "market": "m", "best_bid": bb,
                                       "best_ask": ba, "spread": "0.1", "timestamp": str(ts)}))
        elif r < 0.82:
            out.append(json.dumps([{"event_type": "new_market", "market": "n", "id": str(ts % 7),
                                    "timestamp": "1"}, {"event_type": "market_resolved", "market": "r",
                                                         "id": "1", "timestamp": "1"}, 7]))
        elif r < 0.86:
            out.append(rng.choice(["NO NEW ASSETS", "garbage{", "[1,2", "{\"event_type\": 5}", "  "]))
        elif r < 0.90:
            t = rng.choice(tokens)  # a malformed price_change (old schema) or bad levels
            out.append(json.dumps(rng.choice([
                {"event_type": "price_change", "asset_id": t, "changes": []},
                {"event_type": "price_change", "market": "m", "timestamp": str(ts),
                 "price_changes": [{"asset_id": t, "price": "1.5", "size": "3", "side": "BUY"}]},
                {"event_type": "book", "asset_id": t, "bids": [{"price": "x"}], "asks": []}])))
        else:
            t = rng.choice(tokens)
            if t in books:
                bb, ba = top(t)
                out.append(json.dumps({"event_type": "price_change", "market": "m", "timestamp": str(ts),
                                       "price_changes": [{"asset_id": t, "price": bb if bb != "0" else "0.01",
                                                          "size": str(rng.randint(1, 9)), "side": "BUY",
                                                          "best_bid": bb if bb != "0" else "0.01",
                                                          "best_ask": ba}]}))
                if bb != "0":
                    books[t]["BUY"][bb] = float(json.loads(out[-1])["price_changes"][0]["size"])
                else:
                    books[t]["BUY"]["0.01"] = float(json.loads(out[-1])["price_changes"][0]["size"])
    return out


class Server:
    def __init__(self) -> None:
        self.stop = threading.Event()
        self.sent = 0
        self.lock = threading.Lock()

    def __call__(self, peer: Peer) -> None:
        peer.handshake()
        first = json.loads(peer.recv_text())
        stream = script_for(list(first["assets_ids"]))
        for text in stream:
            peer.send_text(text)
        with self.lock:
            self.sent += len(stream)
        while not self.stop.wait(0.05):
            pass


async def run_feed(tmp_path: Path, kind: str) -> dict:
    srv_script = Server()
    srv = LoopbackServer(tmp_path, srv_script)
    store = OrderBookStore()
    if kind == "python":
        import websockets  # noqa: PLC0415

        ctx = srv.client_context()
        opts = {k: v for k, v in WS_CONNECT_OPTIONS.items() if k != "proxy"}
        sockets = PythonSockets(connect=lambda url: websockets.connect(url, ssl=ctx, **opts))
    else:
        sockets = CoreSockets(extra_root_der=srv.ca_der)
    feed = MarketFeed(srv.url, store, sockets=sockets, max_assets_per_connection=PER_CONN, monitor_loop=False,
                      ping_interval_s=1000.0, pong_timeout_s=10_000.0, max_feed_lag_ms=0,
                      resync_interval_s=1e9, refusal_file=str(tmp_path / f"refusal-{kind}.json"))
    tokens = [f"t{i:03d}" for i in range(PER_CONN * CONNS)]
    shard_of: dict[str, int] = {}
    changes: dict[int, list[str]] = {}
    counts: dict[str, int] = {}

    def on_change(token: str) -> None:
        counts[token] = counts.get(token, 0) + 1
        changes.setdefault(shard_of.get(token, -1), []).append(token)

    store.add_listener(on_change)
    usab_log: list[str] = []

    class LoggedSet(set):  # the store's usability log, in the order it is written (never drained here)
        def add(self, t: str) -> None:
            usab_log.append(t)
            super().add(t)

        def update(self, *its) -> None:
            for it in its:
                for t in list(it):
                    self.add(t)

    store._usab = LoggedSet(store._usab)
    await feed.set_assets(tokens)
    for s in feed._shards:
        for t in s.assets:
            shard_of[t] = s.index
    task = asyncio.create_task(feed.run())
    try:
        end = time.monotonic() + 60
        while time.monotonic() < end:
            await asyncio.sleep(0.05)
            if feed.stats()["connected"] == CONNS and srv_script.sent and \
                    feed.stats()["frames"] >= srv_script.sent and len(srv.peers) == CONNS:
                with srv_script.lock:
                    if feed.stats()["frames"] == srv_script.sent:
                        break
        await asyncio.sleep(0.3)
        st = feed.stats()
        usab = list(usab_log)
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        srv_script.stop.set()
        srv.close()
    books = {}
    for t in tokens:
        b = store.get(t)
        books[t] = (None if b is None else (tuple((lv.price, lv.size) for lv in b.bids),
                                            tuple((lv.price, lv.size) for lv in b.asks), b.tick_size,
                                            b.book_hash, b.exchange_ts_ms),
                    store.is_dirty(t), store.is_pending(t), store.unusable_reason(t))
    keep = ("frames", "bytes", "other_bytes", "dirty", "pending", "resync_requests", "dirty_marks", "top_dirty_marks",
            "pending_set", "pending_cleared", "pending_snapshot", "pending_expired", "deltas_without_snapshot",
            "handler_errors", "connections", "connected", "assets")
    return {"books": books, "counts": counts,
            "changes": {k: v for k, v in sorted(changes.items())},
            "usability": {i: [t for t in usab if shard_of.get(t) == i] for i in range(CONNS)},
            "stats": {k: st[k] for k in keep}, "sent": srv_script.sent,
            "per_shard_frames": sorted((s["index"], s["frames"], s["bytes"]) for s in st["shards"])}


async def test_python_and_core_sockets_give_identical_books_counts_orders_and_counters(tmp_path):
    (tmp_path / "py").mkdir()
    (tmp_path / "core").mkdir()
    py = await run_feed(tmp_path / "py", "python")
    core = await run_feed(tmp_path / "core", "core")
    assert py["stats"]["frames"] == py["sent"] > CONNS * MESSAGES * 0.8  # everything arrived
    assert core["stats"]["frames"] == core["sent"] == py["sent"]
    assert py["stats"]["dirty_marks"] > 0 and py["stats"]["pending_set"] > 0  # the streams exercise the rules
    assert core["books"] == py["books"]
    assert core["counts"] == py["counts"]
    assert core["changes"] == py["changes"]
    assert core["usability"] == py["usability"]
    assert core["stats"] == py["stats"]
    assert core["per_shard_frames"] == py["per_shard_frames"]
