"""The replay benchmark and worker processes: worker mode (``--worker I/K``) feeds the worker's own
tokens on sockets of the live size (as a live worker's feed holds them), and an archive written by
worker processes replays as one recording (metas merged, connections of each process apart)."""

from __future__ import annotations

import json
import sqlite3
from datetime import UTC, datetime

import pytest
import zstandard
from test_observe_replay_bench import MARKETS, T0, books, price_change, seed_catalog, write_recording

from apab.observe.replay_bench import CONN_STRIDE, Replay, _conn, _first_meta


@pytest.fixture
def recording(tmp_path):
    archive, catalog = tmp_path / "archive", tmp_path / "catalog" / "apab.db"
    catalog.parent.mkdir()
    seed_catalog(catalog)
    write_recording(archive)
    return archive, catalog


def windows(db) -> list[tuple]:
    conn = sqlite3.connect(db)
    try:
        return conn.execute("SELECT opened_ms, closed_ms, close_reason FROM obs_windows").fetchall()
    finally:
        conn.close()


def test_worker_mode_feeds_its_tokens_on_sockets_of_the_live_size(recording, tmp_path):
    archive, catalog = recording
    rp = Replay(archive, catalog, tmp_path / "w", worker=(0, 2),
                overrides={"polymarket": {"ws_max_assets_per_connection": 2}})
    res = rp.run()
    assert res.universe["relationships"] == 1  # the one component is worker 0's
    assert len(rp.shards) == 3 and all(len(s.assets) == 2 for s in rp.shards.values())  # 6 tokens / 2 per socket
    assert res.assignment["sockets"] == 3 and res.assignment["tokens_per_socket"] == 2
    # every "book" frame of the recording (6 tokens) reaches 3 sockets as 3 frames
    assert res.frames > 24
    (w,) = windows(rp.rt.db_path)
    assert w[0] - T0 == 2150  # opened as with the one process (it ends "lag": two of these sockets carry no
    # frame between the snapshots - the synthetic heartbeat is on token 105 only - as a quiet live socket would)
    # one socket of the live size (200): exactly the one process's window
    rp2 = Replay(archive, catalog, tmp_path / "w2", worker=(0, 2))
    rp2.run()
    assert len(rp2.shards) == 1
    assert [(o - T0, c - T0, r) for o, c, r in windows(rp2.rt.db_path)] == [(2150, 7150, "gone")]
    # the other worker has nothing: no frame reaches it
    rp1 = Replay(archive, catalog, tmp_path / "w1", worker=(1, 2))
    res1 = rp1.run()
    assert res1.universe["relationships"] == 0 and res1.frames == 0


def test_split_sends_each_event_to_its_tokens_socket(recording, tmp_path):
    archive, catalog = recording
    rp = Replay(archive, catalog, tmp_path / "w", worker=(0, 2),
                overrides={"polymarket": {"ws_max_assets_per_connection": 2}})
    rp._build()
    route = rp._route
    a, b = "101", "103"
    assert route[a] != route[b]
    ev = {"event_type": "price_change", "market": "0xa1",
          "price_changes": [{"asset_id": a, "price": "0.3"}, {"asset_id": b, "price": "0.3"},
                            {"asset_id": "999", "price": "0.1"}]}
    parts = dict(rp._split(json.dumps(ev)))
    assert set(parts) == {route[a], route[b]}
    assert [c["asset_id"] for c in json.loads(parts[route[a]])["price_changes"]] == [a]
    assert rp._split(json.dumps({"event_type": "book", "asset_id": "999"})) == []  # not its token
    assert rp._split(json.dumps({"event_type": "market_wide"})) == [(0, '{"event_type": "market_wide"}')]
    rp.loop.close()
    rp.db.close()


def write_worker_recording(archive) -> None:
    """The synthetic recording as two worker processes would write it: worker 0 holds markets 0xa1
    and 0xa2 on its connection 0, worker 1 market 0xa3 on ITS connection 0; each file starts
    with its own full meta (the same relationship: one component)."""
    hour = datetime.fromtimestamp(T0 / 1000, UTC)
    day = archive / hour.strftime("%Y/%m/%d")
    day.mkdir(parents=True, exist_ok=True)
    split = {0: ["0xa1", "0xa2"], 1: ["0xa3"]}
    for w, cids in split.items():
        toks = [t for c in cids for t in MARKETS[c]]
        meta = {"full": True, "why": "start", "apab_version": "test",
                "settings": {"observe": {"sample_interval_s": 0.5}, "strategy": {}, "polymarket": {}},
                "universe": {"nr-synth": {"members": [[f"m{i}", c] for i, c in enumerate(MARKETS)]}} if w == 0 else {},
                "markets": {c: {"yes_token_id": MARKETS[c][0], "no_token_id": MARKETS[c][1]} for c in cids},
                "events": {}, "market_info": {}}
        recs = [(T0 + w, "meta", None, meta), (T0 + 10 + w, "sub", 0, {"assets": toks}),
                (T0 + 20 + w, "open", 0, {"assets": toks})]
        for step in range(24):
            t = T0 + 100 + 500 * step + w
            if step in (0, 4, 14):
                ask, bid = {0: (0.36, 0.32), 4: (0.30, 0.25), 14: (0.36, 0.32)}[step]
                recs.append((t, "ws", 0, [b for b in books(t, ask, bid) if b["asset_id"] in toks]))
            elif step == 6 and w == 0:
                recs.append((t, "ws", 0, [price_change(t, "101", "0xa1", "SELL", 0.29, 100, 0.25, 0.29)]))
            else:  # each connection's heartbeat: a trade on one of its tokens
                recs.append((t, "ws", 0, {"event_type": "last_trade_price", "asset_id": toks[0], "market": cids[0],
                                          "price": "0.3", "size": "1", "side": "BUY", "timestamp": str(t - 30)}))
        lines = "".join(json.dumps({"t": t, "k": k, "c": c, "d": d}, separators=(",", ":")) + "\n"
                        for t, k, c, d in recs)
        (day / f"{hour:%H}.w{w}.jsonl.zst").write_bytes(zstandard.ZstdCompressor().compress(lines.encode()))


def test_an_archive_of_worker_processes_replays_as_one_recording(tmp_path):
    archive, catalog = tmp_path / "archive", tmp_path / "catalog" / "apab.db"
    catalog.parent.mkdir()
    seed_catalog(catalog)
    write_worker_recording(archive)
    t0, meta = _first_meta(archive)
    assert t0 == T0 and set(meta["markets"]) == set(MARKETS) and set(meta["universe"]) == {"nr-synth"}
    assert _conn({"c": 0, "w": 1}) == 2 * CONN_STRIDE and _conn({"c": 3}) == 3 and _conn({"c": None, "w": 0}) is None
    rp = Replay(archive, catalog, tmp_path / "w")
    res = rp.run()
    assert set(rp.shards) == {CONN_STRIDE, 2 * CONN_STRIDE}  # each worker's connection 0, apart
    assert res.universe["tokens"] == 6 and res.universe["tokens_in_both"] == 6
    (w,) = windows(rp.rt.db_path)
    assert w[2] == "gone" and w[0] - T0 == pytest.approx(2151, abs=2)
