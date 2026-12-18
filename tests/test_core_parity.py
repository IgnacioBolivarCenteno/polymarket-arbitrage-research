"""The compiled core (``apab_core``) against the pure-Python oracle.

Seeded random sequences run through BOTH implementations, and after every step the observable
state is compared exactly (floats by their ``repr``, so the sign of zero and the last bit count):

* store calls (:func:`test_store_calls_match_the_python_store`): snapshots (duplicate prices,
  zero / negative sizes, prices outside (0, 1), strings and ints), level changes (removals,
  crossed books, invalid levels, bad sides, older timestamps), tick sizes, dirty / pending /
  validated, feed alive / groups / lag / up / down, mirrors (and chains of them), forget, load
  counts and their folding, last trades, the injected clock moving or not; read back: the
  snapshot (and whether the same object is returned again), top, fresh entries, freshness,
  usability and its reason, meta, ages, load, versions, epoch, counters, the listeners' calls and
  the log lines;
* raw frames through two real :class:`MarketFeed` (:func:`test_frames_match_the_python_feed`):
  books (dict and list levels, numbers as strings and as JSON numbers, exponents, malformed
  ones, very long books), price changes (consistent, split, wrong and empty tops, unsubscribed
  tokens, deltas before a snapshot), tick changes, trades, best_bid_ask, broadcasts repeated on
  several sockets, unknown and missing event types, non-dict elements, escapes, invalid JSON,
  PONG and other text, duplicates, timestamps going back, disconnects and removed tokens;
  compared: the resync set, every counter of the feed, its lag state, each socket's pending
  books with their deadlines and reasons, the forwarded events, the listeners' calls (how many
  per token) and the store as above;
* numbers: the core's ``float(str)``, ``round(x, 6)`` and ``repr(float)`` against Python's.

``APAB_PARITY_N`` sets the number of sequences of each kind (default 600);
``APAB_PARITY_SEED`` (default 0) moves the seeds, for sequences nobody ran before.
Skipped, with a message, when the core is not built (``docs/core_build.md``).
"""

from __future__ import annotations

import json
import logging
import math
import os
import random
import struct

import pytest

from apab.models import Side
from apab.polymarket.books import OrderBookStore
from apab.polymarket.books_core import CoreBookStore, core_available, core_import_error

pytestmark = pytest.mark.skipif(not core_available(),
                                reason=f"the compiled core apab_core is not built ({core_import_error()}); "
                                       "see docs/core_build.md")

N = int(os.environ.get("APAB_PARITY_N", "600"))
SEED = int(os.environ.get("APAB_PARITY_SEED", "0"))  # other sequences: any other number
POOL = ["101", "102", "103", "104", "105", "106", "107"]
GROUPS = ["g1", "g2", "g3"]


def _f(x):
    """Exact comparison form of a value (floats by repr: the last bit and the sign count)."""
    if isinstance(x, float):
        return ("f", repr(x))
    if isinstance(x, bool) or x is None or isinstance(x, int | str):
        return x
    if isinstance(x, tuple | list):
        return tuple(_f(v) for v in x)
    if isinstance(x, set | frozenset):
        return ("set", tuple(sorted(_f(v) for v in x)))
    if isinstance(x, dict):
        return ("dict", tuple((_f(k), _f(v)) for k, v in x.items()))
    return repr(x)


def _snap(s):
    if s is None:
        return None
    return _f((s.token_id, [(lv.price, lv.size) for lv in s.bids], [(lv.price, lv.size) for lv in s.asks],
               s.exchange_ts_ms, s.received_mono, s.tick_size, s.min_order_size, s.book_hash))


def _meta(m):
    return None if m is None else _f((m.token_id, m.exchange_ts_ms, m.updated_ms, m.lag_ms, m.reconnect_age_ms,
                                      m.snapshot_age_ms, m.state))


def _trade(t):
    return None if t is None else _f((t.price, t.size, t.side, t.exchange_ts_ms, t.received_ms))


class _Logs(logging.Handler):
    def __init__(self):
        super().__init__(logging.DEBUG)
        self.lines: list[str] = []

    def emit(self, record):
        self.lines.append(f"{record.name}:{record.levelname}:{record.getMessage()}")


@pytest.fixture
def logs():
    h = _Logs()
    names = ("apab.polymarket.books", "apab.polymarket.ws")
    old = {}
    for n in names:
        lg = logging.getLogger(n)
        old[n] = lg.level
        lg.setLevel(logging.DEBUG)
        lg.addHandler(h)
    yield h
    for n in names:
        logging.getLogger(n).removeHandler(h)
        logging.getLogger(n).setLevel(old[n])


class Pair:
    """The two stores on one injected clock, each with a listener that logs its calls."""

    def __init__(self, logs: _Logs):
        self.t = [1000.0]
        self.logs = logs
        clock = lambda: self.t[0]  # noqa: E731
        wall = lambda: int(1_800_000_000_000 + self.t[0] * 1000)  # noqa: E731
        self.py = OrderBookStore(clock=clock, wall_ms=wall, usable_silence_ms=3000.0)
        self.rs = CoreBookStore(clock=clock, wall_ms=wall, usable_silence_ms=3000.0)
        self.calls: dict[int, list[str]] = {id(self.py): [], id(self.rs): []}
        self.py.add_listener(self.calls[id(self.py)].append)
        self.rs.add_listener(self.calls[id(self.rs)].append)
        self.last: dict[int, dict[str, object]] = {id(self.py): {}, id(self.rs): {}}

    def both(self, name, *args, **kw):
        out = []
        for s in (self.py, self.rs):
            n0 = len(self.logs.lines)
            try:
                r = ("ok", _f(getattr(s, name)(*args, **kw)))
            except Exception as exc:  # the same exception type both ways
                r = ("raised", type(exc).__name__)
            out.append((r, self.logs.lines[n0:]))
            del self.logs.lines[n0:]
        assert out[0] == out[1], (name, args, kw, out)
        return out[0][0]

    def observe(self, s, tokens):
        rows = []
        last = self.last[id(s)]
        for t in tokens:
            snap = s.get(t)
            same = snap is not None and last.get(t) is snap
            last[t] = snap
            fe = s.fresh_entry(t, 1500.0)
            rows.append((t, _snap(snap), same, _f(s.top(t)), _snap(fe[0]), _f(fe[1]), _snap(s.get_fresh(t, 3000.0)),
                         s.has_snapshot(t), s.is_dirty(t), s.is_pending(t), _f(s.silence_ms(t)),
                         _f(s.update_age_ms(t)), s.usable(t), s.unusable_reason(t), _meta(s.meta(t)),
                         _f(s.token_load(t)), _f(s.load_totals(t)), _trade(s.last_trade(t)), s.versions.get(t),
                         s.top_versions.get(t), _f(s.load_acc.get(t) and list(s.load_acc.get(t)))))
        rows.append(("global", s.epoch, s.ts_backwards, _f(s.tokens()), _f(s.count_unusable(POOL)),
                     _f(s.mirrors()), tuple(self.calls[id(s)])))
        self.calls[id(s)].clear()
        return rows

    def compare(self, rng, tokens=None):
        toks = tokens if tokens is not None else [t for t in POOL if rng.random() < 0.6]
        a = self.observe(self.py, toks)
        b = self.observe(self.rs, toks)
        for x, y in zip(a, b, strict=True):
            assert x == y, (x, y)


PRICES = [0.01, 0.1, 0.2, 0.3, 0.45, 0.5, 0.55, 0.7, 0.99, 0.0078125, 0.4999995, 1e-7, 0.123456789, 0.1 + 0.2,
          0.0, 1.0, 1.5, -0.2]
SIZES = [0.0, 1.0, 5.0, 10.5, 0.1 + 0.2, 1e-9, 1e6, -1.0]


def _price(rng):
    r = rng.random()
    if r < 0.6:
        return round(rng.randint(1, 99) / 100, 2)
    if r < 0.8:
        return rng.choice(PRICES)
    if r < 0.9:
        return str(rng.choice(PRICES))
    return rng.choice([rng.randint(0, 1), "5e-1", ".25", f"{rng.random():.9f}"])


def _size(rng):
    r = rng.random()
    if r < 0.7:
        return float(rng.randint(0, 50))
    if r < 0.9:
        return rng.choice(SIZES)
    return rng.choice([str(rng.randint(0, 9)), 3, "1e2"])


def _levels(rng, n=None):
    n = rng.randint(0, 8) if n is None else n
    out = [(_price(rng), _size(rng)) for _ in range(n)]
    if out and rng.random() < 0.2:
        out.append(out[0])  # a duplicate price
    return [list(x) if rng.random() < 0.2 else x for x in out]


def _bad_level(rng):
    return rng.choice([(math.nan, 1.0), (0.5, math.inf), (0.5, -1.0), ("abc", 1.0), (0.4, "x"), (math.inf, 1)])


def _store_step(p: Pair, rng: random.Random) -> None:
    t = rng.choice(POOL)
    op = rng.random()
    if op < 0.12:
        p.both("apply_snapshot", t, _levels(rng), _levels(rng), rng.choice([None, 5, 10, 20, 3]),
               rng.choice([None, 0.01, 0.001, "0.01"]), rng.choice([None, 5, 1.5]), rng.choice([None, "h1", "h2"]),
               mark_alive=rng.random() < 0.7)
    elif op < 0.42:
        side = rng.choice([Side.BUY, Side.SELL, Side.BUY, Side.SELL, "BUY", "SELL", "buy"])
        price, size = (_price(rng), _size(rng)) if rng.random() < 0.92 else _bad_level(rng)
        p.both("apply_level", t, side, price, size, rng.choice([None, 4, 11, 21, 30]))
    elif op < 0.46:
        p.both("set_tick_size", t, rng.choice([0.01, 0.001, "0.1"]))
    elif op < 0.50:
        p.both("mark_dirty", t, rng.choice(["gap", "audit failed"]))
    elif op < 0.55:
        p.both("mark_pending", t, rng.choice(["best_bid 0.5 != local 0.4", "x"]))
    elif op < 0.58:
        p.both("clear_pending", t)
    elif op < 0.61:
        p.both("mark_feed_alive", rng.sample(POOL, rng.randint(0, 3)))
    elif op < 0.65:
        p.both("join_feed_group", rng.sample(POOL, rng.randint(1, 4)), rng.choice(GROUPS))
    elif op < 0.71:
        p.both("mark_group_alive", rng.choice(GROUPS))
    elif op < 0.72:
        p.both("forget_feed_group", rng.choice(GROUPS))
    elif op < 0.74:
        p.both("mark_validated", rng.sample(POOL, rng.randint(1, 3)))
    elif op < 0.76:
        p.both("mark_feed_down", rng.sample(POOL, rng.randint(1, 3)))
    elif op < 0.77:
        p.both("forget", rng.sample(POOL, rng.randint(1, 2)))
    elif op < 0.80:
        p.both("set_group_lag", rng.choice(GROUPS), rng.choice([None, 120.0, 2500]), rng.choice([None, True, False]))
    elif op < 0.83:
        p.both("set_group_up", rng.choice(GROUPS), rng.random() < 0.7)
    elif op < 0.86:
        for s in (p.py, p.rs):  # the feed's load counting (Python path: plain list increments)
            acc = s.load_acc
            rec = acc.get(t)
            if rec is None:
                acc[t] = [0, 1, 37.5]
            else:
                rec[1] += 1
                rec[2] += 12.25
                rec[0] += 1
        p.both("roll_load")
    elif op < 0.88:
        p.both("set_last_trade", t, rng.choice([0.4, 0.55]), rng.choice([None, 10.0]), rng.choice([None, "BUY", "sell"]),
               rng.choice([None, 5, 9]), rng.choice([None, 1234]))
    elif op < 0.90:
        choice = rng.random()
        m = ({} if choice < 0.3 else {"102": "101", "104": "103"} if choice < 0.7 else
             {"102": "101", "103": "102", "105": "105"} if choice < 0.85 else {"104": "103", "106": "101"})
        p.both("set_mirrors", m)
    elif op < 0.93:  # the drained set, in its iteration order (the coverage tracker writes rows in it)
        a, b = list(p.py.drain_usability_changes()), list(p.rs.drain_usability_changes())
        assert a == b, (a, b)
    elif op < 0.96:
        p.both("is_group_lagging", rng.choice(GROUPS))
    else:
        p.t[0] += rng.choice([0.0, 0.001, 0.4, 1.0, 2.5, 5.0])


@pytest.mark.parametrize("chunk", range(4))
def test_store_calls_match_the_python_store(chunk, logs):
    for seq in range(chunk, N, 4):
        rng = random.Random(1000 + seq + SEED)
        p = Pair(logs)
        for _ in range(rng.randint(10, 60)):
            _store_step(p, rng)
            if rng.random() < 0.7:
                p.compare(rng)
        p.compare(rng, POOL)


# --------------------------------------------------------------------------------------- frames
def _feeds(logs):
    from apab.polymarket.ws import AssetSet, MarketFeed, _Shard

    p = Pair(logs)
    events: dict[int, list] = {id(p.py): [], id(p.rs): []}
    feeds = []
    for s in (p.py, p.rs):
        f = MarketFeed("wss://parity", s, clock=lambda: p.t[0], wall_ms=lambda: 1_800_000_000_000.0 + p.t[0] * 1000.0,
                       on_event=events[id(s)].append, monitor_loop=False, max_feed_lag_ms=5000.0)
        f.shard_list = []
        for i, toks in enumerate((["101", "102", "103"], ["104", "105"], ["106"])):
            sh = _Shard(index=i)
            sh.assets = AssetSet(dict.fromkeys(toks))
            f._shards.append(sh)
            f.shard_list.append(sh)
            for tok in toks:
                f._shard_of[tok] = sh
            s.join_feed_group(toks, sh)
            sh.connected = True
            sh.last_frame_mono = p.t[0]
            f._reset_lag(sh)
            s.set_group_up(sh, True)
        feeds.append(f)
    return p, feeds, events


class _Model:
    """The generator's own idea of each token's book (to write consistent best_bid / best_ask)."""

    def __init__(self):
        self.books: dict[str, tuple[dict, dict]] = {}

    def top(self, tok):
        b = self.books.get(tok)
        if b is None:
            return None, None
        bids = [p for p in b[0] if 0 < p < 1]
        asks = [p for p in b[1] if 0 < p < 1]
        return (max(bids) if bids else None), (min(asks) if asks else None)


def _num_text(rng, x):
    """A number as the feed may send it: a string, or sometimes a JSON number / exponent."""
    r = rng.random()
    if r < 0.8:
        return f"{x:g}" if isinstance(x, float) and rng.random() < 0.5 else str(x)
    if r < 0.9:
        return x
    return f"{x:e}"


def _book_event(rng, tok, model, ts):
    n = rng.choice([0, 1, 3, 6, 12]) if rng.random() < 0.95 else 200
    bids = {round(rng.randint(1, 49) / 100, 2): float(rng.randint(1, 900)) for _ in range(n)}
    asks = {round(rng.randint(51, 99) / 100, 2): float(rng.randint(1, 900)) for _ in range(n)}
    if rng.random() < 0.1:
        bids[0.5] = 0.0  # a zero level (dropped by the store)
    model.books[tok] = (dict(bids), dict(asks))
    as_list = rng.random() < 0.2

    def lv(p, s):
        if as_list:
            return [_num_text(rng, p), _num_text(rng, s)]
        return {"price": _num_text(rng, p), "size": _num_text(rng, s)}

    ev = {"event_type": "book", "asset_id": tok, "market": "0xm", "timestamp": str(ts),
          "hash": rng.choice(["h", "", None, "abc"]), "bids": [lv(p, s) for p, s in bids.items()],
          "asks": [lv(p, s) for p, s in asks.items()]}
    if rng.random() < 0.3:
        ev["tick_size"] = rng.choice(["0.01", "0.001", 0.01, "0", None])
        ev["min_order_size"] = rng.choice(["5", 5, "-1"])
    r = rng.random()
    if r < 0.04:
        ev["bids"] = [{"price": "0.4"}]  # malformed: no size
    elif r < 0.06:
        ev["asks"] = "nope"
    elif r < 0.07:
        ev["bids"] = [{"price": " 0.4", "size": "1"}]  # Python parses it: the core leaves it to Python
    elif r < 0.08:
        ev["bids"] = [[0.4, True]]
    if rng.random() < 0.1:
        ev["timestamp"] = rng.choice([ts, str(ts - 5000), "", "-1", "1e3"])
    return ev


def _pc_event(rng, toks, model, ts):
    changes = []
    touched = []
    for _ in range(rng.randint(1, 4)):
        tok = rng.choice(toks)
        b = model.books.setdefault(tok, ({}, {}))
        buy = rng.random() < 0.5
        side = b[0] if buy else b[1]
        p = round(rng.randint(1, 99) / 100, 2)
        q = 0.0 if rng.random() < 0.2 else float(rng.randint(1, 500))
        if q == 0:
            side.pop(p, None)
        else:
            side[p] = q
        changes.append({"asset_id": tok, "price": _num_text(rng, p), "size": _num_text(rng, q),
                        "side": "BUY" if buy else "SELL", "hash": "x"})
        touched.append(tok)
    for c in changes:
        bid, ask = model.top(c["asset_id"])
        r = rng.random()
        if r < 0.75:
            c["best_bid"] = "0" if bid is None else str(bid)
            c["best_ask"] = "1" if ask is None else str(ask)
        elif r < 0.85:
            c["best_bid"] = str(round((bid or 0.5) + 0.01, 2))  # wrong: pending, then dirty
            c["best_ask"] = "" if rng.random() < 0.5 else "1"
        elif r < 0.9:
            c["best_bid"], c["best_ask"] = "", ""
        elif r < 0.93:
            pass  # absent
        elif r < 0.95:
            c["best_bid"] = rng.choice(["abc", "nan", True, "1e999"])  # unparseable: dirty at once
        else:
            c["best_bid"] = 0.0 if bid is None else bid  # a JSON number
            c["best_ask"] = 1 if ask is None else ask
    r = rng.random()
    if r < 0.03:
        changes.append({"asset_id": rng.choice(toks), "price": "1.5", "size": "1", "side": "BUY"})  # bad price
    elif r < 0.05:
        changes.append({"asset_id": rng.choice(toks), "price": "0.5", "size": "1", "side": "buy"})  # lower case side
    elif r < 0.06:
        changes.append({"asset_id": rng.choice(toks), "price": "0.5", "side": "SELL"})  # no size
    elif r < 0.08:
        changes.append(rng.choice([1, None, "x"]))  # not a dict
    elif r < 0.10:
        changes.append({"asset_id": "999", "price": "0.5", "size": "1", "side": "BUY"})  # unsubscribed
    ev = {"event_type": "price_change", "market": "0xm", "timestamp": str(ts), "price_changes": changes}
    if rng.random() < 0.02:
        ev = {"event_type": "price_change", "asset_id": rng.choice(toks), "changes": []}  # the old schema
    return ev


def _other_event(rng, toks, ts):
    r = rng.random()
    tok = rng.choice(toks + ["999"])
    if r < 0.2:
        return {"event_type": "tick_size_change", "asset_id": tok, "old_tick_size": "0.01",
                "new_tick_size": rng.choice(["0.001", "0.01", "2", "abc"]), "timestamp": str(ts)}
    if r < 0.35:
        return {"event_type": "last_trade_price", "asset_id": tok, "price": rng.choice(["0.5", "x"]), "size": "3",
                "side": rng.choice(["BUY", "SELL", None]), "timestamp": str(ts)}
    if r < 0.6:
        return {"event_type": "best_bid_ask", "asset_id": tok, "best_bid": "0.4", "best_ask": "0.6", "spread": "0.2",
                "timestamp": str(ts)}
    if r < 0.75:
        return {"event_type": rng.choice(["new_market", "market_resolved"]), "market": rng.choice(["0xa", "0xb"]),
                "id": rng.choice(["1", "2", None]), "timestamp": rng.choice(["5", "6"]), "assets_ids": toks[:2]}
    if r < 0.85:
        return {"event_type": rng.choice(["foo", None])}
    return {"market": "0xm"}  # no event_type


def _frame(rng, toks, model, ts, last):
    r = rng.random()
    if r < 0.03:
        return rng.choice(["PONG", "NO NEW ASSETS", "garbage", "[]", "{bad json", "[1, 2]", '{"event_type": NaN}'])
    if r < 0.06 and last is not None:
        return last  # a duplicate
    n = 1 if rng.random() < 0.8 else rng.randint(2, 4)
    evs = []
    for _ in range(n):
        k = rng.random()
        if k < 0.25:
            evs.append(_book_event(rng, rng.choice(toks + ["999"]), model, ts))
        elif k < 0.8:
            evs.append(_pc_event(rng, toks, model, ts))
        else:
            evs.append(_other_event(rng, toks, ts))
    if n > 1 and rng.random() < 0.2:
        evs.insert(1, rng.choice([1, "x", None]))
    text = json.dumps(evs if n > 1 or rng.random() < 0.1 else evs[0])
    r = rng.random()
    if r < 0.03:
        text = text.replace('"101"', '"\\u0031\\u00301"')  # an escaped asset id
    elif r < 0.05:
        text = " " + text  # a leading blank: the Python path
    elif r < 0.06:
        text = text[:-1] + ', "asset_id": "101", "asset_id": "102"}' if text.endswith("}") else text  # duplicate keys
    return text


def _feed_state(f, events):
    return _f((f._dirty_marks, f._top_dirty, f._pending_set, f._pending_cleared, f._pending_snapshot,
               f._pending_expired, f._deltas_without_snapshot, f._handler_errors, f._other_bytes, f._event_bytes,
               f._lag_floor, f._offset_ms, f._lag_base, list(f._forwarded),
               [(sh.frames, sh.bytes, list(sh.lag_cur), dict(sh.pending), sh.lagging, sh.pong_rtt_ms)
                for sh in f.shard_list],
               [json.dumps(e, sort_keys=True) for e in events]))


@pytest.mark.parametrize("chunk", range(4))
def test_frames_match_the_python_feed(chunk, logs):
    used = refused = 0
    for seq in range(chunk, N, 4):
        rng = random.Random(5000 + seq + SEED)
        p, (fp, fr), events = _feeds(logs)
        if rng.random() < 0.3:
            m = {"102": "101"} if rng.random() < 0.7 else {"102": "101", "103": "102"}
            for s in (p.py, p.rs):
                s.set_mirrors(m)
        model = _Model()
        ts = 1_800_000_000_000
        last = None
        for _ in range(rng.randint(5, 40)):
            p.t[0] += rng.choice([0.0, 0.0, 0.01, 0.1, 0.3, 0.6, 1.0])
            ts += rng.choice([0, 1, 5, 50]) if rng.random() < 0.95 else -2000
            i = rng.randrange(3)
            toks = [list(f.shard_list[i].assets) for f in (fp, fr)][0] or ["101"]
            r = rng.random()
            if r < 0.03:  # the connection drops
                for f in (fp, fr):
                    f._on_disconnect(f.shard_list[i])
                p.compare(rng, POOL)
                continue
            if r < 0.05 and len(toks) > 1:  # a token leaves (unsubscribed)
                gone = toks[-1]
                for f, s in ((fp, p.py), (fr, p.rs)):
                    f.shard_list[i].assets.pop(gone, None)
                    f.shard_list[i].pending.pop(gone, None)
                    s.forget([gone])
                p.compare(rng, POOL)
                continue
            if r < 0.07:  # it comes back on its connection
                for f, s in ((fp, p.py), (fr, p.rs)):
                    sh = f.shard_list[i]
                    sh.connected = True
                    s.set_group_up(sh, True)
                    s.join_feed_group(list(sh.assets), sh)
            text = _frame(rng, toks, model, ts, last)
            last = text
            n0 = len(logs.lines)
            ra = fp._process_frame(fp.shard_list[i], text)
            la = sorted(logs.lines[n0:])
            del logs.lines[n0:]
            core0 = p.rs.frames_core
            rb = fr._process_frame(fr.shard_list[i], text)
            lb = sorted(logs.lines[n0:])
            del logs.lines[n0:]
            if p.rs.frames_core > core0:
                used += 1
            elif text[:1] in "[{":
                refused += 1
            assert ra == rb, (text, ra, rb)
            assert la == lb, (text, la, lb)
            ca, cb = p.calls[id(p.py)], p.calls[id(p.rs)]
            assert sorted(ca) == sorted(cb), (text, ca, cb)  # every call, as many per token
            assert list(dict.fromkeys(ca)) == list(dict.fromkeys(cb)), (text, ca, cb)  # first calls in order
            ca.clear()
            cb.clear()
            assert _feed_state(fp, events[id(p.py)]) == _feed_state(fr, events[id(p.rs)]), text
            if rng.random() < 0.2:
                a, b = list(p.py.drain_usability_changes()), list(p.rs.drain_usability_changes())
                assert a == b, (text, a, b)
            p.compare(rng)
        p.compare(rng, POOL)
    assert used > refused  # the core does the work (refusals are the odd frames)


# --------------------------------------------------------------------------------------- numbers
def test_number_parsing_is_pythons():
    import apab_core

    rng = random.Random(7)
    cases = ["0.48", ".48", "48.", "1e-3", "1E+3", "-0", "-0.0", "0.1", "0.30000000000000004", "1e308", "1e309",
             "4.9e-324", "2.4703282292062327e-324", "9007199254740993", "0.000001", "123456789012345678901234567890",
             "1.7976931348623157e308", "1.7976931348623159e308", "0.4999999999999999999999999999"]
    for _ in range(20000):
        k = rng.random()
        if k < 0.4:
            s = f"{rng.random():.{rng.randint(1, 20)}f}"
        elif k < 0.7:
            s = repr(struct.unpack("<d", struct.pack("<Q", rng.getrandbits(64)))[0])
        elif k < 0.9:
            s = f"{rng.randint(0, 10**rng.randint(1, 25))}e{rng.randint(-330, 310)}"
        else:
            s = "0." + "".join(rng.choice("0123456789") for _ in range(rng.randint(1, 40)))
        cases.append(s)
    for s in cases:
        got = apab_core.parse_float(s)
        if s in ("nan", "inf", "-inf") or "n" in s:
            assert got is None or not math.isfinite(float(s))
            continue
        assert got is not None and repr(got) == repr(float(s)), s
    for bad in ["", " 1", "1 ", "1_0", "inf", "nan", "0x1", "١", "+", "e1", "1e", "--1"]:
        assert apab_core.parse_float(bad) is None, bad


def test_rounding_and_repr_are_pythons():
    import apab_core

    rng = random.Random(8)
    xs = [0.0078125, 0.53000000000000003, 1 - 0.47, -1e-9, 0.4999995, 0.0000005, 0.0000015, 2.5e-7, 1e-7, 0.123456789,
          1e16, 1e-5, 0.0001, 123.0, 1234567890123456.0, 5e-324, 1.7976931348623157e308, -0.0, 0.0]
    for _ in range(30000):
        k = rng.random()
        if k < 0.4:
            xs.append(rng.randint(0, 2**20) / 2**rng.randint(0, 27))  # dyadic: exact ties at the 7th decimal
        elif k < 0.7:
            xs.append(1.0 - rng.randint(1, 999) / 1000)
        else:
            x = struct.unpack("<d", struct.pack("<Q", rng.getrandbits(64)))[0]
            if math.isfinite(x):
                xs.append(x)
    for x in xs:
        assert repr(apab_core.round6(x)) == repr(round(x, 6)), x
        assert apab_core.py_repr(x) == repr(x), x
