"""The structure log (``observe.debug_memory_every_s``): sizes by structure, shared objects
counted once, the allocator numbers, off by default, never raising."""

from __future__ import annotations

import json
import logging
import sys

import numpy as np

from apab.observe import memlog


class _Store:  # an apab-like object: walked, never counted inside another structure
    __module__ = "apab.fake"

    def __init__(self):
        self.books = {str(i): [float(j) for j in range(50)] for i in range(300)}
        self.empty: dict[str, int] = {}


class _Group:
    __module__ = "apab.fake"

    def __init__(self):
        self.payload = [str(i) * 10 for i in range(2000)]  # big, shared by every token of the group


class _Root:
    __module__ = "apab.fake"

    def __init__(self):
        self.store = _Store()
        self.observer = _Obs(self.store)
        groups = [_Group() for _ in range(3)]
        self.group_of = {str(i): (groups[i % 3], i) for i in range(3000)}
        self.matrix = np.zeros((100, 100))


class _Obs:
    __module__ = "apab.fake"

    def __init__(self, store):
        self.store = store  # the same store: a node, not a structure of the observer
        self.rels = {f"r{i}": {"state": list(range(20))} for i in range(500)}


def _by_path(rows):
    return {r["path"]: r for r in rows}


def test_structures_are_found_through_attributes_with_their_sizes():
    root = _Root()
    rows = _by_path(memlog.structures({"rt": root}))
    assert rows["rt.store.books"]["n"] == 300
    assert rows["rt.observer.rels"]["n"] == 500
    assert rows["rt.matrix"]["mb"] == 0.08  # numpy: its bytes
    true_books = sum(sys.getsizeof(k) + sys.getsizeof(v) + sum(sys.getsizeof(x) for x in v)
                     for k, v in root.store.books.items()) + sys.getsizeof(root.store.books)
    assert abs(rows["rt.store.books"]["mb"] * 1e6 - true_books) / true_books < 0.1
    assert not any(p.startswith("rt.observer.store") for p in rows)  # the store once, at its first path


def test_an_object_shared_by_many_items_is_counted_once():
    root = _Root()
    rows = _by_path(memlog.structures({"rt": root}))
    group = memlog.deep_size(root.group_of["0"][0], set())
    est = rows["rt.group_of"]["mb"] * 1e6
    assert est < 3 * group + 3000 * 200  # not 3,000 times the group
    assert est >= 3 * group * 0.9


def test_module_globals_of_apab_are_listed():
    from apab.observe import gap  # noqa: F401 - its caches are module globals

    rows = _by_path(memlog.structures({}))
    assert "apab.observe.gap._FLOAT_CACHE" in rows


def test_the_log_is_off_by_default_and_logs_one_event_per_period(caplog):
    t = [0.0]
    ml = memlog.MemoryLog("worker 1", lambda: {"rt": _Root()}, 0, clock=lambda: t[0])
    assert ml.maybe() is None and ml.logged == 0
    ml = memlog.MemoryLog("worker 1", lambda: {"rt": _Root()}, 60, clock=lambda: t[0])
    with caplog.at_level(logging.INFO, logger="apab.observe.memlog"):
        assert ml.maybe() is None  # the first one after one period
        t[0] = 59.0
        assert ml.maybe() is None
        t[0] = 61.0
        doc = ml.maybe()
        t[0] = 62.0
        assert ml.maybe() is None
    assert doc is not None and ml.logged == 1
    json.dumps(doc)
    rec = [r for r in caplog.records if getattr(r, "event", None) == "memory_structures"]
    assert len(rec) == 1 and rec[0].proc == "worker 1"
    assert {"rss_mb", "alloc", "structures", "walk_ms"} <= set(doc)
    if sys.platform.startswith("linux"):
        assert doc["alloc"]["glibc"]["in_use_mb"] > 0
    if "pymalloc" in doc["alloc"]:
        assert doc["alloc"]["pymalloc"]["arenas"] >= 1 and doc["alloc"]["pymalloc"]["live_mb"] > 0


def test_a_failing_walk_never_raises(caplog):
    t = [0.0]

    def broken():
        raise RuntimeError("boom")

    ml = memlog.MemoryLog("observer", broken, 1, clock=lambda: t[0])
    ml.maybe()
    t[0] = 2.0
    with caplog.at_level(logging.ERROR, logger="apab.observe.memlog"):
        assert ml.maybe() is None
    assert "walk failed" in caplog.text


def test_the_setting_reaches_the_log():
    from apab.config import Settings

    s = Settings.model_validate({"observe": {"debug_memory_every_s": 300}})
    assert memlog.MemoryLog.for_settings(s, "x", dict).every_s == 300.0
    assert memlog.MemoryLog.for_settings(Settings(), "x", dict).every_s == 0.0


def test_the_exact_counts_of_lp_states_float_cache_and_book_levels():
    from types import SimpleNamespace

    from apab.observe import gap
    from apab.polymarket.books import OrderBookStore

    lp = gap.WarmLP(np.array([[1, 0], [0, 1], [1, 1]]))
    store = OrderBookStore()
    store.apply_snapshot("t1", [(0.4, 10.0), (0.3, 5.0)], [(0.6, 1.0)])
    rt = SimpleNamespace(observer=SimpleNamespace(_rels={"r": SimpleNamespace(gap=SimpleNamespace(
        _lp_states={(0, 1): lp}))}), store=store)
    out = memlog.exact({"rt": rt})
    assert out["rt.lp_states"] == {"relationships": 1, "states": 1,
                                   "mb": round((lp.a8.nbytes + lp.binv.nbytes + lp.fb.nbytes + lp.d_y.nbytes
                                                + lp.d_s.nbytes) / 1e6, 2)}
    assert out["rt.book_levels"] == {"books": 1, "levels": 3}
    assert out["lp_float_cache"]["cap_mb"] == round(gap._LP_FLOAT_BYTES / 1e6, 1)


def test_objects_the_items_of_a_container_share_are_counted_once():
    """The feed keeps a ``(connection, seq)`` per token; counted naively, each sampled token counts
    its whole connection as its own, times 15,000 tokens: 10.5-11.3 GB "structures" for a 0.7 GB
    worker."""
    from apab.observe.memlog import deep_size, estimate

    class Conn:
        def __init__(self) -> None:
            self.assets = {f"x{i}": None for i in range(200)}
            self.buf = [bytes(100) for _ in range(1000)]

    conns = [Conn() for _ in range(75)]
    group_of = {f"t{i}": (conns[i // 200], i) for i in range(15_000)}
    held = deep_size(group_of, {id(c) for c in conns}, limit=10**7) + sum(sys.getsizeof(c) for c in conns)
    est = estimate(group_of, set())
    assert 0.8 * held <= est <= 1.2 * held, (est, held)  # the connections' contents are the feed's, not this map's
    assert est < 0.2 * deep_size(group_of, set(), limit=10**7)


def test_the_snapshot_has_no_total_of_overlapping_structures():
    from apab.observe.memlog import snapshot

    doc = snapshot({})
    assert "structures_mb" not in doc and "rss_mb" in doc and "walk_ms" in doc
