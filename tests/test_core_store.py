"""The choice of the book store (observe.core), its status and doctor lines, the feed's
asset sets, and the counted listener of the observe runtime. Most run without the compiled core;
those that need it are skipped with a message when it is not built."""

from __future__ import annotations

import logging

import pytest

import apab.polymarket.books_core as bc
from apab.config import Settings
from apab.models import Side
from apab.observe.doctor import FAIL, OK, check_core
from apab.observe.status import core_line
from apab.polymarket.books import OrderBookStore
from apab.polymarket.ws import AssetSet

needs_core = pytest.mark.skipif(not bc.core_available(), reason="the compiled core apab_core is not built")


def test_the_setting_defaults_to_auto_and_takes_only_the_three_values():
    assert Settings().observe.core == "auto"
    assert Settings(observe={"core": "python"}).observe.core == "python"
    with pytest.raises(ValueError):
        Settings(observe={"core": "fast"})
    with pytest.raises(ValueError):
        bc.make_store("fast")


def test_python_is_the_python_store_and_auto_falls_back_with_one_line(monkeypatch, caplog):
    assert type(bc.make_store("python")) is OrderBookStore
    monkeypatch.setattr(bc, "_core", None)
    monkeypatch.setattr(bc, "_IMPORT_ERROR", "ImportError: no apab_core")
    monkeypatch.setattr(bc, "FORCE_AUTO", None)
    with caplog.at_level(logging.INFO, logger="apab.polymarket.books"):
        store = bc.make_store("auto")
    assert type(store) is OrderBookStore
    assert sum("not installed" in r.getMessage() for r in caplog.records) == 1
    with pytest.raises(RuntimeError, match="does not import"):
        bc.make_store("rust")  # fails loudly at start
    assert bc.core_info(store)["kind"] == "python" and bc.core_info(store)["import_error"]


@needs_core
def test_rust_and_auto_give_the_core_store():
    for setting in ("rust", "auto"):
        if setting == "auto" and bc.FORCE_AUTO == "python":
            continue
        store = bc.make_store(setting)
        assert isinstance(store, bc.CoreBookStore) and bc.store_kind(store) == "rust"
        info = bc.core_info(store)
        assert info["version"] == bc.core_version() and info["frames_core"] == 0


def test_the_doctor_fails_only_on_rust_without_the_core():
    [c] = check_core("rust", False, None, "ImportError: x", None)
    assert c.level == FAIL and "docs/core_build.md" in c.remedy
    [c] = check_core("auto", False, None, "ImportError: x", None)
    assert c.level == OK and "python" in c.detail and "not installed" in c.detail
    [c] = check_core("auto", True, "0.1.0", None, {"feed": {"core": {"kind": "rust"}}})
    assert c.level == OK and "rust 0.1.0" in c.detail and "running now: rust" in c.detail
    [c] = check_core("python", True, "0.1.0", None, {"workers": [{"core": "python"}, {"core": "python"}]})
    assert c.level == OK and "will be python" in c.detail and c.data["running"] == "python"


def test_the_status_line_names_the_core_and_its_share():
    assert core_line({"kind": "python", "setting": "auto"}) == "core: python (observe.core = auto)"
    line = core_line({"kind": "rust", "version": "0.1.0", "setting": "rust", "frames_core": 999, "frames_refused": 1})
    assert line == "core: rust 0.1.0 (observe.core = rust, 99.9% of the frames in the core)"


def test_an_asset_set_gets_a_new_generation_at_every_change():
    a = AssetSet(dict.fromkeys(["1", "2"]))
    seen = {a.gen}
    for change in (lambda: a.__setitem__("3", None), lambda: a.pop("1"), lambda: a.pop("9", None),
                   lambda: a.update({"4": None}), lambda: a.setdefault("5"), lambda: a.__delitem__("2"),
                   lambda: a.popitem(), a.clear):
        change()
        assert a.gen not in seen
        seen.add(a.gen)
    assert AssetSet().gen not in seen and "1" not in a


@needs_core
def test_a_counted_listener_gets_the_changes_of_a_frame_at_once_and_others_get_every_call():
    from apab.polymarket.ws import MarketFeed, _Shard

    store = bc.CoreBookStore(clock=lambda: 10.0)
    plain: list[str] = []
    counted: list[tuple[str, int]] = []
    store.add_listener(plain.append)
    store.add_listener(lambda t: None, counted=lambda t, n: counted.append((t, n)))
    feed = MarketFeed("wss://x", store, clock=lambda: 10.0, wall_ms=lambda: 1_800_000_000_000.0, monitor_loop=False)
    sh = _Shard(index=0)
    sh.assets["A"] = None
    store.join_feed_group(["A"], sh)
    store.apply_snapshot("A", [(0.4, 1.0)], [(0.6, 1.0)])
    plain.clear()
    counted.clear()
    frame = ('{"event_type": "price_change", "timestamp": "1800000000000", "price_changes": ['
             '{"asset_id": "A", "price": "0.41", "size": "2", "side": "BUY", "best_bid": "0.42", "best_ask": "0.6"},'
             '{"asset_id": "A", "price": "0.42", "size": "3", "side": "BUY", "best_bid": "0.42", "best_ask": "0.6"}]}')
    assert feed._process_frame(sh, frame) == set()
    assert plain == ["A", "A"] and counted == [("A", 2)] and store.frames_core == 1
    assert store.top("A") == (0.42, 0.6) and not store.is_pending("A")


def test_the_runtime_counted_listener_does_what_n_calls_do(tmp_path):
    """``ObserveRuntime._on_book_changes(token, n)`` == n x ``_on_book_change(token)`` (counts,
    dirty marks, first-change times, the observer's hook)."""
    from apab.observe.runtime import ObserveRuntime

    class _Obs:
        def __init__(self):
            self.calls = []

        def on_book_change(self, token, now_ms):
            self.calls.append(token)

    def make():
        rt = ObserveRuntime.__new__(ObserveRuntime)  # (only the listener's state)
        rt.load = type("L", (), {"book_changes": 0})()
        rt._token_rels = {"A": {"r1", "r2"}, "B": {"r3"}}
        rt.dirty_marks = 0
        rt._clock = lambda: 5.0
        rt._wall_ms = lambda: 123
        rt._dirty_since, rt._marks, rt._dirty = {}, {}, set()
        rt.evaluators = {"r1": object(), "r3": object()}
        rt.observer = _Obs()

        class _Wake:
            n = 0

            def set(self):
                self.n += 1

        rt._wake = _Wake()
        return rt

    a, b = make(), make()
    for tok, n in (("A", 3), ("B", 1), ("C", 2), ("A", 1)):
        for _ in range(n):
            a._on_book_change(tok)
        b._on_book_changes(tok, n)
    for attr in ("dirty_marks", "_dirty_since", "_marks", "_dirty"):
        assert getattr(a, attr) == getattr(b, attr), attr
    assert a.load.book_changes == b.load.book_changes == 7
    assert a.observer.calls == b.observer.calls
    assert (a._wake.n > 0) == (b._wake.n > 0)


@needs_core
def test_the_core_store_refuses_what_it_does_not_reproduce_and_python_handles_it():
    from apab.polymarket.ws import MarketFeed, _Shard

    store = bc.CoreBookStore(clock=lambda: 10.0)
    feed = MarketFeed("wss://x", store, clock=lambda: 10.0, wall_ms=lambda: 1_800_000_000_000.0, monitor_loop=False)
    sh = _Shard(index=0)
    sh.assets["A"] = None
    store.join_feed_group(["A"], sh)
    store.apply_snapshot("A", [(0.4, 1.0)], [(0.6, 1.0)])
    # a blank inside a number: Python's float() reads it, the core leaves the frame to Python
    feed._process_frame(sh, '{"event_type": "price_change", "price_changes": [{"asset_id": "A", "price": " 0.45",'
                            ' "size": "1", "side": "BUY"}]}')
    assert store.frames_refused == 1 and store.top("A") == (0.45, 0.6)
    store.apply_level("A", Side.SELL, 0.6, 0.0)
    assert store.top("A") == (0.45, None)
