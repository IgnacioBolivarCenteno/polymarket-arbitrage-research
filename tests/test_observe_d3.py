"""The status and the dashboard count each opportunity once (relationships whose open windows'
baskets share a token are one opportunity; docs/observe_estimators.md 6.3), next to the
per-relationship figures, which stay as they were."""

from __future__ import annotations

import dataclasses
import json
import time
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace

import pytest
from test_observe_core_recorder import NOW_MS, make, observe
from test_observe_dashboard import app_for, body, status_doc, write_status

from apab.arb.detector import RelationshipEvaluator
from apab.observe import dashboard as dash
from apab.observe import status as status_mod
from apab.observe.status import (
    StatusPublisher,
    aggregate_workers,
    assess,
    opportunity_groups,
    render,
    top_section,
    windows_line,
    windows_section,
)

# ----------------------------------------------------------------------------- the rule


def test_a_chain_of_shared_tokens_is_one_group():
    g = opportunity_groups({"a": (("t1", "t2"), 3.0), "b": (("t2", "t3"), 5.0), "c": (("t3", "t4"), 4.0)})
    assert len(g) == 1 and g[0].rep == "b" and g[0].members == ("a", "b", "c") and g[0].profit == 5.0


def test_disjoint_baskets_and_unknown_baskets_are_groups_of_their_own():
    g = opportunity_groups({"a": (("t1",), 1.0), "b": (("t2",), 2.0), "c": (None, 7.0), "d": ((), 0.5)})
    assert [(x.rep, x.members, x.profit) for x in g] == [
        ("c", ("c",), 7.0), ("b", ("b",), 2.0), ("a", ("a",), 1.0), ("d", ("d",), 0.5)]
    assert opportunity_groups({}) == []


def test_ties_go_to_the_smallest_relationship_id_and_unknown_profits_rank_last():
    g = opportunity_groups({"z": (("t",), 2.0), "m": (("t",), 2.0), "k": (("t", "u"), None)})
    assert len(g) == 1 and g[0].rep == "m" and g[0].profit == 2.0
    (only,) = opportunity_groups({"y": (("t",), None), "x": (("t",), None)})
    assert only.rep == "x" and only.profit is None


def test_a_few_hundred_windows_cost_nothing_measurable():
    ws = {f"r{i:04d}": ((f"t{i}", f"t{i + 1}"), float(i % 7)) for i in range(0, 600, 2)}
    t0 = time.perf_counter()
    for _ in range(10):
        groups = opportunity_groups(ws)
    assert len(groups) == 300 and (time.perf_counter() - t0) / 10 < 0.02


# ----------------------------------------------------------------------------- the status


@dataclass
class W:
    opened_ms: int
    last: tuple
    basket_tokens: tuple = ()


def pub() -> StatusPublisher:
    return StatusPublisher(SimpleNamespace(), Path("x"), every_s=5, wall_ms=lambda: 10_000)


def rt_of(windows: dict) -> SimpleNamespace:
    ev = lambda title: SimpleNamespace(rel=SimpleNamespace(kind="pair", title=title))  # noqa: E731
    obs = SimpleNamespace(_windows=windows, _latest={},
                          counters=lambda: {"windows_open": len(windows), "windows_today": 4, "windows_opened": 4})
    return SimpleNamespace(observer=obs, _wall_ms=lambda: 10_000, evaluators={r: ev(r.upper()) for r in windows})


def dup_windows() -> dict:
    return {"cap1": W(9_000, (60.0, 72.69, 12.69, 0.2, 1.0), ("x1", "x2")),
            "cap2": W(8_000, (60.0, 72.69, 12.69, 0.2, 1.0), ("x1", "x2")),
            "meet": W(7_000, (40.0, 50.88, 10.88, 0.2, 1.0), ("m1",)),
            "solo": W(6_000, (10.0, 11.0, 1.0, 0.1, 1.0), ("s1",))}


def test_two_identical_baskets_count_once_and_the_old_fields_stay_per_relationship():
    sec = windows_section(rt_of(dup_windows()), pub())
    assert sec["open_now"] == 4 and sec["profit_now_usd"] == pytest.approx(37.26)  # as before: per relationship
    assert sec["distinct_now"] == 3 and sec["profit_distinct_usd"] == pytest.approx(24.57)
    assert sec["opened_today_utc"] == 4


def test_no_window_open_gives_zeros_and_an_unknown_basket_gives_none():
    sec = windows_section(rt_of({}), pub())
    assert (sec["open_now"], sec["profit_now_usd"], sec["distinct_now"], sec["profit_distinct_usd"]) == (0, 0.0, 0, 0.0)

    @dataclass
    class Old:  # a window object without the basket (another recorder)
        opened_ms: int
        last: tuple

    sec = windows_section(rt_of({"a": Old(1, (1.0, 2.0, 1.0, 1.0, 1.0))}), pub())
    assert sec["open_now"] == 1 and sec["profit_now_usd"] == 1.0
    assert sec["distinct_now"] is None and sec["profit_distinct_usd"] is None


def test_the_fail_safe_never_raises_nor_changes_the_old_fields(monkeypatch, caplog):
    def boom(_ws):
        raise RuntimeError("bad")

    monkeypatch.setattr(status_mod, "opportunity_groups", boom)
    rt = rt_of(dup_windows())
    with caplog.at_level("DEBUG"):
        sec = windows_section(rt, pub())
        rows = top_section(rt)
    assert sec["open_now"] == 4 and sec["profit_now_usd"] == pytest.approx(37.26)
    assert sec["distinct_now"] is None and sec["profit_distinct_usd"] is None
    assert [r["id"] for r in rows] == ["cap1", "cap2", "meet", "solo"] and not any("group" in r for r in rows)
    assert not caplog.records  # no log line at every status write


def test_top_rows_carry_their_group_and_the_representative_lists_the_others():
    rows = top_section(rt_of(dup_windows()))
    assert [r["id"] for r in rows] == ["cap1", "cap2", "meet", "solo"]  # ties by id: the representative first
    assert [(r["group"], r["group_size"]) for r in rows] == [("cap1", 2), ("cap1", 2), ("meet", 1), ("solo", 1)]
    assert rows[0]["group_others"] == [{"id": "cap2", "label": "CAP2"}]
    assert "group_others" not in rows[1] and "group_others" not in rows[2]
    # the representative is in the list whenever a member is (the cut falls between tied rows)
    assert [r["id"] for r in top_section(rt_of(dup_windows()), n=1)] == ["cap1"]


def test_the_basket_is_read_where_the_recorder_keeps_it(tmp_path):
    """The real Observer: two relationships over the same markets open two windows with one basket."""
    env = make(tmp_path)
    dup = dataclasses.replace(env.evs["rel"].rel, id="dup")
    evs = {**env.evs, "dup": RelationshipEvaluator(dup, env.mk, env.settings)}
    env.obs.set_universe(evs, dict.fromkeys(evs, "top"), NOW_MS)
    observe(env, "rel")
    observe(env, "dup")
    ws = env.obs._windows
    assert set(ws) == {"rel", "dup"} and ws["rel"].basket_tokens == ("A-N", "B-N", "C-N") == ws["dup"].basket_tokens
    rt = SimpleNamespace(observer=env.obs, _wall_ms=lambda: env.now, evaluators=evs)
    sec = windows_section(rt, pub())
    assert sec["open_now"] == 2 and sec["distinct_now"] == 1
    assert sec["profit_distinct_usd"] == pytest.approx(sec["profit_now_usd"] / 2)
    rows = [r for r in top_section(rt) if r["window_open"]]
    assert [(r["id"], r["group"], r["group_size"]) for r in rows] == [("dup", "dup", 2), ("rel", "dup", 2)]


# ----------------------------------------------------------------------------- workers and the text


def wdoc(windows: dict) -> dict:
    return {"state": "running", "process": {"pid": 7, "heartbeat_ms": 1}, "windows": windows}


def test_the_coordinator_sums_the_distinct_figures_and_none_when_a_worker_lacks_them():
    meta = {0: {"pid": 1, "alive": True}, 1: {"pid": 2, "alive": True}}
    a = {"open_now": 4, "profit_now_usd": 37.26, "distinct_now": 3, "profit_distinct_usd": 24.57}
    b = {"open_now": 2, "profit_now_usd": 2.0, "distinct_now": 2, "profit_distinct_usd": 2.0}
    w = aggregate_workers({0: wdoc(a), 1: wdoc(b)}, meta, now_ms=10)["windows"]
    assert w["open_now"] == 6 and w["distinct_now"] == 5 and w["profit_distinct_usd"] == pytest.approx(26.57)
    old = {"open_now": 2, "profit_now_usd": 2.0}
    w = aggregate_workers({0: wdoc(a), 1: wdoc(old)}, meta, now_ms=10)["windows"]
    assert w["open_now"] == 6 and w["distinct_now"] is None and w["profit_distinct_usd"] is None
    # a dead worker (no document) is left out, as for the other figures
    w = aggregate_workers({0: wdoc(a), 1: None}, meta, now_ms=10)["windows"]
    assert w["distinct_now"] == 3


def test_the_windows_line_says_the_distinct_figures_first_and_is_unchanged_without_them():
    base = {"open_now": 50, "profit_now_usd": 965.24, "opened_last_hour": 7, "opened_last_day": 90}
    assert windows_line(base) == "windows: 50 open, $965.24 available now; opened 7 last hour, 90 last day"
    line = windows_line({**base, "distinct_now": 31, "profit_distinct_usd": 212.4})
    assert line == ("windows: 31 distinct opportunities open ($212.40 available now, each counted once); 50 "
                    "relationships with an open window ($965.24 summed over relationships, the same trade counted "
                    "more than once); opened 7 last hour, 90 last day")
    assert windows_line({**base, "distinct_now": None, "profit_distinct_usd": None}) == windows_line(base)
    now = 1_000_000
    doc = {"state": "running", "process": {"pid": 42, "heartbeat_ms": now, "status_every_s": 5},
           "windows": {**base, "distinct_now": 31, "profit_distinct_usd": 212.4}}
    lines = render(doc, assess(doc, now_ms=now, alive=lambda pid: True), None, Path("s.json"))
    assert line in lines


# ----------------------------------------------------------------------------- the dashboard


@pytest.fixture
def roomy(monkeypatch):
    monkeypatch.setattr(dash.shutil, "disk_usage", lambda path: type("Usage", (), {"free": 500 * 10**9})())


def test_the_summary_has_both_counts_and_keeps_the_old_names(tmp_path, roomy):
    win = {"open_now": 4, "profit_now_usd": 37.26, "distinct_now": 3, "profit_distinct_usd": 24.57,
           "opened_today_utc": 9, "opened_last_hour": 3}
    top = [{**r, "kind": "pair", "gap": None} for r in top_section(rt_of(dup_windows()))]
    write_status(tmp_path, status_doc(windows=win, top=top))
    d = body(app_for(tmp_path).get("/api/status", {}))
    s = d["summary"]
    assert (s["profitable_now"], s["profit_now_usd"]) == (4, 37.26)
    assert (s["distinct_now"], s["profit_distinct_usd"]) == (3, 24.57)
    rows = d["status"]["top"]
    shown = [r["id"] for r in rows if not (r["window_open"] and r.get("group") not in (None, r["id"]))]
    assert shown == ["cap1", "meet", "solo"]  # what the page folds to: one row per opportunity
    assert rows[0]["group_others"] == [{"id": "cap2", "label": "CAP2"}]


def test_an_older_status_gives_no_distinct_figures(tmp_path, roomy):
    write_status(tmp_path, status_doc())
    s = body(app_for(tmp_path).get("/api/status", {}))["summary"]
    assert s["profitable_now"] == 2 and s["distinct_now"] is None and s["profit_distinct_usd"] is None


def test_the_history_keeps_the_distinct_series_and_old_lines_still_load(tmp_path):
    h = dash.History(tmp_path / "h.jsonl")
    h.add({"t": NOW_MS, "state": "running", "dt": 10.0, "profitable_now": 4, "profit_now_usd": 37.26,
           "distinct_now": 3, "profit_distinct_usd": 24.57})
    line = (tmp_path / "h.jsonl").read_text()
    assert '"dn":3' in line and '"pd":24.57' in line
    r = dash.History(tmp_path / "h.jsonl")
    r.load(NOW_MS)
    (s,) = r.samples
    assert s["distinct_now"] == 3 and s["profit_distinct_usd"] == pytest.approx(24.57)
    (tmp_path / "old.jsonl").write_text(json.dumps({"t": NOW_MS, "state": "running", "dt": 10.0, "pn": 4, "pu": 1.5}) + "\n")
    o = dash.History(tmp_path / "old.jsonl")
    o.load(NOW_MS)
    (s,) = o.samples
    assert s["profitable_now"] == 4 and s["distinct_now"] is None


def test_the_page_folds_the_table_and_says_both_counts(tmp_path):
    page = dash.Dashboard(tmp_path).page().body.decode()
    for needle in ("s.distinct_now", "s.profit_distinct_usd", '"opportunities"', "the same trade can sit under several",
                   "each trade counted once, at probe size; summed over relationships: ", "same trade under ",
                   "t.group_others", "one row per relationship: the same trade can appear under several"):
        assert needle in page
