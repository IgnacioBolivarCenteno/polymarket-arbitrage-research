"""Observer (apab.observe.recorder): window lifecycle, samples, ladders, gate flags, verdict, traits,
fee checks, hooks, robustness - offline, with a fake clock and in-memory books."""

import json
import subprocess
import sys
from types import SimpleNamespace

import pytest

from apab.arb.detector import RelationshipEvaluator, parse_end_ms
from apab.config import ObserveSettings, RiskSettings, Settings, StrategySettings
from apab.models import Event, Market, Relationship, RelationshipKind, RelationshipMarket, Settlement
from apab.observe.recorder import MAX_PERIODIC_LADDERS_PER_TICK, Observer
from apab.observe.store import ObservationStore
from apab.polymarket.books import OrderBookStore
from apab.storage.db import Database

NOW_MS = parse_end_ms("2026-11-03T00:00:00Z")
FAR = "2026-11-20T00:00:00Z"  # 17 days out
DAY_MS = 86_400_000


class Clock:
    def __init__(self, t: float = 1000.0):
        self.t = t

    def __call__(self) -> float:
        return self.t


class Recorder:
    """A hook that records every call; ``returns`` maps method names to return values."""

    def __init__(self, **returns):
        self.calls = []
        self.returns = returns

    def __getattr__(self, name):
        def method(*args):
            self.calls.append((name, *args))
            value = self.returns.get(name)
            if isinstance(value, Exception):
                raise value
            return value

        return method

    def named(self, name):
        return [c[1:] for c in self.calls if c[0] == name]


def market(cid, **kw):
    return Market(condition_id=cid, question=f"Will {cid}?", yes_token_id=f"{cid}-Y", no_token_id=f"{cid}-N",
                  neg_risk=True, end_date=FAR, min_order_size=5.0, event_id="E1", **kw)


def put_market(books, m, yes_bids=(), yes_asks=()):
    books.apply_snapshot(m.yes_token_id, list(yes_bids), list(yes_asks), min_order_size=5)
    books.apply_snapshot(m.no_token_id, [(round(1 - p, 6), s) for p, s in yes_asks],
                         [(round(1 - p, 6), s) for p, s in yes_bids], min_order_size=5)


def set_c(env, bid, prefix=""):
    """YES bid of C (its NO ask is 1 - bid): the NO basket A+B+C earns bid - 0.20 per set."""
    put_market(env.books, env.mk[f"{prefix}C"], yes_bids=[(bid, 50), (round(bid / 2, 3), 100)],
               yes_asks=[(bid + 0.03, 100)])


def build_rel(books, mk, prefix="", rid="rel"):
    """A 4-question negRisk event (at_most_one): NO asks 0.60/0.60/0.70 for 50 shares (1.90 a set
    paying >= 2); D's NO ask 0.996 is above max_price."""
    cids = [f"{prefix}{c}" for c in "ABCD"]
    for c in cids:
        mk[c] = market(c)
    put_market(books, mk[cids[0]], yes_bids=[(0.40, 50), (0.35, 100)], yes_asks=[(0.42, 100)])
    put_market(books, mk[cids[1]], yes_bids=[(0.40, 50), (0.35, 100)], yes_asks=[(0.42, 100)])
    put_market(books, mk[cids[2]], yes_bids=[(0.30, 50), (0.15, 100)], yes_asks=[(0.33, 100)])
    put_market(books, mk[cids[3]], yes_bids=[(0.004, 500)], yes_asks=[(0.01, 500)])
    return Relationship(id=rid, kind=RelationshipKind.NEGRISK_PARTITION, title="t",
                        markets=[RelationshipMarket(alias=c, condition_id=c) for c in cids],
                        constraints=[f"at_most_one({', '.join(cids)})"])


def make(tmp_path, *, n_rels=1, strategy=None, risk=None, vp=None, landscape=None, **observe):
    clock = Clock()
    books = OrderBookStore(clock=clock)
    mk = {}
    rels = {}
    for i in range(n_rels):
        prefix, rid = ("", "rel") if i == 0 else (f"R{i}", f"rel{i}")
        rels[rid] = build_rel(books, mk, prefix, rid)
    strat = {"min_annualized_return": 0.15, "max_days_to_resolution": 90.0, **(strategy or {})}
    settings = Settings(strategy=StrategySettings(**strat), risk=RiskSettings(**(risk or {})),
                        observe=ObserveSettings(**observe))
    db = Database(tmp_path / "apab.db")
    db.upsert_events([Event(event_id="E1", slug="e1", title="Event", liquidity=12345.0, volume=999.0,
                            tags=("Politics", "Elections"))])
    store = ObservationStore(tmp_path / "observe.db")
    sid = store.start_session(apab_version="test", settings={}, started_ms=NOW_MS)
    vp = vp if vp is not None else Recorder(on_window_open=77, resolution_candidates={"A"},
                                            counters={"vps_open": 1, "evals": -1})
    landscape = landscape if landscape is not None else Recorder()
    obs = Observer(settings, db, store, session_id=sid, vp_hook=vp, landscape_hook=landscape)
    evs = {rid: RelationshipEvaluator(rel, mk, settings) for rid, rel in rels.items()}
    obs.set_universe(evs, dict.fromkeys(evs, "top"), NOW_MS)
    return SimpleNamespace(clock=clock, books=books, mk=mk, settings=settings, db=db, store=store, sid=sid,
                           obs=obs, vp=vp, landscape=landscape, evs=evs, now=NOW_MS)


def step(env, seconds):
    """Advance both clocks; the feed stays alive (books fresh)."""
    env.clock.t += seconds
    env.now += int(round(seconds * 1000))
    env.books.mark_feed_alive(env.books.tokens())


def observe(env, rid="rel"):
    env.obs.observe(rid, env.books, now_mono=env.clock(), now_ms=env.now)


def tick(env):
    env.obs.tick(env.books, now_mono=env.clock(), now_ms=env.now)


def windows(env):
    env.store.flush()
    return [dict(r) for r in env.store.query("SELECT * FROM obs_windows ORDER BY id")]


def samples(env):
    env.store.flush()
    return [(r["ts_ms"] - NOW_MS, round(r["profit"], 6))
            for r in env.store.query("SELECT ts_ms, profit FROM obs_samples ORDER BY rowid")]


def rows_of(columns):
    """Columnar traits (dict of equal-length lists) -> list of row dicts."""
    return [dict(zip(columns, values, strict=True)) for values in zip(*columns.values(), strict=True)]


def ladders(env):
    env.store.flush()
    return [json.loads(r["ladder"]) for r in env.store.query("SELECT ladder FROM obs_ladders ORDER BY rowid")]


# ----------------------------------------------------------------------------- opening


def test_window_opens_with_metrics_flags_traits_ladder_and_vp(tmp_path):
    env = make(tmp_path)
    env.obs.set_market_checks({"A": NOW_MS - 60_000, "B": NOW_MS - 120_000})
    observe(env)
    (w,) = windows(env)
    assert (w["relationship_id"], w["kind"], w["stratum"], w["k"]) == ("rel", "negrisk_partition", "top", 4)
    assert (w["opened_ms"], w["last_seen_ms"], w["closed_ms"], w["observations"]) == (NOW_MS, NOW_MS, None, 1)
    assert w["basket_sig"] == "A-N,B-N,C-N" and w["basket_changes"] == 0
    assert w["settlement"] == str(Settlement.RESOLUTION)  # D is not bought: no convert
    assert w["deadline_ms"] == parse_end_ms(FAR)
    assert w["open_cost"] == pytest.approx(95.0) and w["open_payout"] == pytest.approx(100.0)
    assert w["open_profit"] == pytest.approx(5.0) and w["open_roi"] == pytest.approx(5 / 95)
    assert w["open_edge"] == pytest.approx(0.05) and w["open_profit_at_limits"] == pytest.approx(5.0)
    assert w["open_book_age_ms"] == 0.0
    assert (w["peak_profit"], w["peak_ms"]) == (pytest.approx(5.0), NOW_MS)
    assert json.loads(w["gate_failures"]) == []
    # today's bot at its $5 per trade cannot buy 5 shares of each leg
    assert (w["strategy_ok"], w["strategy_reason"]) == (0, "no arbitrage")
    assert w["fee_checked"] == 0 and w["fee_info_age_s"] == pytest.approx(120.0)  # C never checked
    assert w["vp_id"] == 77
    traits = json.loads(w["traits"])
    assert traits["event_ids"] == ["E1"] and traits["event_liquidity"] == 12345.0
    assert traits["event_volume"] == 999.0 and traits["tags"] == ["Elections", "Politics"]
    members = rows_of(traits["members"])
    assert [m["alias"] for m in members] == ["A", "B", "C", "D"]
    assert members[0]["fees_enabled"] is False and members[0]["min_order_size"] == 5.0
    assert members[3]["end_date"] == FAR and members[3]["tradeable"] is True
    legs = {(leg["alias"], leg["outcome"]): leg for leg in rows_of(traits["legs"])}
    assert set(legs) == {("A", "NO"), ("B", "NO"), ("C", "NO")}
    c_no = legs[("C", "NO")]
    assert c_no["best_ask"] == pytest.approx(0.70) and c_no["best_bid"] == pytest.approx(0.67)
    assert c_no["spread"] == pytest.approx(0.03) and c_no["top_ask_size"] == 50
    assert c_no["levels_used"] == 1 and c_no["shares"] == pytest.approx(50) and c_no["cost"] == pytest.approx(35)
    assert traits["days_to_resolution"] == pytest.approx(17.0)
    assert traits["annualized_return"] == pytest.approx(5 / 95 * 365 / 17)
    assert samples(env) == [(0, 5.0)]
    (ladder,) = ladders(env)
    by_budget = {e["budget"]: e for e in ladder}
    assert sorted(by_budget) == [10.0, 25.0, 50.0, 100.0, 250.0, 1000.0, 5000.0]
    for b in (100.0, 250.0, 1000.0, 5000.0):
        assert by_budget[b]["cost"] == pytest.approx(95.0) and by_budget[b]["legs"] == 3
    assert by_budget[50.0]["cost"] <= 50.0 and by_budget[50.0]["profit"] > 0
    assert by_budget[10.0]["cost"] is None or by_budget[10.0]["cost"] <= 10.0
    (vp_call,) = env.vp.named("on_window_open")
    window_id, rid, relaxed, plan, settlement, books, now_ms = vp_call
    assert (window_id, rid, books, now_ms) == (w["id"], "rel", env.books, NOW_MS)
    assert relaxed.settings.strategy.min_profit_usd == 0.001 and plan.cost == pytest.approx(95.0)
    assert settlement is Settlement.RESOLUTION
    (ev_call,) = env.landscape.named("on_evaluation")
    assert ev_call[:3] == ("rel", NOW_MS, None) and ev_call[3] == pytest.approx(-0.1)
    assert ev_call[4:] == (True, pytest.approx(5.0))
    c = env.obs.counters()
    assert (c["windows_open"], c["windows_today"], c["windows_opened"], c["evals"], c["solves"]) == (1, 1, 1, 1, 1)
    assert c["vps_open"] == 1 and c["vp_evals"] == -1 and "dropped_samples" in c


def test_gate_flags_and_verdict_use_the_real_strategy(tmp_path):
    env = make(tmp_path, strategy={"min_roi": 0.1}, risk={"max_cost_per_trade_usd": 100.0})
    env.obs.set_market_checks({"A": NOW_MS - 1000, "B": NOW_MS - 2000, "C": NOW_MS - 3000, "D": None})
    observe(env)
    (w,) = windows(env)
    assert json.loads(w["gate_failures"]) == ["min_roi"]
    assert w["strategy_ok"] == 0 and w["strategy_reason"].startswith("roi ")
    assert (w["fee_checked"], w["fee_info_age_s"]) == (1, pytest.approx(3.0))  # D is not in the basket
    env2 = make(tmp_path / "ok", risk={"max_cost_per_trade_usd": 100.0})
    observe(env2)
    (w2,) = windows(env2)
    assert (w2["strategy_ok"], w2["strategy_reason"], json.loads(w2["gate_failures"])) == (1, "ok", [])


# ----------------------------------------------------------------------------- updates and samples


def test_updates_peak_basket_changes_and_sample_cadence(tmp_path):
    env = make(tmp_path)
    observe(env)  # t=0: profit 5
    step(env, 0.3)
    set_c(env, 0.32)  # profit 6
    observe(env)
    step(env, 0.2)
    observe(env)  # same values: nothing new
    assert samples(env) == [(0, 5.0)]  # 0.3 s < sample_interval_s
    step(env, 0.5)
    tick(env)  # t=1.0: the change seen at 0.3 s is written now, with its time
    assert samples(env) == [(0, 5.0), (300, 6.0)]
    step(env, 0.1)
    set_c(env, 0.31)
    observe(env)  # t=1.1: 5.5, pending
    step(env, 0.4)
    put_market(env.books, env.mk["D"], yes_bids=[(0.05, 500)], yes_asks=[(0.08, 500)])  # NO_D at 0.95 joins
    observe(env)  # t=1.5: (0.11 + 0.05) * 50 = 8.0 and a new basket
    step(env, 0.5)
    tick(env)  # t=2.0
    step(env, 0.2)
    observe(env)  # t=2.2: same values
    step(env, 0.3)
    set_c(env, 0.10)  # no basket any more
    observe(env)  # t=2.5: closes "gone"
    assert samples(env) == [(0, 5.0), (300, 6.0), (1500, 8.0), (2200, 8.0)]  # + the last sighting at close
    (w,) = windows(env)
    assert (w["observations"], w["basket_changes"], w["basket_sig"]) == (6, 1, "A-N,B-N,C-N")
    assert (w["peak_profit"], w["peak_ms"]) == (pytest.approx(8.0), NOW_MS + 1500)
    assert w["peak_roi"] == pytest.approx(8.0 / (0.6 + 0.6 + 0.69 + 0.95) / 50)
    assert (w["last_seen_ms"], w["closed_ms"], w["close_reason"]) == (NOW_MS + 2200, NOW_MS + 2500, "gone")
    assert env.obs.counters()["quick_skips"] == 1  # the closing evaluation never ran the solver
    # open time goes to the landscape from one sighting to the next, up to the last one (not to the close)
    slices = env.landscape.named("on_window_time")
    assert slices == [("rel", NOW_MS + a, NOW_MS + b) for a, b in [(0, 300), (300, 500), (500, 1100), (1100, 1500),
                                                                    (1500, 2200)]]


# ----------------------------------------------------------------------------- closing


def test_close_gone_then_reopen_as_a_new_window(tmp_path):
    env = make(tmp_path)
    observe(env)
    step(env, 1)
    set_c(env, 0.15)
    observe(env)
    step(env, 1)
    set_c(env, 0.30)
    observe(env)
    w1, w2 = windows(env)
    assert (w1["close_reason"], w1["closed_ms"]) == ("gone", NOW_MS + 1000)
    assert (w2["opened_ms"], w2["closed_ms"]) == (NOW_MS + 2000, None)
    assert env.obs.recheck_ids() == {"rel"}
    c = env.obs.counters()
    assert (c["windows_opened"], c["windows_closed"], c["closed_gone"], c["windows_today"]) == (2, 1, 1, 2)


def test_close_stale_when_books_go_quiet_or_a_basket_book_is_unusable(tmp_path):
    """Without suspension (window_resume_s = 0) an unusable basket book closes the window at once,
    at its last sighting (suspension and resumption: test_observe_windows.py)."""
    env = make(tmp_path, window_resume_s=0.0)
    observe(env)
    env.clock.t += 5.0  # no feed sign of life for 5 s > max_book_age_ms
    env.now += 5000
    observe(env)
    step(env, 1)
    observe(env)  # fresh again: a new window
    step(env, 1)
    env.books.mark_dirty("C-N", "inconsistent")
    observe(env)
    assert [(w["close_reason"], w["closed_ms"] - NOW_MS) for w in windows(env)] == [("stale", 0), ("stale", 6000)]


def test_close_excluded_when_a_basket_market_closes(tmp_path):
    env = make(tmp_path)
    observe(env)
    step(env, 1)
    env.mk["D"].closed = True  # not in the basket: the opportunity goes on
    observe(env)
    assert windows(env)[0]["close_reason"] is None
    step(env, 1)
    env.mk["C"].closed = True  # in the basket (the runtime closes a market the feed reports resolved)
    observe(env)
    assert (windows(env)[0]["close_reason"], windows(env)[0]["closed_ms"]) == ("excluded", NOW_MS + 2000)
    env.mk["C"].closed = env.mk["D"].closed = False
    step(env, 1)
    observe(env)
    env.obs.on_market_resolved("D", None, env.now + 1)  # not in the basket
    env.obs.on_market_resolved("C", (0.0, 1.0), env.now + 5)
    w = windows(env)[1]
    assert (w["close_reason"], w["closed_ms"]) == ("excluded", env.now + 5)
    assert env.vp.named("on_market_resolved") == [("D", None, env.now + 1), ("C", (0.0, 1.0), env.now + 5)]


def test_close_unloaded_stopped_and_restart(tmp_path):
    env = make(tmp_path, n_rels=2)
    observe(env, "rel")
    observe(env, "rel1")
    step(env, 1)
    env.obs.set_universe({"rel1": env.evs["rel1"]}, {"rel1": "sample"}, env.now)
    assert [w["close_reason"] for w in windows(env)] == ["unloaded", None]
    assert env.vp.named("on_universe")[-1] == (frozenset({"rel1"}), env.now)
    observe(env, "rel")  # no longer observed: ignored and counted
    assert env.obs.counters()["unknown_relationships"] == 1
    step(env, 1)
    observe(env, "rel1")  # last sighting at +2 s
    env.store.flush()
    # a new run on the same file: the window left open closes "restart" at its last sighting
    again = Observer(env.settings, env.db, env.store, session_id=env.sid + 1)
    assert again.counters()["windows_restart_closed"] == 1
    w = windows(env)[1]
    assert (w["close_reason"], w["closed_ms"]) == ("restart", NOW_MS + 2000)
    # and an orderly stop closes with the given reason and closes the hooks
    env2 = make(tmp_path / "stop")
    observe(env2)
    step(env2, 2)
    env2.obs.close("stopped", env2.now)
    w = windows(env2)[0]
    assert (w["close_reason"], w["closed_ms"]) == ("stopped", NOW_MS + 2000)
    assert env2.vp.named("close") == [(env2.now,)] and env2.landscape.named("close") == [(env2.now,)]
    observe(env2)  # after close: nothing
    assert len(windows(env2)) == 1


# ----------------------------------------------------------------------------- ladders


def ladder_runs(env):
    c = env.obs.counters()
    return c["ladders"] + c["ladders_unchanged"]


def test_ladder_cadence_and_unchanged_ladders(tmp_path):
    env = make(tmp_path, ladder_interval_s=30.0)
    observe(env)
    step(env, 10)
    observe(env)
    tick(env)
    assert ladder_runs(env) == 1 and len(ladders(env)) == 1
    step(env, 21)
    tick(env)  # quiet books: the tick re-evaluates the window to refresh its ladder...
    assert ladder_runs(env) == 2
    assert len(ladders(env)) == 1  # ...identical to the last one: not written again
    step(env, 30)
    set_c(env, 0.32)
    observe(env)  # a busy relationship gets it at its next evaluation
    assert ladder_runs(env) == 3 and len(ladders(env)) == 2
    assert {e["budget"]: e["profit"] for e in ladders(env)[1]}[1000.0] == pytest.approx(6.0)


def test_periodic_ladders_are_capped_per_tick_and_deferred(tmp_path):
    n = MAX_PERIODIC_LADDERS_PER_TICK + 2
    env = make(tmp_path, n_rels=n, ladder_usd=[50.0, 100.0], ladder_interval_s=30.0)
    for rid in env.evs:
        observe(env, rid)
    assert ladder_runs(env) == n == len(ladders(env))  # always at the opening
    step(env, 31)
    tick(env)
    assert ladder_runs(env) == n + MAX_PERIODIC_LADDERS_PER_TICK
    assert env.obs.counters()["ladders_deferred"] == 2
    step(env, 1)
    tick(env)
    assert ladder_runs(env) == 2 * n


def test_vp_plan_falls_back_to_the_smallest_ladder_budget_with_a_plan(tmp_path):
    env = make(tmp_path, vp_budget_usd=3.0, ladder_usd=[2.0, 40.0, 100.0])
    observe(env)
    (call,) = env.vp.named("on_window_open")
    plan = call[3]
    assert plan.cost_at_limits <= 40.0 + 1e-9 and plan.cost > 3.0  # $3 buys no 5-share legs
    assert [e["cost"] is None for e in ladders(env)[0]] == [True, False, False]


# ----------------------------------------------------------------------------- hooks and robustness


def test_hooks_get_book_changes_ticks_and_resolution_questions(tmp_path):
    env = make(tmp_path)
    env.obs.on_book_change("C-N", env.now)
    env.obs.on_book_change("unknown-token", env.now)
    assert env.landscape.named("on_book_update") == [("rel",)]
    assert env.vp.named("on_book_change") == [("C-N",), ("unknown-token",)]
    tick(env)
    assert env.vp.named("tick") == [(env.books, env.now)] and env.landscape.named("tick") == [(env.now,)]
    assert env.obs.resolution_candidates(env.now) == {"A"}
    assert env.obs.counters()["book_updates"] == 2


def test_failing_hooks_are_counted_not_raised(tmp_path):
    boom = RuntimeError("hook bug")
    vp = Recorder(on_window_open=boom, on_book_change=boom, tick=boom, resolution_candidates=boom, counters=boom)
    env = make(tmp_path, vp=vp, landscape=Recorder(on_evaluation=boom))
    observe(env)
    env.obs.on_book_change("A-N", env.now)
    tick(env)
    assert env.obs.resolution_candidates(env.now) == set()
    (w,) = windows(env)
    assert w["vp_id"] is None and w["observations"] == 1
    c = env.obs.counters()
    assert c["hook_errors"] >= 5 and c["errors"] == 0


def test_observe_never_raises_on_a_bad_relationship(tmp_path, monkeypatch):
    env = make(tmp_path, n_rels=2)
    relaxed = env.obs._rels["rel"].relaxed

    def broken(*args, **kwargs):
        raise KeyError("market vanished")

    monkeypatch.setattr(relaxed, "token_inputs", broken)
    monkeypatch.setattr(env.obs._rels["rel"], "shape", None)  # straight to the solver path
    observe(env, "rel")
    observe(env, "rel1")  # the others are unaffected
    assert env.obs.counters()["errors"] == 1
    assert [w["relationship_id"] for w in windows(env)] == ["rel1"]
    env.obs.set_universe({"bad": object()}, {}, env.now)  # not an evaluator: logged, skipped
    assert env.obs.counters()["relationships"] == 0
    assert env.obs.counters()["errors"] == 2


def test_windows_today_rolls_over_at_utc_midnight(tmp_path):
    env = make(tmp_path)
    observe(env)
    assert env.obs.counters()["windows_today"] == 1
    env.clock.t += 0.0
    env.now += DAY_MS
    tick(env)
    assert env.obs.counters()["windows_today"] == 0


def test_observe_package_imports_nothing_that_trades():
    code = ("import sys, apab.observe; "
            "bad = [m for m in sys.modules if m.startswith('apab.execution') or 'gateway' in m or 'executor' in m]; "
            "print(bad)")
    out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True)
    assert out.stdout.strip() == "[]"
