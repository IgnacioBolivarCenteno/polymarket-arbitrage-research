"""The estimators of ``apab study estimates`` against hand-computed examples
(docs/observe_estimators.md); the simulation is ``test_observe_estimate_sim.py``."""

from __future__ import annotations

import json
import math

import pytest
from typer.testing import CliRunner

import apab.cli as cli
from apab.observe import estimate as est
from apab.observe.estimate_report import Inputs, build_estimates, estimates, format_estimates
from apab.observe.store import ObservationStore

DAY = est.DAY_MS
H = 3_600_000


def _cell(cells: list[dict], *key: str) -> dict:
    for c in cells:
        if tuple(c["cell"]) == key:
            return c
    raise AssertionError(f"no cell {key} in {[c['cell'] for c in cells]}")


# ------------------------------------------------------------------------------- ratio and jackknife


def test_ratio_jackknife_by_hand() -> None:
    num, den = est.Contribs(), est.Contribs()
    dom = ("k",) * 6
    for c, y, x in (("a", 1, 2), ("b", 2, 2), ("c", 3, 4)):
        num.add(dom, c, c, y)
        den.add(dom, c, c, x)
    groups = est.jackknife_groups(["a", "b", "c"])
    (cell,) = est.ratio_table(num, den, (), groups)
    assert cell["estimate"] == pytest.approx(0.75)
    # replicates 5/6, 4/6, 3/4: v = 2/3 * ((1/12)^2 * 2) = 1/108
    assert cell["se"] == pytest.approx(math.sqrt(1 / 108))
    half = est.t975(2) * math.sqrt(1 / 108)
    assert cell["ci95"] == pytest.approx([0.75 / math.exp(half / 0.75), 0.75 * math.exp(half / 0.75)])
    assert cell["clusters"] == 3 and cell["unstable"]
    # two clusters: no interval
    (two,) = est.ratio_table(num, den, (), est.jackknife_groups(["a", "b"]) | {"c": 0})
    assert two["clusters"] == 3  # clusters counted from the denominator, groups from the map


def test_jackknife_groups_hash_beyond_200() -> None:
    few = est.jackknife_groups(["x", "y"])
    assert few == {"x": 0, "y": 1}
    many = est.jackknife_groups([f"c{i}" for i in range(500)])
    assert set(many.values()) <= set(range(200)) and len(set(many.values())) > 150
    assert many == est.jackknife_groups(reversed([f"c{i}" for i in range(500)]))  # order-free


def test_clusters_by_market_and_event() -> None:
    markets = {"r1": {"m1"}, "r2": {"m1", "m2"}, "r3": {"m3"}, "r4": {"m4"}}
    assert est.clusters_of(markets) == {"r1": "r1", "r2": "r1", "r3": "r3", "r4": "r4"}
    joined = est.clusters_of(markets, {"m3": "e1", "m4": "e1"}, rids=["r5"])
    assert joined["r3"] == joined["r4"] == "r3" and joined["r5"] == "r5"


# ------------------------------------------------------------------------------- survival


def test_kaplan_meier_by_hand_with_jackknife(monkeypatch) -> None:
    monkeypatch.setattr(est, "tail_ok", lambda tail: True)  # the hand formula (the tail rule is tested below)
    entry = [0, 0, 0, 0, 0]
    exit_ = [1, 2, 2, 3, 4]
    event = [True, True, True, False, True]
    res = est.kaplan_meier(entry, exit_, event, [1] * 5, list(range(5)), (1.5, 2, 3.5, 4))
    s = {k: v["s"] for k, v in res["survival"].items()}
    assert s == pytest.approx({"1.5": 0.8, "2": 0.4, "3.5": 0.4, "4": 0.0})
    assert res["quantiles"]["0.5"]["ms"] == 2.0
    # jackknife of S(1.5): delete the event -> 1, delete any of the 4 others -> 3/4: v = 4/5 (0.04 + 4 * 0.0025)
    se = math.sqrt(0.8 * (0.04 + 0.01))
    lo = res["survival"]["1.5"]["ci95"][0]
    assert lo == pytest.approx(0.8 / math.exp(est.t975(4) * se / 0.8))


def test_kaplan_meier_delayed_entry_and_weights() -> None:
    # an episode re-entering at 2.5 (after an outage) is at risk only from then on
    res = est.kaplan_meier([0, 0, 0, 0, 0, 2.5], [1, 2, 2, 3, 4, 5], [True, True, True, False, True, False],
                           [1] * 6, list(range(6)), (4,))
    assert res["survival"]["4"]["s"] == pytest.approx(0.4 * 0.5)
    # kept at risk from 0 instead, it would have counted at 1 and 2 as well
    naive = est.kaplan_meier([0] * 6, [1, 2, 2, 3, 4, 5], [True, True, True, False, True, False],
                             [1] * 6, list(range(6)), (4,))
    assert naive["survival"]["4"]["s"] == pytest.approx((5 / 6) * (3 / 5) * (1 / 2))
    # weights: the first subject counts twice
    w = est.kaplan_meier([0, 0, 0], [1, 2, 3], [True, True, True], [2, 1, 1], [0, 1, 2], (1, 2))
    assert w["survival"]["1"]["s"] == pytest.approx(1 - 2 / 4)
    assert w["survival"]["2"]["s"] == pytest.approx(0.5 * (1 - 1 / 2))


def test_cumulative_incidence_by_hand() -> None:
    res = est.cumulative_incidence([1, 2, 3, 4], ["A", "B", None, "A"], [1] * 4, [0, 1, 2, 3], ("A", "B"), (1, 2, 4))
    a, b = res["cif"]["A"], res["cif"]["B"]
    assert a["1"]["cif"] == pytest.approx(0.25) and b["2"]["cif"] == pytest.approx(0.25)
    assert a["4"]["cif"] == pytest.approx(0.25 + 0.5)


# ------------------------------------------------------------------------------- episodes and exposure


def _w(wid: int, rid: str, opened: int, last: int, reason: str, lc: int, since: int, closed: int | None = None,
       **kw) -> dict:
    return {"id": wid, "relationship_id": rid, "opened_ms": opened, "last_seen_ms": last,
            "closed_ms": last if closed is None else closed, "close_reason": reason, "left_censored": lc,
            "tracking_since_ms": since, "observations": 3, "suspended_ms": 0, **kw}


def test_episodes_merge_across_an_outage() -> None:
    cov = est.coverage_intervals([{"relationship_id": "r", "start_ms": 0, "end_ms": 100, "end_reason": "feed_down"},
                                  {"relationship_id": "r", "start_ms": 200, "end_ms": 400}])
    a = _w(1, "r", 10, 100, "feed_down", 0, 0)
    b = _w(2, "r", 200, 300, "gone", 1, 200)
    (ep,) = est.build_episodes([a, b], cov)
    assert ep.spans_outage and ep.onset_seen and ep.onset_ms == 10
    assert est.risk_intervals(ep, 10_000) == [(0.0, 90.0, False), (190.0, 290.0, True)]
    # watched in between (an interval from 120 to 150 without a window): not merged
    cov2 = est.coverage_intervals([{"relationship_id": "r", "start_ms": 0, "end_ms": 100},
                                   {"relationship_id": "r", "start_ms": 120, "end_ms": 150},
                                   {"relationship_id": "r", "start_ms": 200, "end_ms": 400}])
    assert len(est.build_episodes([a, b], cov2)) == 2
    # a "gone" close is an end seen: never merged
    assert len(est.build_episodes([_w(1, "r", 10, 100, "gone", 0, 0), b], cov)) == 2


def _inputs(**kw) -> Inputs:
    inp = Inputs(sessions=[{"id": 1, "started_ms": 0, "ended_ms": 2 * DAY}], has_rate_history=False,
                 current_rates={"pair|code|<1k": 1.0})
    inp.panel = [{"relationship_id": "r", "stratum": "pair|code|<1k", "u": 0.1, "panel_key": "r"}]
    for k, v in kw.items():
        setattr(inp, k, v)
    return inp


def test_left_censored_window_counts_in_time_share_not_in_onsets() -> None:
    inp = _inputs(coverage=[{"relationship_id": "r", "start_ms": 0, "end_ms": DAY}],
                  windows=[_w(1, "r", 0, H, "gone", 1, 0, closed=H + 5),
                           _w(2, "r", 10 * H, 11 * H, "gone", 0, 0, closed=11 * H + 5, open_profit=2.0,
                              open_payout=100.0, peak_profit=3.0)])
    rep = build_estimates(inp, since_ms=0, until_ms=DAY)
    t = rep["tables"]["all"]
    assert _cell(t["onset_rate_per_day"])["estimate"] == pytest.approx(1.0)
    assert _cell(t["time_share"])["estimate"] == pytest.approx(2 / 24)
    assert rep["episodes"]["excluded"]["left_censored"] == 1
    assert _cell(t["profit_onset_per_day"])["estimate"] == pytest.approx(2.0)
    assert _cell(t["profit_best_per_day"])["estimate"] == pytest.approx(3.0)
    assert _cell(t["onset_rate_per_day"])["ci95"] is None  # one cluster: no interval
    assert rep["design"]["notes"]  # rates: current only


def test_time_varying_domain_splits_exposure_and_assigns_onsets() -> None:
    inp = _inputs(coverage=[{"relationship_id": "r", "start_ms": 12 * H, "end_ms": 48 * H}],
                  daily=[{"relationship_id": "r", "day_ms": 0, "event_liquidity_min": 500.0, "tags": '["Sports"]'},
                         {"relationship_id": "r", "day_ms": DAY, "event_liquidity_min": 5000.0, "tags": "[]"}],
                  windows=[_w(1, "r", 30 * H, 31 * H, "gone", 0, 12 * H)])
    rep = build_estimates(inp, since_ms=0, until_ms=2 * DAY, by=("liquidity",))
    cells = rep["tables"]["liquidity"]["onset_rate_per_day"]
    assert _cell(cells, "<1k")["denominator"] == pytest.approx(0.5)
    assert _cell(cells, "1k-10k")["denominator"] == pytest.approx(1.0)
    assert _cell(cells, "1k-10k")["estimate"] == pytest.approx(1.0) and _cell(cells, "<1k")["estimate"] == 0


def test_rate_raised_mid_period_member_joins_with_new_weight() -> None:
    d = est.Design([{"relationship_id": "r", "stratum": "s", "u": 0.3}],
                   [{"stratum": "s", "pi": 0.2, "set_ms": 0}, {"stratum": "s", "pi": 0.5, "set_ms": 100}])
    assert d.pi_at("r", 50) is None and d.pi_at("r", 150) == 0.5
    attrs = est.Attributes(d)
    pieces = est.split_pieces("r", 0, 200, 1.0, d, attrs, 0, 1000)
    assert [(p.start, p.ms, p.w) for p in pieces] == [(100, 100.0, 2.0)]


def test_blips_pro_rata_and_lost_time_by_reason() -> None:
    cov = est.coverage_intervals([{"relationship_id": "r", "start_ms": 0, "end_ms": 1000, "blip_ms": 100,
                                   "end_reason": "shed"},
                                  {"relationship_id": "r", "start_ms": 3000, "end_ms": None, "last_alive_ms": 4000}])
    d = est.Design([{"relationship_id": "r", "stratum": "s", "u": 0.0}], current={"s": 0.5})
    pieces = est.exposure_pieces(cov, d, est.Attributes(d), 0, 10_000)
    assert sum(p.ms for p in pieces) == pytest.approx(900 + 1000)
    lost = est.lost_time(cov, d, 0, 10_000)
    assert lost["shed"]["ends"] == 1 and lost["shed"]["days_to_next"] == pytest.approx(2000 / DAY / 0.5)


# ------------------------------------------------------------------------------- profit


def test_episode_profits_ladder_delays_and_dedup() -> None:
    ep = est.Episode("r", [_w(7, "r", 0, 5000, "gone", 0, 0, open_profit=1.0, open_payout=50.0, peak_profit=1.5,
                              observed_ms=4000, profit_usd_s=6.0, p_100ms=0.9, p_1s=0.4, p_10s=None,
                              delays=json.dumps({"100": [120, "open"], "1000": [1010, "open"], "10000": [None, "gone"]}))])
    p = est.episode_profits(ep, {7: {"open_profit": 4.0, "open_payout": 300.0, "best": 5.0}})
    assert (p["onset"], p["size"], p["probe"], p["best"]) == (4.0, 300.0, 1.0, 5.0)
    assert p["tw"] == pytest.approx(1.5)  # 6 USDC-s over 4 s
    assert (p["p_100ms"], p["p_1s"], p["p_10s"]) == (0.9, 0.4, 0.0)  # gone before 10 s: nothing left
    stale = est.Episode("r", [_w(8, "r", 0, 500, "stale", 0, 0, delays=json.dumps({"1000": [None, "stale"]}))])
    assert est.episode_profits(stale, {})["p_1s"] is None  # unknown, not zero
    # r1 and r2 share m1 and overlap: one counts; r3 (m1, later) is alone; r4 overlaps r1 but shares nothing
    winners = est.dedup_winners([("a", {"t1", "t2"}, 0, 10, 1.0), ("b", {"t2"}, 5, 15, 2.0), ("c", {"t1"}, 20, 30, 1.0),
                                 ("d", {"t9"}, 0, 10, 9.0)])
    assert winners == {"b", "c", "d"}
    # the resources are the basket tokens; without a basket, the relationship's markets
    ep_b = est.Episode("r1", [_w(1, "r1", 0, 5, "gone", 0, 0, basket_sig="tokA,tokB")])
    assert est.episode_resources(ep_b, {"r1": {"m1"}}) == {"t:tokA", "t:tokB"}
    assert est.episode_resources(est.Episode("r1", [_w(1, "r1", 0, 5, "gone", 0, 0)]), {"r1": {"m1"}}) == {"m:m1"}


# ------------------------------------------------------------------------------- verification


def test_effective_q_with_unanswered_tail() -> None:
    assert est.effective_q([0.01, 0.02, 0.03, 0.04], [True, True, False, True], 0.05) == (0.03, 2, 1)
    assert est.effective_q([0.01, 0.02], [True, True], 0.05) == (0.05, 2, 0)
    res = est.share_with_interval([1, 1, 0, 1], [1, 1, 1, 1], [0, 1, 2, 3])
    assert res["share"] == 0.75 and res["ci95"] is None  # fewer than 5 answered


def test_validity_effective_q_and_seed_apart() -> None:
    panel, requests, answers = [], [], {}
    rid_n = 0
    for grp, verdicts in (("llm_4of4", ["valid"] * 6 + ["invalid"] * 2 + [None, "valid"]), ("import:opus", ["valid"] * 6)):
        for i, v in enumerate(verdicts):
            rid_n += 1
            rid = f"r{rid_n}"
            panel.append({"relationship_id": rid, "stratum": f"pair|{grp}|<1k", "u": 0.0, "panel_key": rid})
            requests.append({"req_id": rid_n, "rid": rid, "trigger": "sample", "requested_ms": 0, "u": 0.01 * (i + 1),
                             "q": 0.5, "sample_group": grp, "stratum": f"pair|{grp}|<1k", "pi": 0.5})
            if v is not None:
                answers[rid_n] = {"verdict": v, "done_ms": 10}
    inp = _inputs(panel=panel, requests=requests, answers=answers,
                  current_rates={"pair|llm_4of4|<1k": 0.5, "pair|import:opus|<1k": 1.0},
                  coverage=[{"relationship_id": "r1", "start_ms": 0, "end_ms": 100}])
    v = build_estimates(inp, since_ms=0, until_ms=1000)["validity"]
    g = v["groups"]["llm_4of4"]
    assert g["q_eff"] == pytest.approx(0.09) and g["answered"] == 8 and g["left_out_out_of_order"] == 1
    assert g["valid"]["share"] == pytest.approx(6 / 8) and g["valid"]["ci95"] is not None
    assert v["groups"]["import:opus"]["seed"] and v["groups"]["import:opus"]["valid"]["share"] == 1.0
    assert v["pooled_without_seed"]["n"] == 8  # the seed is never pooled


# ------------------------------------------------------------------------------- the report on real files


def test_empty_database_gives_a_readable_report(tmp_path) -> None:
    db = tmp_path / "observe.db"
    ObservationStore(db).close()
    rep = estimates(db)
    assert rep["empty"]
    assert "no recorded data" in format_estimates(rep)


def _one_day(db) -> None:
    store = ObservationStore(db)
    sid = store.start_session(apab_version="t", settings={}, started_ms=0)
    for i in range(4):
        rid = f"r{i}"
        store.upsert("obs_panel", {"relationship_id": rid, "stratum": "pair|code|<1k", "u": 0.1 * i, "panel_key": rid,
                                   "first_ms": 0})
        store.insert("obs_coverage", {"session_id": sid, "relationship_id": rid, "start_ms": 0, "end_ms": DAY,
                                      "last_alive_ms": DAY, "blip_ms": 0, "end_reason": "session_end"})
        store.insert("obs_windows", {"session_id": sid, "relationship_id": rid, "opened_ms": H * (i + 1),
                                     "last_seen_ms": H * (i + 1) + 5000, "closed_ms": H * (i + 1) + 6000,
                                     "close_reason": "gone", "left_censored": 0, "tracking_since_ms": 0,
                                     "open_profit": 1.0, "open_payout": 10.0})
    store.save_panel(seed="s", rates={"pair|code|<1k": 0.5}, decisions={}, session_id=sid, now_ms=0)
    store.end_session(sid, ended_ms=DAY, reason="stopped", counters={})
    store.close()


def test_one_day_database_report_and_cli(tmp_path, monkeypatch) -> None:
    db = tmp_path / "observe.db"
    _one_day(db)
    rep = estimates(db)
    assert rep["exposure"]["members"] == 4  # u 0, 0.1, 0.2, 0.3 < 0.5
    onset = _cell(rep["tables"]["all"]["onset_rate_per_day"])
    assert onset["estimate"] == pytest.approx(1.0) and onset["ci95"] is not None and onset["unstable"]
    text = format_estimates(rep)
    assert "onset rate" in text and "unstable" in text
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("APAB_CONFIG", raising=False)
    cfg = tmp_path / "config.toml"
    runner = CliRunner()
    assert runner.invoke(cli.app, ["--config", str(cfg), "init"]).exit_code == 0
    res = runner.invoke(cli.app, ["--config", str(cfg), "study", "estimates", "--db", str(db), "--json",
                                  "--by", "shape"])
    assert res.exit_code == 0, res.output
    assert json.loads(res.stdout)["cells"] == ["all", "shape"]
    bad = runner.invoke(cli.app, ["--config", str(cfg), "study", "estimates", "--db", str(db), "--by", "colour"])
    assert bad.exit_code != 0


# ------------------------------------------------------------------------------- suspensions, tail rules, clusters, requests


def test_suspension_closes_are_events_continuations_or_censoring() -> None:
    running = est.coverage_intervals([{"relationship_id": "r", "start_ms": 0, "end_ms": 100_000}])
    stale = _w(1, "r", 1000, 10_000, "stale", 0, 0)
    (ep,) = est.build_episodes([stale], running)
    assert ep.windows[0]["_end"] == "event"  # books back within the blip limit, no plan: an end seen
    assert est.risk_intervals(ep, 10**9) == [(0.0, 9000.0, True)]  # at the last sighting
    # a new window opening when the books came back: the opportunity went on (another basket)
    (ep,) = est.build_episodes([stale, _w(2, "r", 12_000, 20_000, "gone", 1, 0)], running)
    assert ep.continued == 1 and est.risk_intervals(ep, 10**9) == [(0.0, 9000.0, False), (11_000.0, 19_000.0, True)]
    # the coverage ended with it (an outage beyond the blip limit): loss of tracking
    ended = est.coverage_intervals([{"relationship_id": "r", "start_ms": 0, "end_ms": 11_000}])
    (ep,) = est.build_episodes([stale], ended)
    assert ep.windows[0]["_end"] == "censored" and est.risk_intervals(ep, 10**9)[0][2] is False
    # the recorder's explicit outcome wins over the inference
    (ep,) = est.build_episodes([dict(stale, end_outcome="never_seen_again")], running)
    assert ep.windows[0]["_end"] == "censored"
    (ep,) = est.build_episodes([dict(stale, end_outcome="books_back_no_plan")], ended)
    assert ep.windows[0]["_end"] == "event"


def test_suspended_share_and_ended_in_suspension_in_the_report() -> None:
    inp = _inputs(coverage=[{"relationship_id": "r", "start_ms": 0, "end_ms": DAY}],
                  windows=[_w(1, "r", H, H + 10_000, "stale", 0, 0, suspended_ms=1000)])
    ep = build_estimates(inp, since_ms=0, until_ms=DAY)["episodes"]
    assert ep["closes"]["ended_in_suspension"] == 1 and ep["suspended_share_of_window_time"] == pytest.approx(0.1)


def test_kaplan_meier_tail_rule_and_counts() -> None:
    # 20 episodes in 20 clusters, all ended by 10; one long one (cluster 0) followed to 100
    entry = [0] * 21
    exit_ = list(range(1, 21)) + [100]
    event = [True] * 20 + [False]
    res = est.kaplan_meier(entry, exit_, event, [1] * 21, list(range(20)) + [0], (5, 50))
    s5, s50 = res["survival"]["5"], res["survival"]["50"]
    assert s5["ci95"] is not None and s5["clusters_after"] == 16 and s5["events_up_to"] == 5
    assert s50["ci95"] is None and s50["at_risk_after"] == 1 and s50["clusters_after"] == 1  # one cluster left
    assert s50["events_after"] == 0


def test_cumulative_incidence_tail_rule() -> None:
    res = est.cumulative_incidence([1, 2, 3, 4], ["A", "B", None, "A"], [1] * 4, [0, 1, 2, 3], ("A", "B"), (4,))
    assert res["cif"]["A"]["4"]["ci95"] is None  # 2 events of A, no one followed after 4


def test_validity_interval_needs_clusters() -> None:
    two = est.share_with_interval([1] * 20, [1] * 20, [0] * 10 + [1] * 10)
    assert two["share"] == 1.0 and two["ci95"] is None and two["clusters"] == 2
    one = est.share_with_interval([1] * 15 + [0] * 5, [1] * 20, [0] * 20)
    assert one["ci95"] is None and one["n_eff"] <= 1
    four = est.share_with_interval([1] * 20, [1] * 20, [i // 5 for i in range(20)])
    assert four["ci95"] is not None and four["n_eff"] == 4.0  # p = 1: Kish's n capped at the clusters


def _sample_inputs(n: int, *, extra: list[dict] | None = None, answers_extra: dict | None = None) -> Inputs:
    panel, req, answers = [], [], {}
    for i in range(n):
        rid = f"r{i}"
        panel.append({"relationship_id": rid, "stratum": "pair|llm|<1k", "u": 0.0, "panel_key": rid})
        req.append({"req_id": i + 1, "rid": rid, "trigger": "sample", "requested_ms": 0, "u": 0.001 * (i + 1),
                    "q": 0.05, "sample_group": "llm", "stratum": "pair|llm|<1k", "pi": 1.0})
        answers[i + 1] = {"verdict": "valid" if i else "invalid", "picked_ms": 10 + i, "done_ms": 20 + i}
    for r in extra or []:
        panel.append({"relationship_id": r["rid"], "stratum": "pair|llm|<1k", "u": 0.0, "panel_key": r["rid"]})
        req.append({"trigger": "sample", "q": 0.05, "sample_group": "llm", "stratum": "pair|llm|<1k", "pi": 1.0, **r})
    answers.update(answers_extra or {})
    return Inputs(sessions=[{"id": 1, "started_ms": 0, "ended_ms": 10 * DAY}], panel=panel, requests=req,
                  answers=answers, has_rate_history=False, current_rates={"pair|llm|<1k": 1.0},
                  markets={f"r{i}": {f"m{i}"} for i in range(n + 10)})


def test_effective_q_ignores_requests_after_the_cutoff() -> None:
    # 40 answered; a new key with a small u requested after the verifier's last pick: no chance yet
    inp = _sample_inputs(40, extra=[{"req_id": 900, "rid": "late", "requested_ms": 5 * DAY, "u": 0.0005}])
    g = build_estimates(inp, since_ms=0, until_ms=10 * DAY)["validity"]["groups"]["llm"]
    assert g["q_eff"] == 0.05 and g["answered"] == 40 and g["requested_after_cutoff"] == 1
    assert g["cutoff_ms"] == 49  # the last pick


def test_one_request_per_relationship_and_errors_dropped() -> None:
    # r0 re-asked for a new definition (invalid again), r6 errored: 5 valid of 6 relationships
    inp = _sample_inputs(6, extra=[{"req_id": 99, "rid": "r0", "requested_ms": 1, "u": 0.001},
                                   {"req_id": 98, "rid": "r6", "requested_ms": 0, "u": 0.0065}],
                         answers_extra={99: {"verdict": "invalid", "picked_ms": 30, "done_ms": 31},
                                        98: {"verdict": None, "error": "timeout", "picked_ms": 12, "done_ms": 13}})
    v = build_estimates(inp, since_ms=0, until_ms=10 * DAY)["validity"]
    g = v["groups"]["llm"]
    assert v["superseded"] == 1 and g["errored"] == 1 and g["answered"] == 6
    assert g["valid"]["share"] == pytest.approx(5 / 6)


def test_membership_read_when_the_relationship_left_the_universe() -> None:
    # rate raised 0.2 -> 0.5 at day 2; x (u 0.3) resolved and left at day 1: never a member; y (u 0.1): weight 5
    panel = [{"relationship_id": "x", "stratum": "s|a|t", "u": 0.3, "panel_key": "x"},
             {"relationship_id": "y", "stratum": "s|a|t", "u": 0.1, "panel_key": "y"}]
    hist = [{"stratum": "s|a|t", "pi": 0.2, "set_ms": 0}, {"stratum": "s|a|t", "pi": 0.5, "set_ms": 2 * DAY}]
    truth = [{"rid": r, "state": "held", "learned_ms": DAY, "first_seen_ms": 0, "resolved_members": 2,
              "total_members": 2} for r in ("x", "y")]
    inp = Inputs(sessions=[{"id": 1, "started_ms": 0, "ended_ms": 5 * DAY}], panel=panel, rate_history=hist,
                 truth=truth, coverage=[{"relationship_id": "y", "start_ms": 0, "end_ms": DAY}])
    tr = build_estimates(inp, since_ms=0, until_ms=5 * DAY)["truth"]
    assert tr["verdict_x_truth"] == {"not judged": {"held": {"weighted": 5.0, "count": 1}}}


def test_judged_valid_figures_come_from_the_verification_sample() -> None:
    # two relationships in the sample (q 0.5): r0 valid, r1 invalid; r2 outside the sample, judged valid by an
    # "open" request: not in the valid-only figures
    panel = [{"relationship_id": f"r{i}", "stratum": "pair|llm|<1k", "u": 0.0, "panel_key": f"r{i}"} for i in range(3)]
    req = [{"req_id": i + 1, "rid": f"r{i}", "trigger": "sample", "requested_ms": 0, "u": 0.1 * (i + 1), "q": 0.5,
            "sample_group": "llm"} for i in range(2)]
    req.append({"req_id": 3, "rid": "r2", "trigger": "open", "requested_ms": 0})
    answers = {1: {"verdict": "valid", "done_ms": 5}, 2: {"verdict": "invalid", "done_ms": 6},
               3: {"verdict": "valid", "done_ms": 7}}
    cov = [{"relationship_id": f"r{i}", "start_ms": 0, "end_ms": DAY} for i in range(3)]
    wins = [_w(i + 1, f"r{i}", H * (i + 1), H * (i + 1) + 1000, "gone", 0, 0) for i in range(3)]
    inp = Inputs(sessions=[{"id": 1, "started_ms": 0, "ended_ms": DAY}], panel=panel, requests=req, answers=answers,
                 has_rate_history=False, current_rates={"pair|llm|<1k": 1.0}, coverage=cov, windows=wins)
    rep = build_estimates(inp, since_ms=0, until_ms=DAY)
    c = _cell(rep["tables"]["all"]["onset_rate_valid_per_day"])
    assert c["denominator"] == pytest.approx(2 * 2.0)  # r0 and r1, weight 1 / (1 * 0.5) each
    assert c["estimate"] == pytest.approx(0.5)  # one valid onset (r0, weight 2) per 4 weighted days
    assert rep["judged"]
    nothing = build_estimates(_inputs(coverage=cov[:1], windows=wins[:1]), since_ms=0, until_ms=DAY)
    assert not nothing["judged"] and "nothing judged yet" in format_estimates(nothing)


def test_the_loader_reads_the_recorders_schema_9_columns(tmp_path) -> None:
    """The recorder's real names: obs_window_suspensions outcomes (gone / lost / replaced /
    resumed / open) -> the estimator's end outcomes, obs_rel_truth.first_covered_ms as the time
    origin, the sessions' evaluation settings and obs_eval_timing in the duration floor."""
    from apab.observe.estimate_report import load_inputs

    db = tmp_path / "observe.db"
    store = ObservationStore(db)
    sid = store.start_session(apab_version="t", started_ms=0,
                              settings={"observe": {"window_resume_s": 5.0},
                                        "evaluation": {"debounce_s": 0.08, "window_recheck_s": 2.0}})
    wids = []
    for i, outcome in enumerate(("gone", "lost", "replaced", "open")):
        wid = store.insert("obs_windows", {"session_id": sid, "relationship_id": f"r{i}", "opened_ms": 1000,
                                           "last_seen_ms": 5000, "closed_ms": 5000, "close_reason": "stale",
                                           "left_censored": 0, "tracking_since_ms": 0, "last_clear_ms": 900,
                                           "end_unseen": int(outcome == "gone"),
                                           "end_bound_ms": 7000 if outcome in ("gone", "replaced") else None})
        store.insert("obs_window_suspensions", {"window_id": wid, "session_id": sid, "start_ms": 2000,
                                                "detected_ms": 2500, "end_ms": 2600, "reason": "stale",
                                                "outcome": "resumed"})  # an earlier one it came back from
        store.insert("obs_window_suspensions", {"window_id": wid, "session_id": sid, "start_ms": 5000,
                                                "detected_ms": 5500, "reason": "stale", "outcome": outcome})
        wids.append(wid)
    store.upsert("obs_rel_truth", {"rid": "r0", "state": "consistent_so_far", "first_seen_ms": 0,
                                   "first_covered_ms": 400})
    store.record_eval_timing({"session_id": sid, "minute_ms": 0, "evaluations": 10, "interval_p50_ms": 150.0,
                              "interval_p95_ms": 2500.0})
    store.close()
    inp = load_inputs(db)
    by_id = {int(w["id"]): w for w in inp.windows}
    assert [by_id[w]["end_outcome"] for w in wids] == ["books_back_no_plan", "never_seen_again", "new_window", None]
    assert by_id[wids[0]]["end_bound_ms"] == 7000 and by_id[wids[0]]["last_clear_ms"] == 900
    assert inp.truth[0]["first_coverage_ms"] == 400
    assert inp.evaluation == {"debounce_s": 0.08, "window_recheck_s": 2.0} and inp.window_resume_ms == 5000
    from apab.observe.estimate_report import _floor_note

    note = _floor_note(inp)
    assert "80 ms" in note and "every 2 s" in note and "p50 150 ms" in note and "p95 2500 ms" in note
    # the estimator then classifies them: an end seen, censoring, a continuation
    ends = []
    for w in (by_id[wids[0]], by_id[wids[1]], by_id[wids[2]]):
        (ep,) = est.build_episodes([w], est.coverage_intervals([]))
        ends.append(ep.windows[0]["_end"])
    assert ends == ["event", "censored", "continued"]
