"""Verification from the observer's requests (``apab discover verify --from-requests``,
apab.discovery.verify.verify_from_requests): order, reuse, the per-day / per-window caps, exact
latency fields, the failure category, the lock, changed definitions, and the study report
(apab.observe.verify_study). Offline: FakeBackend only, observe.db written by the real store."""

import asyncio
import json
from types import SimpleNamespace

import pytest
from test_discovery_verify import proposed, verdict
from test_discovery_verify import settings as _settings

from apab.config import ObserveSettings, Settings
from apab.discovery.llm import FakeBackend, LLMError
from apab.discovery.runlock import DiscoveryBusy
from apab.discovery.verify import RequestReport, read_requests, verdict_of, verify_from_requests
from apab.models import RelationshipStatus
from apab.observe.gap import Gap
from apab.observe.store import ObservationStore
from apab.observe.verify_requests import VerifyRequests, sample_u
from apab.observe.verify_study import format_study, verification_study
from apab.storage.db import Database

ST = RelationshipStatus
T0 = 1_790_000_000_000


def settings(**kw):
    """These tests were written for two verifiers per request (verify_requests_num_verifiers was
    added later with default 1: tests/test_v1_nightly_verify.py covers one judge)."""
    kw.setdefault("verify_requests_num_verifiers", 2)
    return _settings(**kw)


@pytest.fixture
def db(tmp_path):
    d = Database(tmp_path / "apab.db")
    yield d
    d.close()


class Wall:
    """Wall clock of the verifier: +1 ms per read, +MODEL_MS per verifier call (FakeBackend)."""

    MODEL_MS = 30_000

    def __init__(self, t=T0 + 600_000):
        self.t = t

    def __call__(self):
        self.t += 1
        return self.t

    def answer(self, data):
        def fn(system, prompt, schema):
            self.t += self.MODEL_MS
            return data() if callable(data) else dict(data)
        return fn


class Lock:
    def __init__(self, busy=False):
        self.busy = busy
        self.held = 0
        self.taken = 0

    def acquire(self, wait_s=0.0):
        if self.busy:
            raise DiscoveryBusy("held by a discovery run")
        self.held += 1
        self.taken += 1

    def release(self):
        self.held -= 1


def observe_db(tmp_path, rels):
    store = ObservationStore(tmp_path / "observe.db")
    vr = VerifyRequests(Settings(observe=ObserveSettings()), store, session_id=1)
    vr.set_definitions({r.id: SimpleNamespace(rel=r) for r in rels.values()})
    return store, vr


def windows(store, *rows):
    """obs_windows (rel, opened, closed, peak) -> ids."""
    ids = []
    for rid, opened, closed, peak in rows:
        ids.append(store.insert("obs_windows", {"relationship_id": rid, "opened_ms": opened, "last_seen_ms": opened,
                                                "closed_ms": closed, "peak_profit": peak}))
    store.flush()
    return ids


async def run(db, store, backend, wall, *, lock=None, s=None, **kw):
    store.flush()
    report = RequestReport()
    await verify_from_requests(db, s or settings(template_reuse=False), backend, observe_db=store.path,
                               lock=lock or Lock(), wall_ms=wall, once=True, report=report, **kw)
    return report


def results(db):
    return {r["req_id"]: r for r in db.verification_results()}


async def test_order_reuse_and_exact_latency(db, tmp_path):
    rels = await proposed(db)
    store, vr = observe_db(tmp_path, rels)
    w2, w3 = windows(store, (rels["w2"].id, T0 + 5, None, 3.0), (rels["w3"].id, T0 + 6, T0 + 7, 9.0))
    vr.on_universe([SimpleNamespace(relationship=rels["w1"], panel=True, panel_key="k1", panel_stratum="pair|llm_1of4|<1k",
                                    stratum="sample", pi=0.5, provenance="llm_1_of_1")], T0)
    vr.on_near(rels["w2"].id, Gap(0.01, ("t",), 10.0), T0 + 1)
    vr.on_window_open(rels["w2"].id, w2, -0.01, 10.0, T0 + 5)
    vr.on_window_open(rels["w3"].id, w3, -0.02, 10.0, T0 + 6)
    wall = Wall()
    order = []

    def answer(system, prompt, schema):
        order.append(next(e for e, day in (("w1", "November 12"), ("w2", "November 19"), ("w3", "November 26"))
                          if day in prompt))
        wall.t += Wall.MODEL_MS
        return verdict()

    be = FakeBackend({"verify": answer})
    rep = await run(db, store, be, wall)
    # sample first (the only trigger a validity estimate rests on), then open (the better window
    # first: w3 peak 9 > w2 peak 3), then near (answered with w2)
    assert order == ["w1", "w1", "w3", "w3", "w2", "w2"]
    got = results(db)
    near, open2, open3, sample = got[2], got[3], got[4], got[1]
    assert (open2["reused"], open2["calls"], near["reused"], near["calls"]) == (0, 2, 1, 0)
    assert near["verdict"] == open2["verdict"] == "valid" and near["failure_category"] == "none"
    assert near["picked_ms"] == near["done_ms"] == open2["done_ms"]
    for r in (open3, open2, sample):
        assert r["done_ms"] - r["picked_ms"] == 2 * Wall.MODEL_MS + 1  # model time: two verifier calls (+1 ms read)
        # a verdict reached from a request is recorded only: the status stays (verify_requests_change_status off)
        assert r["picked_ms"] - r["requested_ms"] > 0 and r["status_after"] == "proposed"
    assert db.get_relationship(rels["w1"].id).status is ST.PROPOSED
    # which trigger's verification produced each verdict: its own, or (reused) the one it reused
    assert [(r["trigger"], r["source_trigger"]) for r in (open3, open2, near, sample)] == [
        ("open", "open"), ("open", "open"), ("near", "open"), ("sample", "sample")]
    assert sample["picked_ms"] < open3["picked_ms"] < open2["picked_ms"]
    assert (rep.answered, rep.verified, rep.reused, rep.llm_calls) == (4, 3, 1, 6)
    assert rep.by_trigger == {"sample": {"answered": 1, "verified": 1, "waiting": 0, "allowed": 1},
                              "open": {"answered": 2, "verified": 2, "waiting": 0, "allowed": 2},
                              "near": {"answered": 1, "verified": 0, "waiting": 0, "allowed": 1}}
    # nothing is answered twice, and a new request of a verified relationship reuses its verdict
    vr.on_near(rels["w3"].id, Gap(0.0, ("t",), 1.0), T0 + 10)
    rep = await run(db, store, be, wall)
    late = results(db)[5]
    assert (late["reused"], late["calls"], late["verdict"], rep.llm_calls) == (1, 0, "valid", 0)
    assert late["source_trigger"] == "open"
    assert len(results(db)) == 5


async def test_caps_count_relationships_per_day_and_per_window(db, tmp_path):
    rels = await proposed(db)
    store, vr = observe_db(tmp_path, rels)
    for i, e in enumerate(("w1", "w2", "w3")):
        vr.on_near(rels[e].id, Gap(0.01, (), 1.0), T0 + i)
    wall = Wall()
    be = FakeBackend({"verify": wall.answer(verdict())})
    rep = await run(db, store, be, wall, s=settings(template_reuse=False, verify_max_per_day=1,
                                                    verify_max_per_window=0, verify_sample_quota_per_day=0))
    assert len(results(db)) == 1 and rep.capped.startswith("verify_max_per_day")
    # the window cap: 2 per window_hours, day cap off
    s = settings(template_reuse=False, verify_max_per_day=0, verify_max_per_window=2)
    rep = await run(db, store, be, wall, s=s)
    assert len(results(db)) == 2 and rep.capped.startswith("verify_max_per_window")
    wall.t += int(s.discovery.window_hours * 3_600_000)  # the window moved on
    rep = await run(db, store, be, wall, s=s)
    assert len(results(db)) == 3 and rep.capped == ""


async def test_failure_category_is_required_when_not_valid(db, tmp_path):
    rels = await proposed(db, weeks=("w1", "w2"))
    store, vr = observe_db(tmp_path, rels)
    vr.on_near(rels["w1"].id, Gap(0.01, (), 1.0), T0)
    vr.on_near(rels["w2"].id, Gap(0.01, (), 1.0), T0 + 1)
    no_category = {**verdict("invalid"), "failure_category": "none", "issues": ["x"]}
    wrong = {**verdict("invalid"), "failure_category": "wrong_direction"}
    wall = Wall()
    be = FakeBackend({"verify": [wrong, no_category]})
    await run(db, store, be, wall, s=settings(template_reuse=False, verify_requests_change_status=True))
    a, b = results(db)[1], results(db)[2]
    assert (a["verdict"], a["failure_category"]) == ("invalid", "wrong_direction")
    assert (b["verdict"], b["failure_category"], b["issues"][0]) == ("invalid", "other", "x")
    # with verify_requests_change_status on, the verdict also sets the status, through the usual path
    assert db.get_relationship(rels["w1"].id).status is ST.REJECTED
    assert a["status_after"] == "rejected"
    assert b["calls"] == 1  # one dissent is enough
    low = SimpleNamespace(verification={"verdicts": [verdict(confidence="low")], "verifiers_required": 1},
                          status=ST.PROPOSED)
    assert verdict_of(low)["verdict"] == "uncertain" and verdict_of(low)["failure_category"] == "other"


async def test_lock_busy_waits_and_failures_retry_later(db, tmp_path):
    rels = await proposed(db, weeks=("w1",))
    store, vr = observe_db(tmp_path, rels)
    vr.on_near(rels["w1"].id, Gap(0.01, (), 1.0), T0)
    wall = Wall()
    be = FakeBackend({"verify": [verdict()] * 2})
    rep = await run(db, store, be, wall, lock=Lock(busy=True))
    assert (rep.lock_busy, results(db), be.calls) == (1, {}, [])  # a discovery pass holds the lock: later
    failing = FakeBackend({"verify": [LLMError("boom")] * 3})
    lock = Lock()
    rep = await run(db, store, failing, wall, lock=lock)
    assert results(db) == {} and lock.held == 0 and lock.taken == 1  # pending, retried later


async def test_requests_of_an_older_definition_or_a_gone_relationship(db, tmp_path):
    rels = await proposed(db, weeks=("w1", "w2"))
    store, vr = observe_db(tmp_path, rels)
    vr.on_near(rels["w1"].id, Gap(0.01, (), 1.0), T0)
    vr.on_near("gone", Gap(0.01, (), 1.0), T0)  # not observed: no request
    changed = db.get_relationship(rels["w1"].id)
    changed.constraints = ["LATE -> EARLY"]
    db.save_relationship(changed)
    rep = await run(db, store, FakeBackend({}), Wall())
    row = results(db)[1]
    assert row["verdict"] is None and "definition changed" in row["error"] and rep.error_rows == 1


async def test_a_verified_relationship_is_answered_from_its_stored_verdicts(db, tmp_path):
    rels = await proposed(db, weeks=("w1",))
    rel = db.get_relationship(rels["w1"].id)
    rel.verification = {**rel.verification, "verdicts": [verdict("valid"), verdict("valid")], "verifiers_required": 2}
    rel.status = ST.VERIFIED
    db.save_relationship(rel)
    store, vr = observe_db(tmp_path, {"w1": rel})
    vr.on_near(rel.id, Gap(0.01, (), 1.0), T0)
    be = FakeBackend({})
    await run(db, store, be, Wall())
    row = results(db)[1]
    assert (row["verdict"], row["reused"], row["calls"], be.calls) == ("valid", 1, 0, [])


async def test_dry_run_lists_the_queue_and_writes_nothing(db, tmp_path):
    rels = await proposed(db, weeks=("w1",))
    store, vr = observe_db(tmp_path, rels)
    vr.on_near(rels["w1"].id, Gap(0.01, (), 1.0), T0)
    store.flush()
    rep = await verify_from_requests(db, settings(), None, observe_db=store.path, dry_run=True, wall_ms=Wall())
    assert [i["trigger"] for i in rep.items] == ["near"] and results(db) == {}
    uid, reqs = read_requests(store.path)
    assert uid == vr.uid and len(reqs) == 1


async def test_loop_polls_until_max_passes(db, tmp_path):
    rels = await proposed(db, weeks=("w1",))
    store, vr = observe_db(tmp_path, rels)
    store.flush()
    sleeps = []

    async def sleep(s):
        sleeps.append(s)
        vr.on_near(rels["w1"].id, Gap(0.01, (), 1.0), T0)  # a request arrives meanwhile
        store.flush()
        await asyncio.sleep(0)

    rep = await verify_from_requests(db, settings(template_reuse=False), FakeBackend({"verify": [verdict()] * 2}),
                                     observe_db=store.path, lock=Lock(), wall_ms=Wall(), poll_s=5, max_passes=2,
                                     sleep=sleep)
    assert (rep.passes, sleeps, rep.answered) == (2, [5], 1)


async def test_study_report_validity_timeliness_and_truth(db, tmp_path):
    rels = await proposed(db)
    store, vr = observe_db(tmp_path, rels)
    stratum = "pair|llm_1of4|<1k"
    store.upsert("obs_panel_rates", {"stratum": stratum, "pi": 0.5})
    for i, e in enumerate(("w1", "w2", "w3")):
        store.upsert("obs_panel", {"relationship_id": rels[e].id, "stratum": stratum, "u": 0.1 * i, "panel_key": e})
    store.upsert("obs_panel", {"relationship_id": "x", "stratum": stratum, "u": 0.4, "panel_key": "x"})
    vr.on_universe([SimpleNamespace(relationship=rels[e], panel=True, panel_key=e, panel_stratum=stratum,
                                    stratum="sample", pi=0.5, provenance="llm_1of4") for e in ("w1", "w2", "w3")], T0)
    (w,) = windows(store, (rels["w1"].id, T0 + 1, T0 + 2, 1.0))
    vr.on_window_open(rels["w1"].id, w, -0.01, 1.0, T0 + 1)
    store.upsert("obs_rel_truth", {"rid": rels["w1"].id, "state": "held", "resolved_members": 2})
    store.upsert("obs_rel_truth", {"rid": rels["w2"].id, "state": "violated", "resolved_members": 2})
    wall = Wall()
    be = FakeBackend({"verify": lambda system, prompt, schema: verdict("invalid" if "November 19" in prompt else "valid")})
    await run(db, store, be, wall)
    study = verification_study(store.path, db.verification_results())
    s = study["validity"]["strata"][stratum]
    assert (s["members"], s["requested"], s["answered"], s["valid"], s["pi"]) == (4, 3, 3, 2, 0.5)
    # Poisson sample: inclusion = pi x q (the group had 3 eligible keys < verify_sample_per_group: q = 1)
    assert s["inclusion"] == pytest.approx(0.5) and s["weight"] == pytest.approx(2.0)
    g = study["validity"]["by_provenance"]["llm_1of4"]
    assert g["rate"] == pytest.approx(2 / 3) and g["ci95"][0] < 2 / 3 < g["ci95"][1]
    t = study["timeliness"]["open"]
    assert t["answered"] == 1 and sum(c.get("closed", 0) for c in t["queue_wait"].values()) == 1
    m = study["truth"]["matrix"]
    assert m["valid"]["held"] == 1 and m["invalid"]["violated"] == 1
    assert study["requests"]["sample"]["answered"] == 3
    text = format_study(study)
    assert "llm_1of4" in text and "verdict x resolution" in text
    json.dumps(study)


def test_cli_study_verification_and_dry_run(tmp_path, monkeypatch):
    from test_cli_study import env as env_fixture

    _, run_cli = env_fixture.__wrapped__(tmp_path, monkeypatch)
    catalog = tmp_path / "catalog.db"
    Database(catalog).close()
    store = ObservationStore(tmp_path / "obs.db")
    vr = VerifyRequests(Settings(), store, session_id=1)
    store.close()
    out = run_cli("study", "verification", "--db", str(tmp_path / "obs.db"), "--catalog", str(catalog), "--json").output
    assert json.loads(out)["observe_uid"] == vr.uid
    assert "verdict x resolution" in run_cli("study", "verification", "--db", str(tmp_path / "obs.db"),
                                              "--catalog", str(catalog)).output
    res = run_cli("discover", "verify", "--from-requests", "--dry-run", "--observe-db", str(tmp_path / "obs.db"))
    assert "lock_busy" in res.output and "pending" in res.output
    run_cli("discover", "verify", "--from-requests", "--dry-run", "--observe-db", str(tmp_path / "none.db"), code=1)


# ------------------------------------------------------------------ verdicts and the verification sample


def sample_entry(rel, key, stratum="pair|llm_1of4|<1k"):
    return SimpleNamespace(relationship=rel, panel=True, panel_key=key, panel_stratum=stratum, stratum="sample",
                           pi=0.5, provenance="llm_1of4")


async def test_a_verdict_from_a_request_does_not_change_the_status_by_default(db, tmp_path):
    rels = await proposed(db, weeks=("w1",))
    store, vr = observe_db(tmp_path, rels)
    rid = rels["w1"].id
    vr.on_near(rid, Gap(0.01, (), 1.0), T0)
    wall = Wall()
    be = FakeBackend({"verify": wall.answer(verdict("invalid"))})
    await run(db, store, be, wall)
    row = results(db)[1]
    assert (row["verdict"], row["reused"], row["status_after"], row["source_trigger"]) == ("invalid", 0, "proposed",
                                                                                             "near")
    rel = db.get_relationship(rid)
    assert rel.status is ST.PROPOSED and "verdicts" not in rel.verification  # nothing saved on the relationship
    # a later request of the same definition reuses the recorded verdict (no call)
    calls = len(be.calls)
    vr.on_window_open(rid, 1, -0.01, 1.0, T0 + 5)
    await run(db, store, be, wall)
    row = results(db)[2]
    assert (row["verdict"], row["reused"], row["source_trigger"], len(be.calls)) == ("invalid", 1, "near", calls)


async def test_sample_share_comes_first_in_hash_order_and_the_rest_flows_on(db, tmp_path):
    rels = await proposed(db)
    store, vr = observe_db(tmp_path, rels)
    w1, w2, w3 = (rels[e].id for e in ("w1", "w2", "w3"))
    vr.on_near(w1, Gap(0.01, (), 1.0), T0)
    vr.on_near(w2, Gap(0.01, (), 1.0), T0 + 1)
    lo, hi = sorted(("k-a", "k-b"), key=lambda k: sample_u(vr.seed, k))
    vr.on_universe([sample_entry(rels["w2"], hi), sample_entry(rels["w3"], lo)], T0 + 2)  # w3 has the lower hash
    store.flush()
    sampled = store.query("SELECT rid, u, q, sample_group FROM obs_verify_requests WHERE trigger = 'sample'")
    assert {r["rid"] for r in sampled} == {w2, w3}
    assert all(r["q"] == 1.0 and r["sample_group"] == "llm_1of4" for r in sampled)
    wall = Wall()
    order = []

    def answer(system, prompt, schema):
        order.append(next(e for e, day in (("w1", "November 12"), ("w2", "November 19"), ("w3", "November 26"))
                          if day in prompt))
        wall.t += Wall.MODEL_MS
        return verdict()

    be = FakeBackend({"verify": answer})
    # 2 a day: sample's share (1.2) is 1, open's 1 (largest remainder); open has nothing waiting, so
    # its share flows to sample first: both samples, in increasing u; w1's near waits
    s = settings(template_reuse=False, verify_max_per_day=2, verify_max_per_window=0)
    rep = await run(db, store, be, wall, s=s)
    got = {(r["rid"], r["trigger"]): r for r in results(db).values()}
    assert order == ["w3", "w3", "w2", "w2"]
    assert got[(w3, "sample")]["calls"] > 0 and got[(w3, "sample")]["source_trigger"] == "sample"
    assert (got[(w2, "sample")]["reused"], got[(w2, "sample")]["source_trigger"]) == (0, "sample")
    assert (got[(w2, "near")]["reused"], got[(w2, "near")]["source_trigger"]) == (1, "sample")  # rides on it
    assert (w1, "near") not in got and rep.capped.startswith("verify_max_per_day")
    assert rep.by_trigger["near"] == {"answered": 1, "verified": 0, "waiting": 1, "allowed": 0}
    # the next UTC day: w1's near request
    wall.t += 86_400_000
    await run(db, store, be, wall, s=s)
    assert (w1, "near") in {(r["rid"], r["trigger"]) for r in results(db).values()} and order[-1] == "w1"


def test_share_allocation_gives_each_trigger_its_share_and_lets_the_unused_flow_on():
    from apab.discovery.verify import share_allocation

    shares = {"sample": 0.6, "open": 0.25, "near": 0.15}
    none = {"sample": 0, "open": 0, "near": 0}
    # the brief's case: 300 near, 5 open, 50 sample waiting, a cap of 15
    assert share_allocation(15, none, {"sample": 50, "open": 5, "near": 300}, shares) == {
        "sample": 9, "open": 4, "near": 2}
    # no sample waiting: its share flows to open (as far as it has requests), then to near
    assert share_allocation(15, none, {"sample": 0, "open": 5, "near": 300}, shares) == {
        "sample": 0, "open": 5, "near": 10}
    # near used the whole cap while nothing else waited: a new sample request waits for the period
    assert share_allocation(15, {"sample": 0, "open": 0, "near": 15}, {"sample": 3, "near": 9}, shares) == {
        "sample": 0, "open": 0, "near": 0}
    # partly used: what is left of the cap, sample's share first
    assert share_allocation(15, {"sample": 2, "open": 0, "near": 8}, {"sample": 50, "open": 1, "near": 9}, shares) == {
        "sample": 5, "open": 0, "near": 0}
    assert share_allocation(0, none, {"sample": 5}, shares) == none


def test_sample_requests_go_round_robin_over_groups_each_in_increasing_u():
    from apab.discovery.verify import VerifyRequest, sample_order

    def req(i, group, u):
        return VerifyRequest(i, f"r{i}", "sample", T0, "h", u=u, group=group)

    big = [req(i, "code", u) for i, u in enumerate((0.01, 0.02, 0.03, 0.04, 0.05))]
    small = [req(10, "llm", 0.15), req(11, "llm", 0.12)]
    order = [(r.group, r.u) for r in sample_order(big + small)]
    assert order == [("code", 0.01), ("llm", 0.12), ("code", 0.02), ("llm", 0.15), ("code", 0.03), ("code", 0.04),
                     ("code", 0.05)]


async def test_a_pass_with_many_near_requests_still_serves_the_sample_share(db, tmp_path):
    rels = await proposed(db)
    store, vr = observe_db(tmp_path, rels)
    w1, w2, w3 = (rels[e].id for e in ("w1", "w2", "w3"))
    vr.on_near(w1, Gap(0.01, (), 1.0), T0)
    vr.on_near(w2, Gap(0.01, (), 1.0), T0 + 1)
    vr.on_universe([sample_entry(rels["w3"], "k-a")], T0 + 2)
    wall = Wall()
    be = FakeBackend({"verify": wall.answer(verdict())})
    # one a window: the sample request gets it although the near requests came first
    s = settings(template_reuse=False, verify_max_per_day=0, verify_max_per_window=1)
    rep = await run(db, store, be, wall, s=s)
    got = {(r["rid"], r["trigger"]) for r in results(db).values()}
    assert got == {(w3, "sample")} and rep.by_trigger["near"]["waiting"] == 2


async def test_a_sample_answered_first_is_reused_by_a_later_open_request(db, tmp_path):
    rels = await proposed(db, weeks=("w1",))
    store, vr = observe_db(tmp_path, rels)
    rid = rels["w1"].id
    vr.on_universe([sample_entry(rels["w1"], "k1")], T0)
    wall = Wall()
    be = FakeBackend({"verify": wall.answer(verdict())})
    await run(db, store, be, wall)
    vr.on_window_open(rid, 3, -0.01, 1.0, T0 + 10)
    await run(db, store, be, wall)
    sample, opened = results(db)[1], results(db)[2]
    assert (sample["trigger"], sample["reused"], sample["source_trigger"]) == ("sample", 0, "sample")
    assert (opened["trigger"], opened["reused"], opened["calls"], opened["source_trigger"]) == ("open", 1, 0, "sample")


async def test_the_capped_text_counts_the_passes_own_verifications(db, tmp_path):
    """P8c item 10: the text said "0 relationships verified today" after a pass that verified some
    (it was written before the pass): it gives the counts as they stand after the pass."""
    rels = await proposed(db)
    store, vr = observe_db(tmp_path, rels)
    for i, e in enumerate(("w1", "w2", "w3")):
        vr.on_near(rels[e].id, Gap(0.01, (), 1.0), T0 + i)
    wall = Wall()
    be = FakeBackend({"verify": wall.answer(verdict())})
    rep = await run(db, store, be, wall, s=settings(template_reuse=False, verify_max_per_day=2,
                                                    verify_max_per_window=0, verify_sample_quota_per_day=0))
    assert len(results(db)) == 2
    assert rep.capped.startswith("verify_max_per_day (2): 2 relationships verified today (UTC)"), rep.capped
    assert "near 2" in rep.capped and rep.capped.endswith("near waits")
