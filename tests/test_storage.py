import pytest

from apab.models import (
    Event,
    ExecutionResult,
    ExecutionStatus,
    Fill,
    LegPlan,
    Market,
    Opportunity,
    Outcome,
    Position,
    PositionStatus,
    Relationship,
    RelationshipKind,
    RelationshipMarket,
    RelationshipStatus,
    Settlement,
    Side,
)
from apab.storage.db import Database


@pytest.fixture
def db(tmp_path):
    d = Database(tmp_path / "t.db")
    yield d
    d.close()


def mk_market(cid, event="e1", **kw):
    return Market(condition_id=cid, question=f"Q {cid}?", yes_token_id=f"{cid}y", no_token_id=f"{cid}n", event_id=event, **kw)


def test_catalog_roundtrip(db):
    m = mk_market("c1", neg_risk=True, outcome_prices=(0.4, 0.6), tags=("politics",), tick_size=0.001)
    db.upsert_markets([m, mk_market("c2"), mk_market("c3", event="e2", closed=True)])
    db.upsert_events([Event("e1", "slug", "Title", neg_risk=True, market_condition_ids=("c1", "c2"))])
    assert db.get_market("c1") == m
    assert db.get_market_by_token("c2n").condition_id == "c2"
    assert set(db.get_markets(["c1", "c3", "zz"])) == {"c1", "c3"}
    assert [x.condition_id for x in db.list_markets()] == ["c1", "c2"]
    assert len(db.list_markets(active_only=False)) == 3
    assert db.get_event("e1").market_condition_ids == ("c1", "c2")
    assert [e.event_id for e in db.list_events(neg_risk=True)] == ["e1"]
    # upsert updates in place
    db.upsert_markets([mk_market("c1")])
    assert db.get_market("c1").neg_risk is False


def test_relationship_lifecycle(db):
    rel = Relationship(
        id="r1", kind=RelationshipKind.CROSS_EVENT, title="A implies B",
        markets=[RelationshipMarket("A", "c1"), RelationshipMarket("B", "c2")], constraints=["A -> B"],
        risks=["timing"], verification={"verifiers": [{"verdict": "valid"}]},
    )
    db.save_relationship(rel)
    got = db.get_relationship("r1")
    assert got.markets == rel.markets and got.constraints == ["A -> B"] and got.status is RelationshipStatus.PROPOSED
    db.set_relationship_status("r1", RelationshipStatus.ACTIVE, approved_by="human", note="looks right")
    got = db.get_relationship("r1")
    assert got.status is RelationshipStatus.ACTIVE and got.approved_by == "human" and got.approved_at
    assert got.verification["status_notes"][0]["note"] == "looks right"
    assert [r.id for r in db.list_relationships(RelationshipStatus.ACTIVE)] == ["r1"]
    assert db.list_relationships([RelationshipStatus.REJECTED]) == []
    assert [r.id for r in db.relationships_for_market("c2")] == ["r1"]
    with pytest.raises(KeyError):
        db.set_relationship_status("nope", RelationshipStatus.ACTIVE)


def _opp(profit, ms):
    leg = LegPlan("t1", "c1", Outcome.YES, 10, 0.4, 4.0)
    return Opportunity("r1", [leg], 9.5, 10, profit, profit / 9.5, 10, Settlement.RESOLUTION, None, 0.0, ms, 50.0)


def test_opportunity_windows(db):
    wid = db.open_opportunity_window(_opp(0.5, 1000))
    db.update_opportunity_window(wid, _opp(0.7, 1500))
    db.update_opportunity_window(wid, _opp(0.2, 1800))
    db.close_opportunity_window(wid, "closed", "vanished")
    (row,) = db.list_opportunities()
    assert row["observations"] == 3 and row["best_profit"] == pytest.approx(0.7)
    assert row["duration_ms"] == 800 and row["status"] == "closed"


def test_execution_positions_and_pnl(db):
    res = ExecutionResult(ExecutionStatus.FILLED, [Fill("t1", Side.BUY, 0.4, 10, 0.0, "o1", 5)], 9.5, 9.5, 10.0)
    eid = db.record_execution("r1", "paper", res)
    assert db.list_executions()[0]["id"] == eid
    pid = db.open_position(Position("r1", "paper", {"t1": 10.0}, 9.5, 10.0, "2026-01-01T00:00:00Z", execution_id=eid))
    assert db.exposure("paper") == pytest.approx(9.5)
    assert db.list_positions("paper", PositionStatus.OPEN)[0].holdings == {"t1": 10.0}
    pos = db.close_position(pid, 10.0, "resolved")
    assert pos.realized_pnl == pytest.approx(0.5) and pos.status is PositionStatus.CLOSED
    assert db.exposure("paper") == 0.0
    assert db.realized_pnl_since("paper", "2000-01-01") == pytest.approx(0.5)


def test_llm_usage_and_seen(db):
    db.record_llm_call("claude_cli", "opus", "propose", 1000, 200, 0.0)
    db.record_llm_call("anthropic_api", "claude-opus-5-5", "verify", 2000, 300, 0.01, ok=False, error="x")
    s = db.llm_usage_summary()
    assert s["calls"] == 2 and s["failures"] == 1 and s["input_tokens"] == 3000
    assert not db.was_seen("k")
    db.mark_seen("k", "none")
    assert db.was_seen("k")


# ------------------------------------------------------------------ runtime-safety helpers


def test_busy_timeout_is_explicit_and_can_be_shortened_for_one_block(tmp_path):
    import sqlite3
    import time

    d = Database(tmp_path / "b.db", busy_timeout_ms=1500)
    try:
        assert d.conn.execute("PRAGMA busy_timeout").fetchone()[0] == 1500
        other = sqlite3.connect(tmp_path / "b.db", isolation_level=None)
        other.execute("BEGIN IMMEDIATE")  # another process holds the write lock
        try:
            t0 = time.monotonic()
            with pytest.raises(sqlite3.OperationalError, match="locked"), d.busy_timeout(50):
                assert d.conn.execute("PRAGMA busy_timeout").fetchone()[0] == 50
                d.set_kv("k", "v")
            assert time.monotonic() - t0 < 1.0  # gave up after ~50 ms, not 1.5 s
            assert d.conn.execute("PRAGMA busy_timeout").fetchone()[0] == 1500  # restored
            assert d.get_kv("schema_version") == "1"  # WAL: reads are not blocked by the writer
        finally:
            other.execute("ROLLBACK")
            other.close()
        d.set_kv("k", "v")
        assert d.get_kv("k") == "v"
    finally:
        d.close()


def test_default_busy_timeout(db):
    from apab.storage.db import DEFAULT_BUSY_TIMEOUT_MS

    assert db.conn.execute("PRAGMA busy_timeout").fetchone()[0] == DEFAULT_BUSY_TIMEOUT_MS


def test_mark_market_closed_persists_column_and_json(db):
    db.upsert_markets([mk_market("c1", tags=("x",)), mk_market("c2")])
    assert db.mark_market_closed("c1") is True
    m = db.get_market("c1")
    assert m.closed and not m.tradeable and m.tags == ("x",)
    assert [x.condition_id for x in db.list_markets()] == ["c2"]  # the column changed too
    assert db.get_markets(["c1"])["c1"].closed
    assert db.mark_market_closed("nope") is False


def test_list_opportunities_filters_by_status(db):
    a = db.open_opportunity_window(_opp(0.5, 1000))
    b = db.open_opportunity_window(_opp(0.6, 2000))
    db.close_opportunity_window(a, "executed", "filled")
    assert [w["id"] for w in db.list_opportunities(status="open")] == [b]
    assert [w["id"] for w in db.list_opportunities(status="executed")] == [a]
    assert [w["id"] for w in db.list_opportunities(relationship_id="r1", status="open")] == [b]
    assert db.list_opportunities(relationship_id="other", status="open") == []
    assert len(db.list_opportunities()) == 2


def test_positions_for_execution(db):
    res = ExecutionResult(ExecutionStatus.FILLED, [Fill("t1", Side.BUY, 0.4, 10, 0.0, "o1", 5)], 4.0, 4.0, 10.0)
    eid = db.record_execution("r1", "paper", res)
    assert db.positions_for_execution(eid) == []
    p1 = db.open_position(Position("r1", "paper", {"t1": 10.0}, 4.0, 10.0, "2026-01-01T00:00:00Z", execution_id=eid))
    p2 = db.open_position(Position("r1", "paper", {}, 0.0, 1.0, "2026-01-01T00:00:00Z", execution_id=eid))
    db.close_position(p2, 1.0, "realised")
    db.open_position(Position("r2", "paper", {"t2": 1.0}, 1.0, 1.0, "2026-01-01T00:00:00Z", execution_id=eid + 1))
    rows = db.positions_for_execution(eid)
    assert [p.id for p in rows] == [p1, p2]
    assert [p.status for p in rows] == [PositionStatus.OPEN, PositionStatus.CLOSED]


def test_forget_and_clear_seen(db):
    for key in ("group:a", "group:b", "verify:a", "group_x"):
        db.mark_seen(key)
    assert db.forget_seen("group:a") is True
    assert db.forget_seen("group:a") is False
    assert not db.was_seen("group:a") and db.was_seen("group:b")
    assert db.clear_seen("group:") == 1  # "group_x" does not start with "group:"
    assert db.was_seen("group_x") and db.was_seen("verify:a")
    assert db.clear_seen("%") == 0  # no LIKE wildcards
    assert db.clear_seen() == 2
    assert not db.was_seen("verify:a")


def test_relationships_for_event(db):
    db.upsert_markets([mk_market("c1", event="e1"), mk_market("c2", event="e1"), mk_market("c3", event="e2")])
    for rid, cids in (("r2", ("c1", "c3")), ("r1", ("c1", "c2")), ("r3", ("c3",))):
        db.save_relationship(Relationship(
            id=rid, kind=RelationshipKind.CROSS_EVENT, title=rid,
            markets=[RelationshipMarket(f"M{i}", c) for i, c in enumerate(cids)], constraints=["true"],
        ))
    assert [r.id for r in db.relationships_for_event("e1")] == ["r1", "r2"]
    assert [r.id for r in db.relationships_for_event("e2")] == ["r2", "r3"]
    assert db.relationships_for_event("nope") == []
