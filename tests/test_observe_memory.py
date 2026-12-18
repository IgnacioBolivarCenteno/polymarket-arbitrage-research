"""Memory of the observation: shared worlds, the text nothing observed reads dropped, the
WarmLP float cache of a worker process, and the memory benchmark itself on a tiny catalog."""

from __future__ import annotations

import json

import numpy as np
import observe_worker_fakes as fakes
import pytest

from apab.logic.dsl import parse_constraint
from apab.logic.states import enumerate_states
from apab.models import (
    Market,
    Outcome,
    Relationship,
    RelationshipKind,
    RelationshipMarket,
    RelationshipStatus,
)
from apab.observe import gap
from apab.observe.runtime import slim_for_observation


def _space(aliases, constraint):
    return enumerate_states(list(aliases), [parse_constraint(constraint)])


def test_identical_worlds_are_one_shared_tuple_and_one_read_only_matrix():
    a = _space(["a", "b", "c"], "exactly_one(a, b, c)")
    b = _space(["x", "y", "z"], "exactly_one(x, y, z)")  # other markets, the same worlds
    c = _space(["x", "y"], "x -> y")
    assert a.states == b.states and a.states is b.states and c.states is not a.states
    assert a.aliases != b.aliases
    assert a.matrix is b.matrix and not a.matrix.flags.writeable
    with pytest.raises(ValueError):
        a.matrix[0, 0] = False
    assert np.array_equal(a.payoff_vector("a", Outcome.YES), b.payoff_vector("x", Outcome.YES))
    assert a.forced() == {} and c.n_states == 3


def test_slim_drops_only_what_the_observation_never_reads():
    m = Market(condition_id="0x1", question="Q?", yes_token_id="1", no_token_id="2", event_id="E1",
               event_title="An event", description="long rules " * 100, resolution_source="src",
               clarifications=("c1",), tags=("Politics", "US"), end_date="2030-01-01T00:00:00Z")
    r = Relationship(id="r", kind=RelationshipKind.CROSS_EVENT, title="t", markets=[RelationshipMarket("p", "0x1")],
                     constraints=["p"], reasoning="why " * 100, risks=["x"], status=RelationshipStatus.VERIFIED,
                     source="llm:x", verification={"event_id": "E1", "verdicts": [{"a": 1}] * 10})
    slim_for_observation([m], [r])
    assert (m.description, m.resolution_source, m.clarifications) == ("", "", ())
    assert (m.question, m.tags, m.event_title, m.end_date) == ("Q?", ("Politics", "US"), "An event",
                                                               "2030-01-01T00:00:00Z")
    assert (r.reasoning, r.risks, r.verification) == ("", [], {"event_id": "E1"})
    assert (r.kind, r.constraints, r.source, r.status) == (RelationshipKind.CROSS_EVENT, ["p"], "llm:x",
                                                           RelationshipStatus.VERIFIED)


def test_a_workers_float_cache_is_its_share():
    before = gap._LP_FLOAT_BYTES
    try:
        gap.set_float_cache_bytes(gap.LP_FLOAT_BYTES_DEFAULT / 4)
        assert gap._LP_FLOAT_BYTES == gap.LP_FLOAT_BYTES_DEFAULT // 4
    finally:
        gap.set_float_cache_bytes(before)


def test_the_memory_benchmark_on_a_tiny_catalog(tmp_path):
    from apab.observe.mem_bench import bench, component_sizes, synthetic_book
    from apab.storage.db import Database

    settings = fakes.make_settings(tmp_path)
    db = Database(settings.general.db_path)
    fakes.seed(db)
    db.close()
    rep = bench(settings.general.db_path, tmp_path / "work", max_markets=100)
    stages = [s["stage"] for s in rep["stages"]]
    assert stages[:7] == ["python", "imports", "session", "universe", "books", "evaluated", "evaluated twice"]
    uni = next(s for s in rep["stages"] if s["stage"] == "universe")
    assert uni["relationships"] == 2 and uni["tokens"] == 8
    assert rep["components"]["components"] == 2 and rep["components"]["largest"][0]["tokens"] == 4
    json.dumps(rep)  # the report is JSON
    import random

    yb, ya, nb, na = synthetic_book(random.Random(1), 5)
    assert yb[0][0] < ya[0][0] and abs((1 - ya[0][0]) - nb[0][0]) < 1e-9 and len(yb) <= 5
    assert component_sizes({"a": ["1", "2"], "b": ["2", "3"], "c": ["9"]})["components"] == 2


def test_the_coordinator_reload_benchmark_on_a_tiny_catalog(tmp_path):
    from apab.observe.mem_bench import coordinator_reloads
    from apab.storage.db import Database

    settings = fakes.make_settings(tmp_path)
    db = Database(settings.general.db_path)
    fakes.seed(db)
    db.close()
    rep = coordinator_reloads(settings.general.db_path, tmp_path / "work", max_markets=100, reloads=3)
    assert [r["reload"] for r in rep["reloads"]] == [0, 1, 2, 3]
    assert rep["reloads"][-1]["relationships"] == 2 and rep["reloads"][-1]["markets"] == 4
    json.dumps(rep)
