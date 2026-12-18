"""Shared test setup."""

from __future__ import annotations

import gc
import os

import pytest

# APAB_TEST_CORE=python|rust: the whole suite with observe.core forced (its default "auto" means
# that value); the suite must pass both ways (docs/core_build.md).
_FORCE_CORE = os.environ.get("APAB_TEST_CORE")
if _FORCE_CORE:
    import apab.polymarket.books_core as _books_core

    _books_core.FORCE_AUTO = _FORCE_CORE

# APAB_TEST_CORE_SOCKETS=rust: the whole suite with the compiled core's sockets: every feed built
# with a fake connection runs it through CoreSockets over a Python fake of the actors
# (tests/core_net_fake.py), and observe.core_sockets "python" / "auto" mean "auto" with the core's
# actors preferred (docs/core_build.md).
_FORCE_SOCKETS = os.environ.get("APAB_TEST_CORE_SOCKETS")
if _FORCE_SOCKETS:
    import apab.polymarket.core_sockets as _core_sockets

    _core_sockets.FORCE = _FORCE_SOCKETS


# APAB_TEST_CORE_EVAL=rust: the whole suite with the evaluation's cost reading in the compiled core
# wherever the book store is the core's (observe.core_eval "python" / "rust" mean "auto"); "python":
# never (docs/core_build.md).
_FORCE_EVAL = os.environ.get("APAB_TEST_CORE_EVAL")
if _FORCE_EVAL:
    import apab.observe.gap as _gap

    _gap.FORCE_CORE_EVAL = _FORCE_EVAL


# APAB_TEST_SOLVER_THREADS=1: the whole suite with HiGHS on one thread (observe.solver_threads means 1
# whatever its value), set before the first HiGHS run of the test process
_FORCE_THREADS = os.environ.get("APAB_TEST_SOLVER_THREADS")
if _FORCE_THREADS:
    import apab.arb.solver as _solver

    _solver.FORCE_HIGHS_THREADS = int(_FORCE_THREADS)
    _solver.set_highs_threads(int(_FORCE_THREADS))


@pytest.fixture(autouse=True)
def _forced_core_sockets(request, monkeypatch):
    if _FORCE_SOCKETS == "rust" and "feed_sockets" not in request.fixturenames:
        from core_net_fake import wrap_feeds

        wrap_feeds(monkeypatch)
    yield


@pytest.fixture(params=["python", "core"])
def feed_sockets(request, monkeypatch):
    """The feed's policy tests twice: with the fake connection as it is (the websockets seam) and
    through the core's sockets (CoreSockets over a fake of the actors: tests/core_net_fake.py)."""
    if request.param == "core":
        from core_net_fake import wrap_feeds

        wrap_feeds(monkeypatch)
    return request.param


@pytest.fixture(autouse=True)
def _unfreeze_gc():
    """An observe runtime freezes the heap once its start-up ends (observe.gc_freeze,
    apab.observe.stall.GcFreeze); in the test process that must not outlive the test, or later
    tests' garbage cycles would pile up uncollected."""
    thresholds = gc.get_threshold()
    yield
    if gc.get_freeze_count():
        gc.unfreeze()
    if gc.get_threshold() != thresholds:
        gc.set_threshold(*thresholds)
