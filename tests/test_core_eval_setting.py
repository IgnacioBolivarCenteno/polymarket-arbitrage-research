"""observe.core_eval (the evaluation's cost reading in the compiled core), with or without
the core installed: the setting, the start-up refusal, the doctor's ``core`` line and the status."""

from __future__ import annotations

import pytest

import apab.observe.gap as gap_mod
from apab.config import Settings
from apab.observe.doctor import FAIL, check_core
from apab.observe.status import core_line
from apab.polymarket.books import OrderBookStore


def test_the_default_is_python_and_changes_nothing():
    assert Settings().observe.core_eval == "python"
    import random  # noqa: PLC0415

    from test_observe_gap import random_case  # noqa: PLC0415

    store, ev = random_case(random.Random(1))
    fn = gap_mod.GapFunction(ev)
    assert fn._core_eval is (gap_mod.FORCE_CORE_EVAL == "rust")


def test_rust_refuses_a_python_store(monkeypatch):
    monkeypatch.setattr(gap_mod, "FORCE_CORE_EVAL", None)
    monkeypatch.setattr(gap_mod, "LAST_CORE_EVAL", None)
    assert gap_mod.check_core_eval("python", OrderBookStore()) == "python"
    assert gap_mod.check_core_eval("auto", OrderBookStore()) == "python"
    with pytest.raises(RuntimeError, match="observe.core_eval"):
        gap_mod.check_core_eval("rust", OrderBookStore())
    with pytest.raises(ValueError):
        gap_mod.check_core_eval("fast", OrderBookStore())
    assert gap_mod.core_eval_info(OrderBookStore()) == {"kind": "python", "setting": "fast"}
    monkeypatch.setattr(gap_mod, "FORCE_CORE_EVAL", "rust")  # (the test setup: "python" means auto)
    assert gap_mod.core_eval_choice("python") == "auto"
    assert gap_mod.check_core_eval("python", OrderBookStore()) == "python"


def test_the_doctor_says_what_the_evaluation_will_be():
    [c] = check_core("rust", True, "0.3.0", None, None, core_eval="rust", eval_available=False)
    assert c.level == FAIL and "observe.core_eval" in c.detail and "0.3.0" in c.detail
    [c] = check_core("python", True, "0.3.0", None, None, core_eval="rust", eval_available=True)
    assert c.level == FAIL and "does not resolve" in c.detail
    [c] = check_core("auto", True, "0.3.0", None, {"workers": [{"core": "rust", "core_eval": "rust"}]},
                     core_eval="auto", eval_available=True)
    assert c.level != FAIL and "the evaluation will be rust (observe.core_eval = auto), running now: rust" in c.detail
    [c] = check_core("auto", True, "0.3.0", None, None)
    assert c.level != FAIL and "the evaluation will be python (observe.core_eval = python)" in c.detail
    assert c.data["eval_will_be"] == "python"


def test_the_status_line_names_the_core_evaluation():
    core = {"kind": "rust", "version": "0.3.0", "setting": "rust", "frames_core": 99, "frames_refused": 1,
            "eval": {"kind": "rust", "setting": "rust", "calls": 1234, "unchanged_calls": 56}}
    assert core_line(core).endswith("; eval rust (1,234 evaluations, 56 skip tests)"), core_line(core)
    core["eval"] = {"kind": "python", "setting": "python"}
    assert "eval" not in core_line(core)
