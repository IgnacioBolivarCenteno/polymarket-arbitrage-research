"""No taker fill that the live gateway could never get.

On a market that delays taker orders (``Market.taker_delay_ms``, sports) a marketable order comes
back "delayed", and the live gateway cancels every order that is not matched at once: it never
fills there. If paper filled such orders after its 250 ms latency, it would book a full basket
profit where live gets nothing, or unwinds a half-done basket at a loss. Paper refuses those
orders, and the executor sends no order on such a market to a gateway that does not declare it
can fill delayed orders.
"""

from __future__ import annotations

import dataclasses

import pytest
from test_executor import ScriptedGateway, World, make_settings, no_sleep

from apab.arb.detector import RelationshipEvaluator
from apab.execution import base
from apab.execution.base import Executor
from apab.execution.paper import PaperGateway
from apab.models import ExecutionStatus


def delayed_world(tmp_path, delays: dict[str, int]) -> World:
    """The standard A/B/C negRisk world with ``max_taker_delay_ms`` raised to 1000 and the taker
    delays ``delays`` (alias -> ms) on its markets."""
    settings = make_settings(tmp_path)
    settings.strategy.max_taker_delay_ms = 1000
    w = World(settings)
    for alias, ms in delays.items():
        w.markets[alias] = dataclasses.replace(w.markets[alias], taker_delay_ms=ms)
    w.by_token.clear()
    w.by_token.update({t: m for m in w.markets.values() for t in (m.yes_token_id, m.no_token_id)})
    w.ev = RelationshipEvaluator(w.rel, w.markets, settings)
    return w


async def test_paper_never_fills_an_order_on_a_market_that_delays_taker_orders(tmp_path):
    w = delayed_world(tmp_path, {"A": 1000})
    gw = PaperGateway(w.store, w.by_token, latency_ms=250, sleep=no_sleep)
    assert await gw.buy_fok("A-N", 0.60, 10) is None  # not: filled after the 250 ms latency
    assert await gw.sell_fak("A-Y", 0.40, 10) is None
    assert gw.consumed() == {}
    assert (await gw.buy_fok("B-N", 0.60, 10)).shares == 10  # no delay: fills as before
    assert PaperGateway.fills_delayed_orders is False


@pytest.mark.parametrize("delays", [{"A": 1000, "B": 1000, "C": 1000}, {"C": 1000}])
async def test_a_basket_with_a_leg_on_a_delayed_market_sends_no_order(tmp_path, delays):
    """Every market delayed, or only one (a mixed basket: live would buy A and B, see C come back
    "delayed", and unwind at a loss); paper must not book the full basket (FILLED). Ladders do not
    admit a delayed market at all, so the basket is detected before the delay starts: the executor
    still refuses it."""
    w = delayed_world(tmp_path, {})
    gw = ScriptedGateway(w)
    opp = w.opportunity(book_view=gw.view)
    assert {leg.token_id for leg in opp.legs} == {"A-N", "B-N", "C-N"}
    for alias, ms in delays.items():  # the delay starts between detection and execution
        w.markets[alias] = dataclasses.replace(w.markets[alias], taker_delay_ms=ms)
    result = await Executor(gw, "paper").execute(opp, w.ctx())
    assert result.status is ExecutionStatus.FAILED
    assert result.fills == [] and gw.calls == []
    assert any("delays taker orders" in note for note in result.notes), result.notes


@pytest.mark.parametrize("ladders_admit_delayed", [False, True])
async def test_recovery_plans_no_order_on_a_delayed_market(tmp_path, monkeypatch, ladders_admit_delayed):
    """Ladders leave a delayed market out; should they ever admit one (a
    gateway that fills delayed orders), the executor still strips it for a gateway that does not."""
    w = delayed_world(tmp_path, {"C": 1000})
    if ladders_admit_delayed:
        real = base.build_token_inputs
        monkeypatch.setattr(base, "build_token_inputs", lambda rel, markets, *a, **kw: real(
            rel, {c: dataclasses.replace(m, taker_delay_ms=0) for c, m in markets.items()}, *a, **kw))
    executor = Executor(PaperGateway(w.store, w.by_token, latency_ms=0, sleep=no_sleep), "paper")
    run = base._Run(settings=w.settings)
    tokens, unknown = executor._recovery_tokens(w.ctx(), {"A-N": 10.0}, run, {"A-N": 10.0, "B-N": 10.0, "C-N": 10.0})
    by_token = {tok.token_id: tok for tok in tokens}
    assert unknown == []
    assert {t for t in ("C-N", "C-Y") if t in by_token and (by_token[t].asks or by_token[t].bids)} == set()
    assert by_token["B-N"].asks and by_token["A-N"].bids  # the other markets are untouched
    expected = ["recovery sends no order on ['C-N', 'C-Y']: their markets delay taker orders"]
    assert run.notes == (expected if ladders_admit_delayed else [])
