"""Final prices of a resolved Gamma market, shared by the trading position manager
(:mod:`apab.execution.positions`) and the observation runtime (:mod:`apab.observe.runtime`).

Kept apart from both so that the observer can read resolutions without importing trading code.
"""

from __future__ import annotations

import json
import math
from collections.abc import Mapping
from typing import Any

# Final (yes, no) payouts per share accepted as a resolution: YES, NO or 50-50.
DECISIVE_PRICES: tuple[tuple[float, float], ...] = ((1.0, 0.0), (0.0, 1.0), (0.5, 0.5))
_PRICE_TOL = 1e-9
# UMA statuses that mean the outcome is final (others: requested/proposed/disputed).
_FINAL_UMA = {"resolved", "settled"}


def _json_list(value: Any) -> list | None:
    """Gamma sends arrays either as JSON strings or as lists."""
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError:
            return None
    return list(value) if isinstance(value, list | tuple) else None


def resolved_prices(raw: Mapping[str, Any]) -> tuple[float, float] | None:
    """(yes, no) final payout per share of a closed, decisively resolved Gamma market, else None.

    Requires ``closed`` true, Yes/No outcome labels (matched by label, not position), outcome
    prices exactly (1, 0), (0, 1) or (0.5, 0.5), and no pending UMA / V2 resolution status.
    """
    if raw.get("closed") is not True:
        return None
    uma = raw.get("umaResolutionStatus")
    if isinstance(uma, str) and uma and uma.lower() not in _FINAL_UMA:
        return None
    v2 = raw.get("resolutionStatus")
    if isinstance(v2, str) and v2 and v2.lower() != "resolved":
        return None
    # VERIFY-LIVE: confirm that a closed market's outcomePrices are final only once UMA has
    # settled (and that v2 markets report resolutionStatus == "resolved").
    labels = _json_list(raw.get("outcomes"))
    prices = _json_list(raw.get("outcomePrices"))
    if not labels or not prices or len(labels) != 2 or len(prices) != 2:
        return None
    norm = [str(x).strip().lower() for x in labels]
    if sorted(norm) != ["no", "yes"]:
        return None
    try:
        values = [float(p) for p in prices]
    except (TypeError, ValueError):
        return None
    if not all(math.isfinite(v) for v in values):
        return None
    pair = (values[norm.index("yes")], values[norm.index("no")])
    for yes, no in DECISIVE_PRICES:
        if abs(pair[0] - yes) <= _PRICE_TOL and abs(pair[1] - no) <= _PRICE_TOL:
            return (yes, no)
    return None
