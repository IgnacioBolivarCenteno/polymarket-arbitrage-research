"""Polymarket taker-fee model.

Research (docs/research/clob-rest-api.md, R1-7 / R1-8): in CLOB V2 the platform taker fee is

    fee(C shares at price p) = C * r * (p * (1 - p)) ** e

with ``r`` / ``e`` from the market's ``fd`` field (absent = fee-free). Fees are always paid in
collateral: on top of the price for BUYs, deducted from proceeds for SELLs. Every order APAB
sends crosses the book (it is a taker), so the taker fee always applies.
"""

from __future__ import annotations

import logging
import math
from dataclasses import dataclass

from apab.models import Market

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class FeeSchedule:
    """Fee parameters of one market. The default instance is fee-free."""

    rate: float = 0.0
    exponent: float = 1.0
    taker_only: bool = True

    def __post_init__(self) -> None:
        if not math.isfinite(self.rate) or self.rate < 0:
            raise ValueError(f"invalid fee rate {self.rate!r}")
        if not math.isfinite(self.exponent) or self.exponent < 0:
            raise ValueError(f"invalid fee exponent {self.exponent!r}")

    @classmethod
    def for_market(cls, m: Market) -> FeeSchedule:
        """The market's taker-fee schedule; a zero schedule unless ``m.fees_enabled``.

        Raises ValueError for a fee-enabled market with an invalid (negative / non-finite)
        rate or exponent - callers must skip such a market rather than guess its fees.
        """
        if not m.fees_enabled:
            return cls()
        # VERIFY-LIVE: fd.r / fd.e are read per market at runtime (category rates change over
        # time, R1-8); confirm on a tiny taker fill that the charged fee matches C*r*(p(1-p))^e.
        return cls(rate=float(m.fee_rate), exponent=float(m.fee_exponent), taker_only=bool(m.fee_taker_only))

    @property
    def is_zero(self) -> bool:
        return self.rate == 0.0

    def taker_fee_per_share(self, price: float) -> float:
        """USDC fee per share for a taker fill at ``price``: ``rate * (p*(1-p))**exponent``.

        ``price`` is clamped to [0, 1]; a non-finite price raises ValueError.
        """
        if not math.isfinite(price):
            raise ValueError(f"invalid price {price!r}")
        if self.rate == 0.0:
            return 0.0
        p = min(1.0, max(0.0, float(price)))
        # VERIFY-LIVE: the operator's fee rounding (per fill, up/down to 1e-6) is unknown; the
        # ladders use the exact formula, so keep min_profit_usd comfortably above rounding noise.
        return self.rate * (p * (1.0 - p)) ** self.exponent

    def taker_fee(self, price: float, shares: float) -> float:
        """USDC fee for a taker fill of ``shares`` at ``price``."""
        return max(0.0, float(shares)) * self.taker_fee_per_share(price)
