"""Core domain types shared by every APAB module.

Conventions (every module relies on these - do not change them casually)
---------------------------------------------------------------------
* Prices are USDC per share, in [0, 1]. Sizes are numbers of outcome shares.
  One share of an outcome token pays exactly 1 USDC if that outcome resolves true
  (and 0.5 if the market resolves 50-50).
* Every Polymarket market handled here is binary: a YES token and a NO token.
  Multi-outcome events are groups of binary markets (negRisk events).
* Order-book sides: ``bids`` sorted best-first (descending price), ``asks`` sorted best-first
  (ascending price). Levels never have size <= 0 and prices are unique within a side.
* Token ids are the CLOB ERC-1155 position ids as decimal strings.
* Wall-clock timestamps are epoch milliseconds (``*_ms``) or ISO-8601 UTC strings (``*_at``).
  Local monotonic times used for staleness checks are named ``*_mono`` (``time.monotonic()``).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import StrEnum


class Outcome(StrEnum):
    YES = "YES"
    NO = "NO"

    @property
    def other(self) -> Outcome:
        return Outcome.NO if self is Outcome.YES else Outcome.YES


class Side(StrEnum):
    BUY = "BUY"
    SELL = "SELL"


# --------------------------------------------------------------------------------------
# Market catalog
# --------------------------------------------------------------------------------------


@dataclass(slots=True)
class Market:
    """One binary Polymarket market (a CTF condition with a YES and a NO token)."""

    condition_id: str
    question: str
    yes_token_id: str
    no_token_id: str
    market_id: str = ""  # Gamma numeric id
    slug: str = ""
    event_id: str = ""
    event_slug: str = ""
    event_title: str = ""
    description: str = ""  # full resolution rules text - the source of truth for logic
    resolution_source: str = ""
    end_date: str | None = None  # ISO-8601; the scheduled end, not necessarily the resolution time
    group_item_title: str = ""  # e.g. the candidate name inside a multi-outcome event
    # Protocol version from Gamma `version`: "v1" = Gnosis CTF positions (token ids from
    # clobTokenIds), "v2" = PositionManager positions (token ids from positionIds; markets
    # created from 2026-11-02). Anything else is rejected at parse time.
    protocol_version: str = "v1"
    question_id: str = ""
    neg_risk: bool = False
    neg_risk_market_id: str | None = None
    neg_risk_augmented: bool = False  # event uses augmented negRisk (placeholders / "Other")
    is_placeholder: bool = False  # augmented-negRisk placeholder outcome (not yet named)
    is_other: bool = False  # the catch-all "Other" outcome of a negRisk event
    tick_size: float = 0.01
    min_order_size: float = 5.0  # in shares
    # Taker fee per share at price p: fee_rate * (p * (1 - p)) ** fee_exponent, paid in
    # collateral on top of the price for buys and deducted from proceeds for sells.
    fees_enabled: bool = False
    fee_rate: float = 0.0
    fee_exponent: float = 1.0
    fee_taker_only: bool = True
    # negRisk adapter fee (Gamma negRiskFeeBips) charged when NO positions are converted;
    # 0 = none / unknown. Only relevant once on-chain convert settlement exists.
    neg_risk_fee_bips: int = 0
    resolution_status: str = ""  # Gamma umaResolutionStatus (UMA lifecycle), "" if unknown
    # Gamma resolutionStatus: the Protocol-V2 resolution state ("inactive" | "active" |
    # "resolved"), "" if absent. Kept next to the UMA status - see ``in_resolution``.
    v2_resolution_status: str = ""
    # Some (sports) markets delay marketable orders (Gamma takerDelayMs). Multi-leg baskets that
    # touch such markets are not executable as near-simultaneous FOK legs, so they are skipped.
    taker_delay_ms: int = 0
    active: bool = True
    closed: bool = False
    accepting_orders: bool = True
    enable_order_book: bool = True
    outcome_prices: tuple[float, float] | None = None  # (yes, no) indicative prices from Gamma
    tags: tuple[str, ...] = ()
    # Clarifications Polymarket published for the market (Gamma /market-clarifications, the UMA
    # bulletin board), oldest first: part of its rules (see gamma.parse_clarifications). Not in
    # the event listing: stored by catalog.refresh_clarifications / Database.set_market_clarifications,
    # and kept by catalog upserts.
    clarifications: tuple[str, ...] = ()
    # When the market was created (ISO-8601 UTC; Gamma market ``createdAt``, else ``startDate``),
    # None if unknown (rows stored before the field existed). Informational: rules saying a
    # window starts "at market creation" start here. Deliberately not part of the rules text,
    # fingerprints or candidate group keys (discovery.candidates.rules_text).
    created_at: str | None = None
    # The market's own volume (all time), 24 h volume and liquidity (USDC) from Gamma at the last
    # catalog sync; None when Gamma did not give the field (or rows stored before it existed).
    # Informational (observation reports): not part of the rules or of any trading decision.
    volume: float | None = None
    volume_24h: float | None = None
    liquidity: float | None = None

    def token_id(self, outcome: Outcome) -> str:
        return self.yes_token_id if outcome is Outcome.YES else self.no_token_id

    def outcome_of(self, token_id: str) -> Outcome:
        if token_id == self.yes_token_id:
            return Outcome.YES
        if token_id == self.no_token_id:
            return Outcome.NO
        raise KeyError(f"token {token_id} does not belong to market {self.condition_id}")

    @property
    def in_resolution(self) -> bool:
        """An outcome has been proposed/disputed/decided, or the market is not in its active V2
        state: prices are converging, rules may be in dispute - never open new baskets here.

        True when EITHER status says so: the UMA status is anything but ""/"requested" (the
        normal state of a UMA market from creation), or the V2 status is anything but ""/"active"
        ("inactive" and "resolved" are not tradeable, research tradability gate).
        VERIFY-LIVE: confirm the status values seen on live v1 and v2 markets (a v1 market must
        not carry V2 "inactive", or every v1 market would be skipped)."""
        uma, v2 = self.resolution_status, self.v2_resolution_status
        if not uma and not v2:  # the usual case, read at every evaluation: no string work
            return False
        uma, v2 = uma.strip().lower(), v2.strip().lower()
        return uma not in ("", "requested") or v2 not in ("", "active")

    @property
    def tradeable(self) -> bool:
        return (
            self.active
            and not self.closed
            and self.accepting_orders
            and self.enable_order_book
            and not self.is_placeholder
            and not self.in_resolution
        )


@dataclass(slots=True)
class Event:
    """A Gamma event: a container of one or more markets."""

    event_id: str
    slug: str
    title: str
    description: str = ""
    neg_risk: bool = False
    neg_risk_market_id: str | None = None
    neg_risk_augmented: bool = False
    protocol_version: str = "v1"  # "v1" | "v2" (see Market.protocol_version)
    cumulative_markets: bool = False  # Gamma cumulativeMarkets: markets are nested thresholds/dates
    end_date: str | None = None
    active: bool = True
    closed: bool = False
    tags: tuple[str, ...] = ()
    market_condition_ids: tuple[str, ...] = ()
    liquidity: float = 0.0
    volume: float = 0.0


# --------------------------------------------------------------------------------------
# Order books
# --------------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Level:
    price: float
    size: float


@dataclass(slots=True)
class BookSnapshot:
    """An immutable-by-convention view of one token's order book at a point in time."""

    token_id: str
    bids: tuple[Level, ...]  # best (highest) first
    asks: tuple[Level, ...]  # best (lowest) first
    exchange_ts_ms: int | None = None
    received_mono: float = 0.0
    tick_size: float | None = None
    min_order_size: float | None = None
    book_hash: str | None = None

    def best_bid(self) -> Level | None:
        return self.bids[0] if self.bids else None

    def best_ask(self) -> Level | None:
        return self.asks[0] if self.asks else None


# --------------------------------------------------------------------------------------
# Relationships (the "correlation database")
# --------------------------------------------------------------------------------------


class RelationshipKind(StrEnum):
    # Auto-generated from a negRisk event: exactly one of its markets resolves YES.
    NEGRISK_PARTITION = "negrisk_partition"
    # Same-event structure found deterministically or by LLM (e.g. threshold ladders).
    INTRA_EVENT = "intra_event"
    # LLM-discovered logic spanning markets in different events.
    CROSS_EVENT = "cross_event"


class RelationshipStatus(StrEnum):
    PROPOSED = "proposed"  # produced by a proposer, not yet verified
    VERIFIED = "verified"  # passed automated verification; awaiting approval
    ACTIVE = "active"  # approved; the monitor trades it
    REJECTED = "rejected"  # failed verification or rejected by a human
    SUSPENDED = "suspended"  # temporarily disabled (anomaly, rules changed, market issue)
    RETIRED = "retired"  # its markets closed/resolved


@dataclass(slots=True)
class RelationshipMarket:
    alias: str  # identifier used in the constraint DSL, e.g. "TRUMP"
    condition_id: str


@dataclass(slots=True)
class Relationship:
    """A set of markets plus logical constraints that hold in every possible world.

    ``constraints`` are lines in the APAB constraint DSL (see ``apab.logic.dsl``); every
    feasible joint resolution of the markets satisfies all of them.
    """

    id: str
    kind: RelationshipKind
    title: str
    markets: list[RelationshipMarket]
    constraints: list[str]
    reasoning: str = ""
    risks: list[str] = field(default_factory=list)
    status: RelationshipStatus = RelationshipStatus.PROPOSED
    source: str = ""  # e.g. "auto:negrisk", "llm:claude-opus-5-5"
    verification: dict = field(default_factory=dict)  # verifier verdicts, checks, notes
    created_at: str = ""
    updated_at: str = ""
    approved_by: str | None = None  # "human" | "auto:<policy>"
    approved_at: str | None = None

    def aliases(self) -> list[str]:
        return [m.alias for m in self.markets]

    def condition_id_for(self, alias: str) -> str:
        for m in self.markets:
            if m.alias == alias:
                return m.condition_id
        raise KeyError(alias)


# --------------------------------------------------------------------------------------
# Opportunities and execution
# --------------------------------------------------------------------------------------


@dataclass(slots=True)
class LegPlan:
    """Buy ``shares`` of one outcome token, paying at most ``limit_price`` per share."""

    token_id: str
    condition_id: str
    outcome: Outcome
    shares: float
    limit_price: float  # worst (highest) book price used; tick-aligned
    expected_cost: float  # USDC incl. fees, from walking the book
    levels: list[Level] = field(default_factory=list)  # (price, shares taken) per level
    side: Side = Side.BUY


class Settlement(StrEnum):
    """How the guaranteed payout of a basket is realised."""

    MERGE = "merge"  # YES+NO of the same market -> merge into USDC immediately
    CONVERT = "convert"  # negRisk NO basket -> convertPositions into USDC immediately
    RESOLUTION = "resolution"  # hold until the markets resolve (or exit early when prices correct)


@dataclass(slots=True)
class Opportunity:
    relationship_id: str
    legs: list[LegPlan]
    total_cost: float  # USDC, incl. fees
    guaranteed_payout: float  # minimum payout over all feasible worlds
    guaranteed_profit: float  # guaranteed_payout - total_cost
    roi: float  # guaranteed_profit / total_cost
    max_payout: float  # maximum payout over feasible worlds
    settlement: Settlement
    resolution_deadline: str | None  # latest end_date among the markets (capital lock-up)
    detected_mono: float
    detected_ms: int
    max_book_age_ms: float  # age of the stalest book used
    notes: list[str] = field(default_factory=list)
    # Worst-case USDC (incl. fees) the legs may cost when they fill within their limits: every
    # share at its leg's limit price, plus, on fee markets, the fee on the extra shares a
    # price-improved FOK BUY may receive (ladders.worst_buy_cost). guaranteed_payout -
    # cost_at_limits is the profit the basket still guarantees then. None = unknown.
    cost_at_limits: float | None = None


class ExecutionStatus(StrEnum):
    FILLED = "filled"  # every leg fully filled
    PARTIAL = "partial"  # some legs filled; recovery needed / attempted
    FAILED = "failed"  # nothing filled
    UNWOUND = "unwound"  # partial fills were unwound


@dataclass(slots=True)
class Fill:
    token_id: str
    side: Side
    price: float  # average price
    shares: float
    fee: float  # USDC
    order_id: str | None = None
    ts_ms: int = 0


@dataclass(slots=True)
class ExecutionResult:
    status: ExecutionStatus
    fills: list[Fill]
    planned_cost: float
    actual_cost: float  # USDC spent net of any unwind proceeds
    guaranteed_payout: float  # min payout of the holdings actually acquired
    notes: list[str] = field(default_factory=list)
    # True when a gateway could not tell what an order did (OrderStateUnknown): the fills above
    # are only what is known, the real holdings must be reconciled with the exchange.
    state_unknown: bool = False


class PositionStatus(StrEnum):
    OPEN = "open"
    CLOSED = "closed"


@dataclass(slots=True)
class Position:
    """A basket of outcome tokens bought for one relationship."""

    relationship_id: str
    mode: str  # "paper" (the only execution mode)
    holdings: dict[str, float]  # token_id -> shares
    entry_cost: float  # USDC paid (incl. fees, net of any unwind proceeds)
    guaranteed_payout: float  # min payout over feasible worlds at entry
    opened_at: str
    settlement: Settlement = Settlement.RESOLUTION
    status: PositionStatus = PositionStatus.OPEN
    id: int | None = None
    execution_id: int | None = None
    closed_at: str | None = None
    exit_value: float | None = None  # USDC realised (sale proceeds, merge/convert, redemption)
    realized_pnl: float | None = None
    close_reason: str | None = None
