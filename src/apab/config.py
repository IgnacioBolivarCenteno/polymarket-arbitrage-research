"""Settings: a TOML file (default ``config.toml``) overlaid on safe defaults.

The only execution mode is paper trading (``execution.mode = "paper"``): this release contains
no code that sends real orders, and a config that asks for ``"live"`` fails to load. API keys
(``ANTHROPIC_API_KEY`` for the API backend) come only from the environment, never from this file.
"""

from __future__ import annotations

import logging
import math
import os
import tomllib
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, ValidationInfo, field_validator, model_validator

KILL_SWITCH_FILENAME = "KILL"  # create data/KILL to stop all trading immediately
LOG_LEVELS = ("DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL")  # general.log_level / --log-level, any case
# Names of the notes discovery.prompt_notes / discovery.verifier_notes may list (both lists accept
# every name; the note texts live in apab.discovery.prompts): "live_now" (live markets: windows
# that started at creation or a past date agree from now on), "outcome_sets" (exactly_one vs
# at_most_one), "shared_5050" (a 50-50 clause shared by every member breaks nothing), "deadlines"
# (compare the cut-off dates of both sides of an implication), "number_lists" (link two lists
# of markets about one number), "one_way" (test each direction on its own), "part_of_whole" (a ranking or a
# territory and a part of it), "who_and_when" (a "who" list against "by when" markets), "after_the_event"
# (something measured after an event implies the event) and "arrow_test" (the verifier tests every
# implication as written and reports each test in the verdict's "arrow_tests"; a "valid" without
# full, passing tests becomes "uncertain") and "cases" (the verifier lists in "cases" every combination
# of outcomes the rules allow and the constraints forbid; see prompts.check_cases).
PROMPT_NOTES = ("live_now", "outcome_sets", "shared_5050", "deadlines", "number_lists", "one_way", "part_of_whole",
                "who_and_when", "after_the_event", "arrow_test", "cases")


def log_level_name(value: object) -> str | None:
    """``value`` as the upper-case name of a level ``logging`` knows (the ``LOG_LEVELS``, and its
    aliases WARN / FATAL / NOTSET), else None."""
    if isinstance(value, str) and value.upper() in logging.getLevelNamesMapping():
        return value.upper()
    return None


class _Section(BaseModel):
    # Errors name the offending key but never quote its value: an API key typed into config.toml
    # by mistake must not be echoed to the terminal, cron mail or journald.
    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)


class GeneralSettings(_Section):
    # Relative paths in a config file are resolved against the file's directory (load_settings).
    data_dir: str = "data"
    db_path: str = "data/apab.db"
    log_level: str = "INFO"  # LOG_LEVELS, any case

    @field_validator("log_level")
    @classmethod
    def _check_log_level(cls, value: str) -> str:
        """Unknown, it would crash every command in the logging setup, with a traceback quoting
        it (it could be an API key typed into the wrong place)."""
        name = log_level_name(value)
        if name is None:
            raise ValueError(f"general.log_level must be one of {', '.join(LOG_LEVELS)}")
        return name


class PolymarketSettings(_Section):
    gamma_url: str = "https://gamma-api.polymarket.com"
    clob_url: str = "https://clob.polymarket.com"
    data_api_url: str = "https://data-api.polymarket.com"
    ws_market_url: str = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
    request_timeout_s: float = 15.0
    max_requests_per_second: float = 5.0  # client-side throttle for REST calls
    ws_max_assets_per_connection: int = 500  # 240 connections for the whole market (measured: 597 at 200 met HTTP 429)
    # Text "PING" keepalive. Every frame (PONG included) renews the freshness of all books on its
    # connection, so on a quiet connection this interval decides whether books stay fresh: it
    # must stay well below strategy.max_book_age_ms (checked in Settings).
    ws_ping_interval_s: float = Field(default=1.0, gt=0)
    ws_pong_timeout_s: float = 30.0  # reconnect when the feed is silent this long
    rest_resync_interval_s: float = 60.0  # full /books resync of subscribed tokens
    # Feed lag (apab.polymarket.ws): a connection whose frames arrive later than this behind their
    # exchange timestamps (clock offset corrected), or whose PONG is this late, is "lagging": its
    # books are not usable until the lag stayed below the limit for feed_lag_recover_s; lagging
    # for feed_lag_recycle_s, it is closed and reopened (fresh snapshots). 0 turns a check off.
    max_feed_lag_ms: float = Field(default=1500.0, ge=0)
    feed_lag_recover_s: float = Field(default=5.0, ge=0)
    feed_lag_recycle_s: float = Field(default=20.0, ge=0)
    # Pacing of those lag reconnects, per process (0: none): after one connection was closed
    # for lag the next lag reconnect waits at least this long, the connection lagging longest first; one
    # that waits stays unusable and is not reconnected at all if it recovers meanwhile. For the case of
    # most connections lagging together (the line or the exchange): see docs/observe_operations.md.
    feed_lag_recycle_min_gap_s: float = Field(default=0.0, ge=0)
    feed_lag_window_s: float = Field(default=3.0, gt=0)  # sliding window of the per-socket lag (max, median)
    clock_offset_interval_s: float = Field(default=600.0, ge=0)  # CLOB server-time samples (0: at start only)
    feed_load_tau_s: float = Field(default=60.0, gt=0)  # time constant of the per-token / per-socket rates
    ws_opens_per_s: float = Field(default=10.0, ge=0)  # connection opens per second (0: unpaced)
    # Set by the coordinator for worker i of K (leave it empty in a config file): [i, K]. The worker opens at
    # ws_opens_per_s / K in time slots of its own (slot i of every K), so that all workers together
    # never open faster than one process does; its reconnect jitter is seeded by i.
    ws_open_slot: list[int] = Field(default_factory=list)  # [] = not a worker
    # The connection budget of one address: 458 connections were the measured ceiling (HTTP 429 above it),
    # 300 held with room to spare. Checked by `apab observe doctor` (check "connections") against the planned
    # number (per process: tokens / ws_max_assets_per_connection, rounded up, summed); nothing is repacked.
    ws_max_connections: int = Field(default=300, ge=1)
    # The exchange refuses connections (HTTP 4xx/5xx to the handshake, apab.polymarket.open_gate): every process
    # stops opening; one try after ws_refusal_wait_s, doubling per refused try up to ws_refusal_wait_max_s;
    # accepted, opening resumes at half the pace, doubling back after each ws_refusal_recover_s without refusal.
    ws_refusal_wait_s: float = Field(default=60.0, ge=1)
    ws_refusal_wait_max_s: float = Field(default=900.0, ge=1)
    ws_refusal_recover_s: float = Field(default=600.0, ge=1)
    # Move the tokens of connections filled below this share of ws_max_assets_per_connection onto
    # others (their books are re-snapshotted meanwhile); 0 = off.
    ws_compact_below: float = Field(default=0.0, ge=0, le=1)
    # Subscribe only the YES token of each market and derive the NO book as its mirror (bid p, size
    # s -> ask 1 - p, size s). Halves the feed; off until verified on the live feed.
    single_token_per_market: bool = False

    @property
    def tokens_per_socket(self) -> int:
        """``ws_max_assets_per_connection`` (the setting that already existed under this name)."""
        return int(self.ws_max_assets_per_connection)

    @model_validator(mode="after")
    def _check_keepalive(self) -> PolymarketSettings:
        if not self.ws_pong_timeout_s > self.ws_ping_interval_s:
            raise ValueError(
                f"polymarket.ws_pong_timeout_s ({self.ws_pong_timeout_s:g} s) must be longer than "
                f"polymarket.ws_ping_interval_s ({self.ws_ping_interval_s:g} s), or every quiet "
                "connection would be dropped between two PINGs"
            )
        return self


class StrategySettings(_Section):
    min_profit_usd: float = 0.02
    min_roi: float = 0.005  # guaranteed profit / cost
    min_edge: float = 0.003  # guaranteed profit per 1 USDC of guaranteed payout
    max_book_age_ms: float = 3000.0
    min_annualized_return: float = 0.15  # for hold-to-resolution baskets
    max_days_to_resolution: float = 90.0
    exclude_ending_within_minutes: float = 60.0
    min_buy_notional_usd: float = 1.0  # marketable BUY orders under ~$1 are rejected by the CLOB
    # Markets that delay taker orders are never traded, whatever this says: no gateway can fill
    # a delayed order yet (OrderGateway.fills_delayed_orders), so the setting has no effect today.
    max_taker_delay_ms: int = 0
    max_price: float = 0.995  # ignore ask levels above this price
    max_levels_per_token: int = 15
    solver_time_limit_s: float = 0.2
    max_states: int = 20_000
    relationship_cooldown_s: float = 2.0  # min time between executions on one relationship


class RiskSettings(_Section):
    # Defaults sized for a ~$50-100 starting bankroll. Raise deliberately as confidence grows.
    max_cost_per_trade_usd: float = 5.0
    max_total_exposure_usd: float = 40.0
    max_open_positions: int = 10
    daily_loss_limit_usd: float = 3.0  # USDC of realised loss per UTC day; finite and > 0
    # Three uses, so raising it loosens all three. While an early exit is held for a member's
    # resolution it caps the legging loss (what filling only some of the legs could lose in a
    # world) of the escape - an exit that beats holding in every world - over the whole hold, and
    # of each recovery plan after it (against what was held before that exit); and an execution
    # whose worst-case loss exceeds it trips the kill switch.
    max_unwind_loss_usd: float = 0.50

    @field_validator("daily_loss_limit_usd")
    @classmethod
    def _check_daily_loss_limit(cls, value: float) -> float:
        """0 (or less) would write the kill switch every UTC day with nothing lost, and NaN would
        disable both daily-loss stops (every comparison with NaN is false)."""
        if not (math.isfinite(value) and value > 0):
            raise ValueError("risk.daily_loss_limit_usd must be a finite number greater than 0 (USDC of "
                             "realised loss per UTC day; reaching it writes the kill switch)")
        return value


class ExecutionSettings(_Section):
    mode: str = "paper"  # the only supported value (see _check_mode)
    leg_submission: Literal["sequential", "batch"] = "sequential"
    paper_latency_ms: float = 250.0
    paper_starting_balance_usd: float = 100.0
    exit_min_profit_usd: float = 0.02  # sell a basket early when it locks in at least this
    position_check_interval_s: float = 30.0
    # True: MERGE/CONVERT baskets are realised at once, as if merged or converted on chain (a
    # what-if simulation). While False, they are gated and held exactly like RESOLUTION baskets
    # (no instant paper profit, lock-up gates apply).
    onchain_settlement: bool = False

    @field_validator("mode")
    @classmethod
    def _check_mode(cls, value: str) -> str:
        """Paper trading is the only mode this release can run."""
        if value != "paper":
            raise ValueError('execution.mode must be "paper": this public release contains no live-trading code.')
        return value


# discovery.profile -> the DiscoverySettings it sets (unless the config file sets them itself).
# "likely_x4" is the protocol measured by the coverage benchmark (benchmarks/coverage/README.md,
# "Haiku x4, likely pairs only": about 80% of the catalog's valid constraints, 464% of a 5-hour window for a
# first pass): the code layer, the title screen asked twice, and the cheap proposer (Haiku, the
# default notes plus the cross-event notes) asked 4 times on every pair group of a LIKELY pair -
# no possible pairs, no stronger "top" tier, no intra-event or similarity groups. Its caps suit a
# long paced run (about 13,500 proposer calls for the first pass): the USD caps are a backstop
# above the whole pass's API-equivalent cost (about $120 + $35 screen), the pacing is done by
# max_calls_per_window (about a third of a 5-hour window of Haiku calls at the measured 0.019-0.027
# points per call), and a run may take the whole pass (candidate_groups_per_run).
# Settings of a profile that define the protocol: a config file may not set them to something else
# under that profile. The others (caps, pacing, batch sizes) are the profile's defaults only.
PROFILE_PROTOCOL = frozenset({
    "title_screen", "screen_runs", "screen_min_strength", "screen_split_pairs", "cross_event_groups",
    "intra_event_groups", "top_groups", "bulk_proposer_model", "proposer_runs", "prompt_notes", "cross_event_notes",
    "skip_taker_delayed", "code_ladders", "code_price_links", "code_number_links", "verify_mode",
    "bulk_proposer_effort"})


class FromSetting(str):
    """A profile value read from another DiscoverySettings field at validation time (the profile
    ``opus_all_x1`` takes its proposer model from ``opus_proposer_model``)."""


# "opus_all_x1": one Opus run on EVERY flagged pair group (likely and
# possible; measured: about 99% of the valid constraints), for a FORK of the run's catalog
# (`apab discover fork`), never the catalog of a running observer. Same notes and code layer as
# likely_x4; the caps suit Opus (the default 250 USD a day stops at about 950 Opus groups).
OPUS_ALL_X1 = "opus_all_x1"
DISCOVERY_PROFILES: dict[str, dict[str, Any]] = {
    "legacy": {},
    "likely_x4": {
        "title_screen": True,
        "screen_runs": 2,
        "screen_min_strength": "likely",
        "screen_split_pairs": True,
        "cross_event_groups": False,
        "intra_event_groups": False,
        "top_groups": 0,
        "bulk_proposer_model": "claude-haiku-5-5",
        "proposer_runs": 4,
        "prompt_notes": ("live_now", "outcome_sets"),
        "cross_event_notes": ("deadlines", "number_lists", "part_of_whole", "who_and_when", "after_the_event"),
        "skip_taker_delayed": True,
        "code_ladders": True,
        "code_price_links": True,
        "code_number_links": True,
        "verify_mode": "on_demand",
        "candidate_groups_per_run": 4000,
        "max_llm_calls_per_run": 20000,
        "max_cost_usd_per_run": 250.0,
        "max_cost_usd_per_day": 250.0,
        "max_parallel_calls": 4,
        "max_calls_per_window": 1500,
        "window_hours": 5.0,
    },
    OPUS_ALL_X1: {
        "title_screen": True,
        "screen_runs": 2,
        "screen_min_strength": "possible",
        "screen_split_pairs": True,
        "cross_event_groups": False,
        "intra_event_groups": False,
        "top_groups": 0,
        "bulk_proposer_model": FromSetting("opus_proposer_model"),
        "bulk_proposer_effort": "high",
        "proposer_runs": 1,
        "prompt_notes": ("live_now", "outcome_sets"),
        "cross_event_notes": ("deadlines", "number_lists", "part_of_whole", "who_and_when", "after_the_event"),
        "skip_taker_delayed": True,
        "code_ladders": True,
        "code_price_links": True,
        "code_number_links": True,
        "verify_mode": "on_demand",
        "candidate_groups_per_run": 4000,
        "max_llm_calls_per_run": 4000,
        "max_cost_usd_per_run": 600.0,
        "max_cost_usd_per_day": 600.0,
        "max_parallel_calls": 4,
        "max_calls_per_window": 350,
        "window_hours": 5.0,
    },
}


def profile_values(d: Any, profile: str) -> dict[str, Any]:
    """The settings ``profile`` sets, with tuples as lists and ``FromSetting`` values read from ``d``."""
    out: dict[str, Any] = {}
    for name, value in DISCOVERY_PROFILES[profile].items():
        if isinstance(value, FromSetting):
            value = getattr(d, str(value))
        out[name] = list(value) if isinstance(value, tuple) else value
    return out


class DiscoverySettings(_Section):
    # The catalog sync's refresh of the relationship members' clarifications: it stops cleanly after
    # this many seconds (HTTP 429 pauses included); the members not asked keep their stored rules, are
    # reported as "budget" and come first at the next sync. 0: no budget.
    clarifications_budget_s: float = Field(default=1200.0, ge=0)
    # The model step (``apab discover llm``, the daily ``llm`` step) refreshes the clarifications of
    # the relationship members first, as the catalog sync does: members whose clarifications were
    # fetched less than this many hours ago (the sync's check times, market_clarification_checks)
    # are not asked again. 0: every member is asked at every run.
    clarifications_fresh_h: float = Field(default=6.0, ge=0)
    llm_backend: Literal["claude_cli", "anthropic_api", "none"] = "claude_cli"
    claude_cli_path: str = "claude"
    # Tiered proposing: the top_groups best-ranked candidate groups of the catalog are proposed by
    # proposer_model, every other group by the cheap bulk_proposer_model; the verifiers
    # (verifier_model) only ever see what a proposer proposed.
    proposer_model: str = "claude-sonnet-5-5"
    verifier_model: str = "claude-opus-5-5"
    proposer_effort: Literal["", "low", "medium", "high", "xhigh", "max"] = "high"
    verifier_effort: Literal["", "low", "medium", "high", "xhigh", "max"] = "high"
    top_groups: int = Field(default=300, ge=0)
    bulk_proposer_model: str = "claude-haiku-5-5"
    bulk_proposer_effort: Literal["", "low", "medium", "high", "xhigh", "max"] = "medium"
    # The proposer of profile "opus_all_x1" (its bulk_proposer_model); default: the Opus id above.
    opus_proposer_model: str = "claude-opus-5-5"
    # No new candidate group (nor title-screen block) is started at or after this UTC time ("HH:MM":
    # that time of the run's UTC day; or "YYYY-MM-DDTHH:MM"): the run ends with stop reason
    # "deadline" and a later run goes on. "" = none. `apab discover llm --until` overrides it.
    stop_at_utc: str = ""
    # Run 2 (a catalog with the Opus pass merged in, `apab discover merge-fork`): the proposer models
    # of the "wide" pass. Their proposer rows never count for a relationship's provenance label, k or
    # n (it keeps the label run 1 gave it); one found by them alone is "llm_wide_only", a panel and
    # verification-sample group of its own. A served snapshot id counts as its model. Empty (run 1):
    # every model counts.
    wide_models: list[str] = Field(default_factory=list)
    # The model step skips the refresh of the relationship members' clarifications at its start
    # (`_refresh_members`; the groups' own refresh before a model sees them stays). For a FORK whose
    # catalog side comes from the run's catalog (`apab discover fork-refresh`): the run's nightly sync
    # checked them. Off: the refresh runs as always.
    skip_members_refresh: bool = False
    num_verifiers: int = 2
    # Spending caps in API-equivalent USD (token counts x list prices, whatever the backend: on a
    # subscription nothing is billed, but this is how much of your usage limits discovery takes).
    # A run starts no new group once the next one could pass a cap. 0 = no cap.
    max_cost_usd_per_run: float = Field(default=10.0, ge=0.0)
    max_cost_usd_per_day: float = Field(default=20.0, ge=0.0)  # per UTC day, all runs together
    max_llm_calls_per_run: int = 400  # backstop; the cost caps normally stop a run first
    candidate_groups_per_run: int = 200
    max_events_per_group: int = 4
    # Liquidity an event needs to anchor a cross-event group (any event can still be a neighbour).
    # 0: small events anchor groups too - small markets are where opportunities are expected.
    min_event_liquidity_usd: float = 0.0
    # The "event plus its most similar events" groups (candidates._cross_groups). Off since the
    # title screen: about $80 for a first pass against about $54 for the whole screen stage, and
    # none of 60 pairs only they show had a cross-event relationship (benchmarks/coverage/README.md).
    cross_event_groups: bool = False
    # Title screen (discovery/screen.py): a cheap model reads one line per event and names the
    # pairs of events that could be logically related; each pair it flags at screen_min_strength
    # or above ("possible" < "likely") becomes a candidate group for the bulk proposer. Events are screened screen_block_size at a time, together with the already screened
    # events whose TF-IDF similarity to one of them is at least screen_min_similarity (0: with
    # every screened event - about 6 times the calls; benchmarks/coverage/README.md).
    title_screen: bool = True
    screen_model: str = "claude-haiku-5-5"
    screen_effort: Literal["", "low", "medium", "high", "xhigh", "max"] = "medium"
    screen_block_size: int = Field(default=30, ge=2, le=200)
    screen_min_similarity: float = Field(default=0.1, ge=0.0, le=1.0)
    screen_min_strength: Literal["likely", "possible"] = "possible"
    # How many times each screening call is asked; the pairs of all replies are added up. One
    # reply misses an occasional pair that another names (points of the reference lost at the
    # screen: 0.0-3.0 with one reply, 0.0-0.4 with two; benchmarks/coverage/README.md) - the
    # second reply costs as much as the first and flags about 12% more pairs. Raising it later
    # asks again only for events that are not screened yet.
    screen_runs: int = Field(default=2, ge=1, le=5)
    # A flagged pair whose two events hold more markets than one group may show (40) is analysed
    # as several groups (candidates.pair_parts: a short event next to every slice of the long one;
    # two long lists matched by market name). False: one group with the first markets of each.
    screen_split_pairs: bool = True
    # Markets that delay taker orders (Market.taker_delay_ms > 0, sports) are never traded, so
    # they are left out of candidate groups (no LLM spend on them).
    skip_taker_delayed: bool = True
    approval_mode: Literal["manual", "auto_negrisk", "auto_all"] = "manual"
    llm_timeout_s: float = 900.0
    # Proposer runs per group, unioned (deduplicated by relationship id): a cheap proposer is
    # noisy run to run, so the bulk tier asks it four times (the point of the cost frontier the
    # operator chose in the coverage benchmark; two runs find 2-10 points less); the top
    # tier's proposer once.
    proposer_runs: int = Field(default=4, ge=1)  # bulk tier (bulk_proposer_model)
    top_proposer_runs: int = Field(default=1, ge=1)  # top tier (proposer_model)
    # Named notes appended to the proposer / verifier system prompts (PROMPT_NOTES). The proposer
    # default is what the benchmark picked (benchmarks/discovery/README.md): "outcome_sets" helps
    # the cheap proposer, "shared_5050" does not (worse on gold_v1, no better on gold_v2).
    prompt_notes: list[str] = Field(default_factory=lambda: ["live_now", "outcome_sets"])
    # Notes the proposer gets on top of prompt_notes for a group that spans events (a screened
    # pair, an old cross-event group). Picked by the coverage audits (benchmarks/coverage/README.md,
    # section 3): on pairs of events they lift the cheap proposer from 74% to 95% of a strong
    # model's constraints and remove its cut-off mistakes; inside one event they change nothing
    # measurable, so they are not in prompt_notes. The catalog-wide tuning of the coverage
    # benchmark added the last three: on 79 held-out pairs of events they lift Haiku x4
    # from 62% to about 90% of the valid constraints.
    cross_event_notes: list[str] = Field(default_factory=lambda: [
        "deadlines", "number_lists", "part_of_whole", "who_and_when", "after_the_event"])
    verifier_notes: list[str] = Field(default_factory=lambda: ["live_now"])
    # "inline": every proposal that passes the deterministic checks is verified right away.
    # "on_demand": it is saved PROPOSED and verified by `apab discover verify` (the ones the
    # observation saw first). Nothing is traded or counted by the study before it is VERIFIED.
    verify_mode: Literal["inline", "on_demand"] = "on_demand"
    # Code ladders: families of markets whose rules differ in one number/date slot (no LLM).
    code_ladders: bool = True
    max_ladder_size: int = Field(default=60, ge=2)  # longer families are split into overlapping chunks
    # Price links (discovery/prices.py, no LLM): crypto price markets written from the fixed
    # Binance-candle rule templates, linked across events (a daily close against the weekly,
    # monthly and yearly "what price will it hit" lists, ...).
    code_price_links: bool = True
    # Number links (discovery/numbers.py, no LLM): bracket lists about one number linked across
    # events (a "(Higher Brackets)" list with the same rules; a family's "above X" markets).
    code_number_links: bool = True
    # Verdict reuse across relationships with an identical normalized template; a share of the
    # reused cases (template_audit_share) is verified for real, and any disagreement stops reuse.
    template_reuse: bool = True
    template_audit_share: float = Field(default=0.05, ge=0.0, le=1.0)
    # The intra-event candidate groups (every open non-negRisk event with >= 2 candidate markets,
    # candidates._intra_groups). The benchmarked protocol (likely_x4) asked pair groups only.
    intra_event_groups: bool = True
    # Proposer calls of a run in flight at once (the runs of a group, and the groups after it when
    # this is larger than proposer_runs); database writes stay in order, so results never depend
    # on which call finishes first.
    max_parallel_calls: int = Field(default=4, ge=1, le=32)
    # Rolling call budget over every LLM call recorded in llm_calls (all processes): at most
    # max_calls_per_window calls in any window_hours; when it is used up the run stops with stop
    # reason "window_budget" and says when the oldest calls leave the window. 0 = off.
    max_calls_per_window: int = Field(default=0, ge=0)
    window_hours: float = Field(default=5.0, gt=0.0)
    # -- verification from the observer's requests (`apab discover verify --from-requests`) --
    # RELATIONSHIPS verified with model calls (not requests; reused verdicts are free) per UTC day
    # and per window_hours; 0 = no cap. The calls also count against max_calls_per_window.
    verify_max_per_day: int = Field(default=40, ge=0)
    verify_max_per_window: int = Field(default=15, ge=0)
    # Each trigger's share of EVERY verify cap (day and window): near requests arrive by the hundred
    # an hour and would take everything; `sample` is the only trigger a validity estimate rests on.
    # A share a trigger cannot use (nothing waiting) flows to the others in the order sample, open,
    # near. Relative weights (normalised).
    verify_share_sample: float = Field(default=0.6, ge=0.0)
    verify_share_open: float = Field(default=0.25, ge=0.0)
    verify_share_near: float = Field(default=0.15, ge=0.0)
    # No longer used (the shares above replaced it); accepted so that older config files load.
    verify_sample_quota_per_day: int = Field(default=20, ge=0)
    # Whether a verdict reached from the observer's requests changes the relationship's status
    # (invalid -> REJECTED etc.). Off: the verdict is recorded in verification_results only, so a
    # verdict never changes what is observed (the panel follows its members whatever is said of them).
    verify_requests_change_status: bool = False
    # Verifier calls per request verification (--from-requests, the nightly `verify` step, `apab
    # discover judge`), in place of num_verifiers: the verifier stops at the first dissent, so a
    # second judge only doubles the cost of "valid".
    verify_requests_num_verifiers: int = Field(default=1, ge=1)
    # -- the nightly judge (`apab daily` step `verify`, docs/daily.md) --
    # Decide-only verdicts on the pending requests of these triggers, in this order of priority
    # ("open": best window peak profit first, then oldest; "sample": round-robin by u); never near.
    nightly_verify: bool = False
    verify_request_triggers: list[Literal["open", "sample"]] = Field(default_factory=lambda: ["open", "sample"])
    verify_night_share_open: float = Field(default=0.7, ge=0.0)  # shares of verify_max_per_night (unused flows on)
    verify_night_share_sample: float = Field(default=0.3, ge=0.0)
    # Relationships judged with model calls per UTC day by the step (every request verification of
    # the day counts, so a second `apab daily` the same day does not double it). The step ignores
    # verify_max_per_day / verify_max_per_window (they cap --from-requests, which counts the step's).
    verify_max_per_night: int = Field(default=150, ge=0)
    verify_max_minutes: float = Field(default=180.0, gt=0.0)  # no new judgement starts after this
    verify_parallel: int = Field(default=4, ge=1, le=32)  # relationships judged at once
    # Judge PROPOSED, VERIFIED, ACTIVE, SUSPENDED and REJECTED relationships alike (decide only);
    # never RETIRED ones or negRisk partitions. False: as --from-requests (PROPOSED and
    # template-suspended only).
    verify_judge_any_status: bool = True
    # After the night's judgements a consistency pass (no model call) looks for conflicts among the
    # stored verdicts: the same implication judged valid in one relationship and wrong_direction in
    # another, or reversed implications both judged valid. True: each side of a conflict judged
    # valid is judged ONCE more (arrow_test note forced on, the other side's finding shown as a
    # claim to check); the stored rows then carry the second verdict (decide only, as always).
    verify_conflict_recheck: bool = False
    # -- the judge on the first window (`apab discover judge-open`, docs/judge_open.md) --
    # Decide-only verdicts on the FRESH open requests within seconds to minutes, by day and night,
    # recorded like the nightly judge's (source_trigger "open_day"). Off: nothing anywhere behaves
    # differently (the watcher / tick only report "off"; the nightly step takes no judging lock).
    judge_open: bool = False
    judge_open_poll_s: float = Field(default=10.0, ge=1.0, le=600.0)  # the watcher's poll
    judge_open_interval_s: float = Field(default=120.0, ge=30.0)  # the tick's StartInterval (fallback mode);
    # also the watcher's wait before the next tick after one that ended on a gate (memory, backend, errors)
    judge_open_max_age_min: float = Field(default=180.0, gt=0.0)  # older open requests are left to the night
    judge_open_parallel: int = Field(default=1, ge=1, le=2)
    judge_open_max_tick_s: float = Field(default=300.0, gt=0.0)  # no new judgement after this; in flight cancelled
    judge_open_max_calls_per_hour: int = Field(default=40, ge=0)  # own calls, rolling
    judge_open_max_calls_per_5h: int = Field(default=120, ge=0)  # own calls, rolling
    # own relationships judged per UTC day; all request judgements of the day (night and day) stay
    # inside verify_max_per_night
    judge_open_max_per_day: int = Field(default=250, ge=0)
    judge_open_min_available_mb: int = Field(default=2048, ge=0)  # memory gate before every judgement
    judge_open_backoff_min: float = Field(default=60.0, gt=0.0)  # usage limit without reset time; doubles to 300
    judge_open_max_attempts: int = Field(default=2, ge=1)  # failed day attempts per relationship, then the night
    judge_open_min_peak_usd: float = Field(default=0.0, ge=0.0)  # 0 = no floor
    # the watcher ends cleanly (between judgements; launchd starts it again) above this resident size,
    # and after this many hours
    judge_open_rss_restart_mb: float = Field(default=400.0, gt=0.0)
    judge_open_max_uptime_h: float = Field(default=12.0, gt=0.0)
    # the in-process watchdog ends a loop that has not beaten for this long; 0 = llm_timeout_s + 120
    judge_open_hang_s: float = Field(default=0.0, ge=0.0)
    # A named protocol (DISCOVERY_PROFILES). "likely_x4" is the measured protocol the operator
    # chose (the coverage benchmark: code layer + title screen + Haiku x4 on the
    # pair groups of LIKELY pairs only); it sets every setting it names that the config file
    # does not set itself. "legacy": the settings as they are, nothing changed.
    profile: Literal["legacy", "likely_x4", "opus_all_x1"] = "legacy"

    @model_validator(mode="after")
    def _apply_profile(self) -> DiscoverySettings:
        """The profile's settings replace the built-in defaults (a config file written by `apab
        init` lists every default explicitly; those are replaced too). A protocol setting
        (PROFILE_PROTOCOL) set to anything else is an error - the profile is the measured
        protocol, "legacy" is the way to change it; any other setting the config file changed
        from its default (the caps and pacing) is kept."""
        for name, value in profile_values(self, self.profile).items():
            current = getattr(self, name)
            if current == value:
                continue
            if current == _field_default(type(self), name):
                object.__setattr__(self, name, value)
            elif name in PROFILE_PROTOCOL:
                raise ValueError(f"discovery.{name} conflicts with discovery.profile = {self.profile!r}, which sets "
                                 "it (the measured protocol); leave it at its default or use profile = \"legacy\"")
        return self

    @field_validator("stop_at_utc")
    @classmethod
    def _check_stop_at(cls, value: str) -> str:
        stop_time_utc(value, datetime.now(UTC))  # raises ValueError for a malformed time
        return value.strip()

    @field_validator("prompt_notes", "verifier_notes", "cross_event_notes")
    @classmethod
    def _check_notes(cls, value: list[str], info: ValidationInfo) -> list[str]:
        """Only known note names, each at most once (a typo must not silently drop a note). The
        error names the positions of unknown entries, never their text (see ``_Section``)."""
        unknown = [str(i) for i, n in enumerate(value) if n not in PROMPT_NOTES]
        if unknown:
            raise ValueError(f"discovery.{info.field_name}: unknown note name at position(s) {', '.join(unknown)} "
                             f"(0-based); allowed: {', '.join(PROMPT_NOTES)}")
        if len(set(value)) != len(value):
            raise ValueError(f"discovery.{info.field_name}: a note is listed more than once")
        return value


def stop_time_utc(value: str, now: datetime) -> datetime | None:
    """The UTC moment of ``discovery.stop_at_utc`` / ``--until`` for a run started at ``now``:
    "HH:MM" is that time of ``now``'s UTC day (never the next day: a session started after it
    must not run into the nightly job), "YYYY-MM-DDTHH:MM" that moment; "" -> None."""
    text = value.strip()
    if not text:
        return None
    try:
        if "T" in text:
            moment = datetime.fromisoformat(text.removesuffix("Z"))
            return moment.replace(tzinfo=UTC) if moment.tzinfo is None else moment.astimezone(UTC)
        hours, minutes = (int(x) for x in text.split(":"))
        return now.astimezone(UTC).replace(hour=hours, minute=minutes, second=0, microsecond=0)
    except ValueError as exc:
        raise ValueError("discovery.stop_at_utc / --until must be HH:MM (UTC) or YYYY-MM-DDTHH:MM") from exc


def _field_default(cls: type[BaseModel], name: str) -> Any:
    info = cls.model_fields[name]
    return info.default_factory() if info.default_factory is not None else info.default  # type: ignore[call-arg]


def discovery_with_profile(d: DiscoverySettings, profile: str) -> DiscoverySettings:
    """``d`` under another ``profile`` (``--profile``): the settings ``d`` changed from their
    defaults - other than those its own profile set - are kept; the new profile sets the rest
    (and refuses a protocol setting that conflicts with it, as in a config file)."""
    own = profile_values(d, d.profile)
    given = {k: v for k, v in d.model_dump().items()
             if k != "profile" and v != _field_default(DiscoverySettings, k) and not (k in own and v == own[k])}
    return DiscoverySettings.model_validate({**given, "profile": profile})


class ControllerSettings(_Section):
    """``[observe.controller]``: the load controller (apab.observe.controller) that sheds whole
    relationships when the observer falls behind and re-adds them slowly, and the REST sweep of
    the ones it shed (apab.observe.sweep)."""

    enabled: bool = True
    period_s: float = Field(default=5.0, gt=0.0)
    # shedding is the last resort (every relationship set aside is observation lost; a few
    # hundred ms of delay loses nothing): the low marks are this machine's NORMAL (loop p95 up to
    # about 250 ms), a shed needs seconds of backlog / wait for 100 of 120 s, take-back is fast
    # high water: a period is LATE when any signal is above its high mark (backlog: its median)
    # the *_lag_ms marks apply to the frames' wait IN THIS PROCESS (receipt to handling,
    # controller.wait_ms): the network's lateness never sheds (it is a lag gap)
    high_lag_ms: float = Field(default=3000.0, gt=0.0)
    high_loop_ms: float = Field(default=1000.0, gt=0.0)
    high_backlog_ms: float = Field(default=3000.0, gt=0.0)
    high_cpu_pct: float = Field(default=85.0, gt=0.0)
    # low water: every known signal below its mark = recovering
    low_lag_ms: float = Field(default=1000.0, gt=0.0)
    low_loop_ms: float = Field(default=300.0, gt=0.0)
    low_backlog_ms: float = Field(default=1000.0, gt=0.0)
    low_cpu_pct: float = Field(default=70.0, gt=0.0)
    # overloaded = the last confirm_periods periods late (a signal above its high mark) AND at
    # least shed_late_periods of the last shed_window_periods: one stall, or a backlog that
    # clears within seconds, is not load
    confirm_periods: int = Field(default=2, ge=1)
    # the loop thread's CPU above high_cpu_pct makes a period late only with shed_on_cpu.
    # It is not lateness: a busy worker that keeps up is not behind (when it cannot
    # keep up the backlog shows it within seconds); its low mark still keeps re-adds back
    shed_on_cpu: bool = False
    shed_late_periods: int = Field(default=20, ge=1)
    shed_window_periods: int = Field(default=24, ge=1)
    # one shed, then watch: for settle_s after a shed no period counts as late (its effect, and
    # the lateness its own work on the loop caused, are not load); an emergency is exempt
    settle_s: float = Field(default=30.0, ge=0.0)
    # emergency: frame wait above emergency_lag_ms (0 = polymarket.max_feed_lag_ms) or backlog above
    # emergency_backlog_ms, for emergency_s: first emergency_step of the non-panel load is shed,
    # then, if it lasts another emergency_s, everything but the core panel (1.0: at once). The
    # wait's emergency mark is not max_feed_lag_ms by default (1.5 s, below high_lag_ms):
    # the reconnect burst after an outage reaches seconds, an emergency needs 15 s for 2 minutes
    emergency_lag_ms: float = Field(default=15000.0, ge=0.0)
    emergency_backlog_ms: float = Field(default=15000.0, gt=0.0)
    emergency_s: float = Field(default=120.0, ge=0.0)
    emergency_step: float = Field(default=0.5, gt=0.0, le=1.0)
    # a shed step removes shed_step of the load, and at most that share (x shed_step_rels) of the
    # sheddable relationships; each further step of the same episode x shed_step_growth up to
    # shed_step_max (the dry run's 15%-of-load step removed 35-43% of the relationships)
    shed_step: float = Field(default=0.10, gt=0.0, le=1.0)
    shed_step_max: float = Field(default=0.30, gt=0.0, le=1.0)
    shed_step_growth: float = Field(default=1.5, ge=1.0)
    shed_step_rels: float = Field(default=1.0, ge=0.0)  # 0: no cap by count
    # a re-add step adds readd_step of the load, x readd_step_growth after every step that passed
    # its probation, up to readd_step_max; a failed one (undone) halves it
    readd_step: float = Field(default=0.25, gt=0.0, le=1.0)
    readd_step_max: float = Field(default=1.0, gt=0.0, le=1.0)
    readd_step_growth: float = Field(default=2.0, ge=1.0)
    readd_after_s: float = Field(default=60.0, gt=0.0)  # quiet this long before a re-add step
    # quiet = at least this share of the periods KEEPING UP (every signal below its low mark); a
    # late period counts against the share (quiet_resets_on_spike: it empties the
    # stretch); a sustained overload (level overloaded / emergency) always empties it
    readd_quiet_share: float = Field(default=0.8, gt=0.0, le=1.0)
    quiet_resets_on_spike: bool = False
    # the backlog signal decided on: the time-weighted median of samples taken this often between
    # two periods (signals.backlog_p50_ms); 0 = the age at the period's tick only
    backlog_sample_s: float = Field(default=0.5, ge=0.0)
    # no decision while a process-wide gap (sleep, feed_down of every socket, startup, lag of every
    # socket) is open, nor this long after it closed: catching up after a pause is not load
    grace_after_gap_s: float = Field(default=300.0, ge=0.0)
    readd_after_max_s: float = Field(default=300.0, gt=0.0)  # back-off ceiling after failed re-adds
    # overload this soon after a re-add undoes it; longer than it takes to reach overloaded
    # (shed_late_periods x period_s = 100 s), else a failed re-add is never seen as one
    probation_s: float = Field(default=180.0, ge=0.0)
    min_tracked_s: float = Field(default=600.0, ge=0.0)  # a re-added relationship stays (except emergency)
    min_shed_s: float = Field(default=60.0, ge=0.0)  # a shed relationship stays out
    max_tracked_tokens: int = Field(default=0, ge=0)  # manual cap (tests, first days); 0 = none
    gap_std_floor: float = Field(default=0.005, gt=0.0)  # floor of a relationship's gap movement
    # value bonuses (added to closeness x log1p(size USD))
    bonus_opus_only: float = Field(default=1.0, ge=0.0)
    bonus_verify_pending: float = Field(default=2.0, ge=0.0)
    bonus_ending_48h: float = Field(default=1.0, ge=0.0)
    bonus_virtual_position: float = Field(default=2.0, ge=0.0)
    # the sweep of shed relationships (public POST /books)
    sweep_requests_per_s: float = Field(default=2.0, gt=0.0)
    sweep_batch_tokens: int = Field(default=50, ge=1)
    promote_gap: float = 0.03

    @model_validator(mode="after")
    def _check_marks(self) -> ControllerSettings:
        for name in ("lag_ms", "loop_ms", "backlog_ms", "cpu_pct"):
            if not getattr(self, f"low_{name}") < getattr(self, f"high_{name}"):
                raise ValueError(f"observe.controller.low_{name} must be below observe.controller.high_{name}")
        if self.readd_after_max_s < self.readd_after_s:
            raise ValueError("observe.controller.readd_after_max_s must be at least readd_after_s")
        for low, high in (("shed_late_periods", "shed_window_periods"), ("shed_step", "shed_step_max"),
                          ("readd_step", "readd_step_max")):
            if getattr(self, low) > getattr(self, high):
                raise ValueError(f"observe.controller.{low} must be at most {high}")
        return self


class ObserveSettings(_Section):
    """``apab observe``: record every opportunity without trading (see README, observation study)."""

    # Which relationships to observe. Observing never requires approving them for trading. The
    # study counts only windows of relationships verified or active now; proposed ones are observed
    # provisionally, so `apab discover verify` knows which to verify first.
    statuses: list[Literal["proposed", "verified", "active"]] = Field(
        default_factory=lambda: ["proposed", "verified", "active"])
    kinds: list[str] = Field(default_factory=list)  # empty = every kind
    # Member-market budget of the observed universe, split into strata: the most liquid negRisk
    # partitions (top_share of it), then a restart-stable pseudo-random sample of the others whose
    # event liquidity is at least sample_min_event_liquidity_usd. Other kinds are always added.
    max_markets: int = Field(default=8000, gt=0)
    top_share: float = Field(default=0.6, ge=0.0, le=1.0)
    sample_min_event_liquidity_usd: float = Field(default=100.0, ge=0.0)
    max_days_to_resolution: float = Field(default=0.0, ge=0.0)  # 0 = no limit
    market_info_ttl_h: float = Field(default=24.0, gt=0.0)  # CLOB market-info cache lifetime
    # A relationship has an opportunity when a basket of at most probe_budget_usd guarantees a
    # profit (after fees, at limit prices); ladder_usd sizes it at several budgets.
    probe_budget_usd: float = Field(default=1000.0, gt=0.0)
    ladder_usd: list[float] = Field(default_factory=lambda: [10.0, 25.0, 50.0, 100.0, 250.0, 1000.0, 5000.0])
    ladder_interval_s: float = Field(default=30.0, gt=0.0)
    sample_interval_s: float = Field(default=1.0, gt=0.0)
    # Virtual positions: a basket "bought" at each new opportunity (no money, no capital limit)
    # whose sell-back value is tracked until its markets resolve.
    vp_budget_usd: float = Field(default=100.0, gt=0.0)
    vp_max_days: float = Field(default=30.0, gt=0.0)
    vp_max_open: int = Field(default=5000, ge=0)
    # observe.db's size guard: past this the least valuable detail stops first (telemetry, ladders,
    # marks; samples 3 % above), each tier covered by a detail_dropped gap; windows go on. In normal
    # operation the detail roll-off keeps the database below it.
    max_db_gb: float = Field(default=5.0, gt=0.0)
    # The detail roll-off (apab.observe.detail, the daily job's `detail` / `rolloff` steps): detail rows
    # (samples, ladders, marks, hourly landscape, daily traits, telemetry) of UTC days that ended more
    # than this many days ago go to files beside the raw archive, are shipped and verified with it,
    # and only then deleted from observe.db. 0: every closed UTC day (a test run shorter than two days
    # that must show the roll-off; a long run keeps 2: one missed night still leaves a day of margin).
    db_detail_keep_days: float = Field(default=2.0, ge=0.0)
    # Raw-feed archive: every WebSocket frame and REST book snapshot, zstd-compressed, one file per
    # UTC hour, so the whole observation can be replayed later. archive_dir may be on another drive
    # (e.g. /mnt/e/archive-share under WSL2); empty = <data_dir>/archive. Archiving stops (observing
    # goes on) above archive_max_gb or when the drive has less than archive_min_free_gb free; with
    # the disk guard (apab.observe.archive_guard) it prunes shipped files first, then pauses and
    # resumes by itself once free space is above archive_min_free_gb + archive_resume_margin_gb.
    archive: bool = False
    archive_dir: str = ""
    # What the raw archive records: "panel" (the default) only the frames and REST
    # snapshots of the core panel's tokens (about 1.7 GB a day per 1,000 tokens at the market
    # activity of a live test), "all" every subscribed token's (over 100 GB a day for the whole market).
    archive_scope: Literal["panel", "all"] = "panel"
    archive_zstd_level: int = Field(default=9, ge=1, le=19)
    archive_max_gb: float = Field(default=250.0, gt=0.0)
    archive_min_free_gb: float = Field(default=5.0, ge=0.0)
    # Shipping (`apab archive ship`) copies closed files to another machine; files with a receipt
    # older than archive_keep_days are deleted locally (`apab archive prune`, and the guard).
    archive_keep_days: float = Field(default=3.0, ge=0.0)
    archive_resume_margin_gb: float = Field(default=2.0, ge=0.0)
    # Last resort of the guard: delete the oldest files that were never shipped (raw data lost).
    archive_drop_unshipped: bool = False
    archive_ship_to: str = ""  # default destination of `apab archive ship` (a directory or user@host:/path)
    # -- panel and coverage --
    # The core panel (apab.observe.panel): stratum -> inclusion probability, keys
    # "shape|provenance|tier" with globs ("pair|*|*", "*|import:*|*" = 1.0 for a census) and
    # "default"; the first matching key in this order wins (an exact key first). Empty: no panel
    # (the top / sample / ai selection). `apab panel plan --budget-tokens N` proposes rates.
    panel_rates: dict[str, float] = Field(default_factory=dict)
    panel_seed: str = "apab-panel-v1"  # changing it re-draws the panel (refused once one is recorded)
    coverage_blip_s: float = Field(default=5.0, ge=0.0)  # a shorter interruption does not end a coverage interval

    @field_validator("panel_rates")
    @classmethod
    def _check_panel_rates(cls, value: dict[str, float]) -> dict[str, float]:
        from apab.observe.panel import PanelRates  # noqa: PLC0415 - validated with the panel's own rules

        PanelRates(value)
        return value
    # -- recording (gaps, windows) --
    # Distance to profit (apab.observe.gap) of every relationship at every evaluation: the landscape
    # records time below each threshold (per 1 USDC of payout); the solver runs only when the gap is
    # below gap_skip_threshold (0 is the tightest value that never hides a plan; larger runs it more).
    gap_thresholds: list[float] = Field(default_factory=lambda: [0.0, 0.005, 0.01, 0.02, 0.05])
    gap_skip_threshold: float = Field(default=0.0, ge=0.0)
    # How the gap of the "lp" shape (large relationships with no closed form) is solved: "simplex"
    # (a warm-started simplex kept per relationship, apab.observe.gap.WarmLP) or "highs" (scipy's
    # HiGHS from scratch at every evaluation, about 10x the cost). Same optimum; the value may
    # differ in the last bits (sums in another order), an optimal basket among ties may differ.
    gap_lp: Literal["simplex", "highs"] = "simplex"
    landscape_flush_s: float = Field(default=300.0, gt=0.0)  # checkpoint of the landscape rows in progress
    # A relationship evaluated less than this long ago is evaluated again once the interval has
    # passed (never dropped: the newest state is always evaluated). 0: coalescing per evaluation
    # pass only. The time resolution in force is recorded per minute in obs_eval_timing.
    eval_min_interval_ms: float = Field(default=0.0, ge=0.0)
    # The evaluation pass holds the event loop for at most this much evaluation, then lets the
    # feed run once (apab.observe.eval_sched); it evaluates oldest first. 0: yield after every
    # relationship (without slicing, a 1 s stall took seconds to clear at worker size).
    eval_slice_ms: float = Field(default=2.0, ge=0.0)
    # The order-book store and frame decoding (docs/core_build.md): "rust" the compiled core
    # (apab_core; the start fails when it does not import), "python" the pure-Python store, "auto"
    # the core when it imports, else Python (one log line says so). Every recorded value is the
    # same either way (tests/test_core_parity.py).
    core: Literal["python", "rust", "auto"] = "auto"
    # The feed's sockets (docs/core_build.md): "python" the websockets library on the event
    # loop (the default), "rust" the compiled core's connection actors
    # (TLS, protocol, read and receipt stamp off the interpreter lock; needs observe.core to
    # resolve to the core and no proxy for the feed's URL, else the start fails saying why),
    # "auto" the core's when that holds, else Python's (one log line says why).
    core_sockets: Literal["python", "rust", "auto"] = "python"
    # The core's I/O threads per process (with core_sockets "rust" / "auto").
    core_io_threads: int = Field(default=1, ge=1, le=4)
    # The evaluation's cost reading (docs/core_build.md): "python" the gap function's Python
    # code (the default), "rust" the compiled core (the per-member memo,
    # the book reads and the partition / chain optima in one call per evaluation: every value the
    # same double; needs observe.core to resolve to the core 0.3.0 or later, else the start fails),
    # "auto" the core's when that holds, else Python's (one log line says why).
    core_eval: Literal["python", "rust", "auto"] = "python"
    # A relationship whose last evaluation read only the top of its books (gap at or above
    # gap_skip_threshold, no window, no virtual position) is not evaluated again for a book change
    # below the top of the book: its result cannot change (Observer.skip; counted per minute as
    # obs_eval_timing.skips). False: every book change is evaluated (the same records).
    eval_on_top_change_only: bool = True
    window_resume_s: float = Field(default=5.0, ge=0.0)  # a window whose books become unusable is suspended this long
    # An open window's running state (last_seen_ms, observations, the time-weighted profit, a
    # peak) is written with the window's next event (opening, close, suspension, resume, a sample or
    # ladder of it, a delay resolved), at each coverage checkpoint and for all open windows every
    # window_checkpoint_s seconds, instead of rewriting the row at every flush (each second). A run
    # that stops cleanly leaves the same rows; after a crash a window's row is at most this old.
    # A value above 60 acts as 60 (the coverage checkpoint's period).
    # 0.0 = off: every flush (docs/observe_operations.md, "The open windows' rows").
    window_checkpoint_s: float = Field(default=0.0, ge=0.0)
    # Re-solving a standing window less often: an open, unsuspended window older than
    # window_resolve_min_age_s whose last plan solve is less than min(window_resolve_fraction x its
    # age, window_resolve_max_s) old is not re-solved by an evaluation whose gap still allows a plan
    # AND whose last plan is still feasible on the current books (then the solver would find a plan
    # too: openings and closes stay as they are; only the plan's values between two solves are the
    # last solve's). 0.0 = off: every evaluation solves (docs/observe_operations.md, "Re-solving
    # standing windows").
    window_resolve_fraction: float = Field(default=0.0, ge=0.0, lt=1.0)
    window_resolve_max_s: float = Field(default=300.0, ge=0.0)
    window_resolve_min_age_s: float = Field(default=5.0, ge=0.0)
    # HiGHS' threads in the observer's processes (the plan solver, gap_lp = "highs"): 0 = HiGHS'
    # own choice (today: its scheduler adds worker threads, about +55% CPU per solve: threads.other),
    # 1 = one thread (identical plans and digests by test, not by HiGHS' documentation; run
    # tests/test_solver_threads_parity.py on the machine first: docs/observe_operations.md)
    solver_threads: Literal[0, 1] = 0
    # A slow fruitless probe is not repeated at once: for a relationship without an open or
    # suspended window whose last three probe solves in a row found no plan, the next probe solve
    # waits min((d - probe_backoff_free_ms) / probe_backoff_fraction, probe_backoff_max_s) after
    # the last one, d the smallest of those three costs (ms); meanwhile its evaluations run the gap
    # function only (not counted as clear). The wait ends at once when the gap gets better than at
    # those three probes (probe_backoff_guard); an opening without such a gap movement can be
    # seen up to the wait late, or not at all when it ends inside the wait.
    # 0.0 = off: every evaluation the gap lets through solves (docs/observe_operations.md).
    probe_backoff_fraction: float = Field(default=0.0, ge=0.0, lt=1.0)
    probe_backoff_free_ms: float = Field(default=20.0, ge=0.0)
    probe_backoff_max_s: float = Field(default=30.0, ge=0.0)
    # the wait ends at once when the gap got better than at each of the three fruitless probes:
    # "value" (its value below their smallest by the gap's margin), "value_size" (or its size above
    # their largest by probe_backoff_size_margin), "none" (no guard: measurement only)
    probe_backoff_guard: Literal["none", "value", "value_size"] = "value_size"
    probe_backoff_size_margin: float = Field(default=0.1, ge=0.0)
    # An open window's periodic size ladder is due every max(ladder_interval_s, fraction x its
    # age), at most window_resolve_max_s; the ladders at the opening and at the delays are as
    # always. 0.0 = off: every ladder_interval_s (fewer obs_ladders rows for old windows with it on).
    window_ladder_fraction: float = Field(default=0.0, ge=0.0, lt=1.0)
    # periodic size ladders taken in one tick at most (later ones wait, ladders_deferred): with
    # large models one ladder is 5 to 6 solves; 4 (today) can hold the loop over a second, 1 spreads them.
    ladders_per_tick: int = Field(default=4, ge=1)
    reconnect_settle_s: float = Field(default=10.0, ge=0.0)  # "opened after reconnect" within this of a (re)snapshot
    # -- operations (status file, logs, stop, supervisor; docs/observe_operations.md) --
    status_every_s: float = Field(default=5.0, gt=0.0)  # <data_dir>/observe/status.json is rewritten this often
    debug_memory_every_s: float = Field(default=0.0, ge=0.0)  # >0: log memory by structure this often (memlog.py)
    # the stall recorder (apab.observe.stall): the event loop not turning this long logs one
    # loop_stall event naming the job, the frames and the garbage collections in it (0: off)
    stall_log_ms: float = Field(default=250.0, ge=0.0)
    # the stall rule: an event loop that did not turn for this long records a `stall` gap over the
    # span and ends every coverage interval of the process at its start (0: polymarket.max_feed_lag_ms,
    # the wait after which a book is not trusted; both 0: no stall gaps).
    stall_gap_ms: float = Field(default=0.0, ge=0.0)
    # once the start-up has ended: one full garbage collection, gc.freeze() and no more automatic
    # full collections (each walked the whole long-lived heap on the event loop: 0.7-1 s at worker
    # size); then a deliberate full collection of what is not frozen every gc_full_every_h (0: never)
    gc_freeze: bool = True
    gc_full_every_h: float = Field(default=24.0, ge=0.0)
    log_keep_days: int = Field(default=14, ge=1)  # daily JSON log files in <data_dir>/observe/logs kept this long
    log_max_mb: float = Field(default=500.0, gt=0.0)  # ...and at most this much in total (oldest deleted first)
    stop_timeout_s: float = Field(default=30.0, gt=0.0)  # a stop (SIGTERM / Ctrl-C) ends the process within this
    hang_timeout_s: float = Field(default=120.0, gt=0.0)  # the supervisor restarts a child whose heartbeat is older
    # -- worker processes (apab.observe.workers; docs/observe_operations.md "Worker processes") --
    # 1 = one process (the observer as it always was). K >= 2: a coordinator process starts K worker
    # processes, each following the relationships of whole connected components of the token graph.
    workers: int = Field(default=1, ge=1, le=32)
    worker_stagger_s: float = Field(default=5.0, ge=0.0)  # worker i starts i x this after the first (feed opening)
    # The reload hold: a real `apab daily` with sync / code / llm writes <data_dir>/observe/reload_hold.json
    # for at most this long (removed at its end); meanwhile the coordinator keeps its universe, and one
    # reload after the job takes everything it changed (workers restarted at most once). 0 = no hold.
    reload_hold_max_s: float = Field(default=28800.0, ge=0.0)
    # Memory safety net (weeks unattended): a worker whose resident memory stays above
    # worker_rss_restart_mb for three heartbeats in a row is restarted cleanly by the coordinator (one
    # at a time, at most every worker_rss_restart_min_s); the same for the one process (or the
    # coordinator) through the supervisor with rss_restart_mb. 0 = off. Reads memory only.
    worker_rss_restart_mb: float = Field(default=0.0, ge=0.0)
    worker_rss_restart_min_s: float = Field(default=3600.0, ge=0.0)
    rss_restart_mb: float = Field(default=0.0, ge=0.0)
    # -- verification requests and ground truth (apab.observe.verify_requests, apab.observe.truth) --
    # The observer writes verification requests (it never calls a model): a per-provenance-group sample of the
    # core panel at universe load, a relationship's gap first within verify_near_gap of profit, a
    # window opening. One per relationship and trigger (and definition). Ground truth is recorded
    # whenever a member market resolves.
    verify_requests: bool = True
    # The verification sample is a Poisson sample of the core panel per provenance group: a panel
    # key is drawn iff u(verify_seed, key) < q_group, q_group fixed (in observe.db) when the group is
    # first seen at the rate that gives this many expected keys then (at most 1). 0 = no sample.
    verify_sample_per_group: int = Field(default=40, ge=0)
    verify_near_gap: float = Field(default=0.02, ge=0.0)
    verify_seed: str = "apab-verify-v1"  # hash seed of the sample draw (changing it re-draws new requests)
    # -- load controller and sweep -- ([observe.controller])
    controller: ControllerSettings = Field(default_factory=ControllerSettings)

    @field_validator("gap_thresholds")
    @classmethod
    def _check_gap_thresholds(cls, value: list[float]) -> list[float]:
        if not value or any(not math.isfinite(v) for v in value):
            raise ValueError("observe.gap_thresholds must be a non-empty list of finite numbers")
        return sorted(set(float(v) for v in value))

    @field_validator("ladder_usd")
    @classmethod
    def _check_ladder(cls, value: list[float]) -> list[float]:
        if not value or any(not (math.isfinite(v) and v > 0) for v in value):
            raise ValueError("observe.ladder_usd must be a non-empty list of budgets > 0 (USDC)")
        return sorted(set(float(v) for v in value))


class Settings(_Section):
    general: GeneralSettings = Field(default_factory=GeneralSettings)
    polymarket: PolymarketSettings = Field(default_factory=PolymarketSettings)
    strategy: StrategySettings = Field(default_factory=StrategySettings)
    risk: RiskSettings = Field(default_factory=RiskSettings)
    execution: ExecutionSettings = Field(default_factory=ExecutionSettings)
    discovery: DiscoverySettings = Field(default_factory=DiscoverySettings)
    observe: ObserveSettings = Field(default_factory=ObserveSettings)

    @model_validator(mode="after")
    def _check_book_freshness(self) -> Settings:
        """A quiet WebSocket connection proves its books fresh only with each PING/PONG, so a
        keepalive slower than ``max_book_age_ms`` makes them count as stale between PONGs."""
        ping_s = self.polymarket.ws_ping_interval_s
        if not ping_s * 1000.0 < self.strategy.max_book_age_ms:
            raise ValueError(
                f"polymarket.ws_ping_interval_s ({ping_s:g} s) must be shorter than "
                f"strategy.max_book_age_ms ({self.strategy.max_book_age_ms:g} ms): books on a quiet "
                "WebSocket connection are only confirmed fresh by each PING/PONG, so a slower keepalive "
                "makes them count as stale between PONGs. Lower ws_ping_interval_s (default 1.0; keep "
                "it well below max_book_age_ms) or raise max_book_age_ms."
            )
        return self

    @property
    def data_path(self) -> Path:
        return Path(self.general.data_dir)

    @property
    def kill_switch_path(self) -> Path:
        return self.data_path / KILL_SWITCH_FILENAME

    def kill_switch_active(self) -> bool:
        return self.kill_switch_path.exists()


def _anchored(value: str, base: Path) -> str:
    path = Path(value).expanduser()
    return str(path if path.is_absolute() else base / path)


def _anchor_data_paths(settings: Settings, base: Path) -> Settings:
    """Resolve a relative ``general.data_dir`` / ``general.db_path`` against ``base`` (the config
    file's directory), so the database, kill switch, journal and lock file do not depend on the
    directory a command was started from (cron, a service). Absolute paths and ``:memory:`` are
    kept."""
    general = settings.general
    general.data_dir = _anchored(general.data_dir, base)
    if general.db_path != ":memory:":
        general.db_path = _anchored(general.db_path, base)
    if settings.observe.archive_dir:
        settings.observe.archive_dir = _anchored(settings.observe.archive_dir, base)
    return settings


def load_settings(path: str | os.PathLike[str] | None = None) -> Settings:
    """Load settings from ``path`` (or $APAB_CONFIG, or ./config.toml if present).

    Relative ``general.data_dir`` and ``general.db_path`` in the file are resolved against the
    directory of the file's path as given (a symlinked config.toml keeps its data next to the
    link), and ``~`` is expanded. Without a config file the built-in defaults stay relative to the
    current directory."""
    candidate = path or os.environ.get("APAB_CONFIG") or "config.toml"
    p = Path(candidate)
    if p.exists():
        with p.open("rb") as fh:
            raw = tomllib.load(fh)
        return _anchor_data_paths(Settings.model_validate(raw), p.absolute().parent)
    if path is not None:
        raise FileNotFoundError(f"config file not found: {p}")
    return Settings()
