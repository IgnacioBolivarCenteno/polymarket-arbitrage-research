"""LLM relationship discovery: propose -> deterministic checks -> N adversarial verifiers.

For each candidate group (``apab.discovery.candidates``) the tier's proposer is called
``proposer_runs`` (bulk tier) / ``top_proposer_runs`` (top tier) times with one prompt; each
reply holds zero or more relationships over the group's markets (by refs ``M1..Mn``), and the
replies are unioned: a proposal whose relationship id an earlier one of the group already had is
dropped. Each proposal is mapped back to condition ids and checked deterministically
(``check_relationship``); proposals with problems are saved REJECTED without spending verifier
calls. With ``verify_mode == "inline"`` the rest are verified right away; with "on_demand" (the
default) they are saved PROPOSED - checks, fingerprints, proposer and risk notes recorded, no
verifier call - and ``apab discover verify`` (``apab.discovery.verify``) verifies them later, the
ones the observation saw first. Verifying means ``num_verifiers`` independent verifier calls; only
if every verifier answers "valid" (with more than low confidence and no counterexample) does the
relationship become VERIFIED. The system texts carry the notes ``prompt_notes`` (proposer) /
``verifier_notes`` (verifiers) name (``prompts.proposer_system`` / ``verifier_system``); with
"live_now" the user message starts with the current time. With ``discovery.code_ladders`` a
run starts (after the rules check) with the code ladders (``apab.discovery.ladders``: families
of markets identical up to one threshold or deadline, no LLM call), saved PROPOSED in either
verify_mode and verified on demand like any proposal; a code ladder and an LLM proposal of the
same chain share one id, so whichever comes second is a duplicate.

Verdict templates (``discovery.template_reuse``, ``apab.discovery.templates``): a complete
automated verifier outcome ("valid": all ``num_verifiers`` accepted; "invalid": any dissent) is
stored under the relationship's template key; a later relationship with the same key takes that
verdict without verifier calls - "invalid" -> REJECTED, "valid" -> VERIFIED, never ACTIVE by
auto_all (``TEMPLATE_OF`` records the source) - except a deterministic share
(``template_audit_share``) that is verified for real and compared. A real verification that
disagrees with a template marks it in conflict (never reused again) and suspends every
VERIFIED / ACTIVE relationship that inherited it (``suspend_template_inheritors``). Nothing else -
no deterministic-check rejection, no person's decision - writes a template. With ``approval_mode == "auto_all"`` it
becomes ACTIVE only when every verifier is highly confident and suggests no weaker constraint,
it touches no negRisk event without covering all of the event's open markets, and the date-ladder
check could judge it; otherwise it stays VERIFIED for a human to approve
(``auto_activation_blockers``).

Every saved relationship records what it was checked against: the rules fingerprint of each
member (``RULES_FINGERPRINTS``: question, rules, resolution source, end date, event description
and the clarifications Polymarket published, ``Market.clarifications``)
and the market set of every negRisk event it has members of (``NEGRISK_EVENT_MARKETS``).
``check_rules_changes`` suspends relationships whose markets' rules or negRisk events' market
sets changed since (a question added to a negRisk event can be an outcome the relationship does
not cover), that now fail the negRisk exhaustiveness check, or that were verified before any of
this was recorded; ``rules_changes`` says what it would suspend without writing anything. A
proposal that matches an existing relationship whose rules or event markets changed, or that was
suspended that way, is verified again and updated in place instead of being skipped as a
duplicate - unless a person suspended or rejected it. So that such a proposal comes at all, a
discovery run analyses the candidate group of every relationship suspended that way once more,
even when the group itself did not change.

Tiers: a run analyses the best unseen candidate groups, best first. A group among the
``top_groups`` best-ranked groups of the whole catalog (seen or not) is proposed by
``proposer_model`` / ``proposer_effort``, any other by ``bulk_proposer_model`` /
``bulk_proposer_effort`` - same prompt, schema and checks; the verifiers are the same for both.
Each relationship records the tier and the model that proposed it (``PROPOSER_TIER``,
``PROPOSER_MODEL``), and llm_calls.purpose says "propose:top", "propose:bulk" or "verify".

Every LLM call is recorded with ``db.record_llm_call``, with its API-equivalent cost (tokens x
``llm.MODEL_PRICES``, for every backend: on a subscription nothing is billed, but the cost is
how much of the usage limits discovery takes). Before a group starts, its cost is estimated
(``estimate_group_cost``: from the recent groups of its tier, or a conservative constant, for
its proposer runs and - inline only - its verifier calls) and the run stops when the run's cost or the UTC day's (all runs) plus the estimate would pass
``max_cost_usd_per_run`` / ``max_cost_usd_per_day`` (0 = no cap); a call is not made once a cap
is reached, so a cap is passed by at most one call. ``report.cost_cap`` names the cap that
stopped the run. ``max_llm_calls_per_run`` is a hard budget too; ``UsageLimitReached`` stops the
run gracefully; any other backend failure is recorded, turned into an ``LLMError`` and fails
only its group. ``max_calls_per_window`` (a rolling budget over llm_calls, all processes) stops
a run with ``STOP_WINDOW`` and a resume time; every stop names its ``report.stop_reason``.

Provenance (``Database.add_provenance``, table relationship_provenance): every analysis of a
group by a proposer is one proposer event (runs asked, runs that replied, their call ids), and
every run that proposed a relationship is recorded - duplicates across runs are counted, so a
relationship is "proposed by k of n" exactly - also when the relationship is already stored (a
code-layer relationship an LLM proposes again keeps both finders; ``relationships.source`` stays
the first finder). The runs of a group, and with ``max_parallel_calls`` above the runs the next
groups, are asked at once; their replies are processed in group and run order, so nothing saved
depends on which call finishes first. A group whose members all sat, with unchanged rules, in one
group the same proposer analysed before was asked already: it is marked "seen: subset" without a
call (never a group ``_reopen_suspended_groups`` queued again).

A group is marked seen only when every proposer run succeeded and every
proposal from them was fully processed, so interrupted groups are retried by a later run (already-saved proposals are skipped as
duplicates) - except that a group whose replies keep using up their work budget is marked seen
after ``BUDGET_ATTEMPTS`` such replies. An unexpected exception while one proposal or one group
is processed (a bug, a database error) never ends the run: it is logged and counted in
``report.errors`` and ``report.groups_failed``, and the group stays unseen, so the next run asks
it again (``FAILED_RUNS_KV`` counts the runs in a row it failed; the summary lists them).
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import re
import time
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, date, datetime, timedelta
from typing import Any

from apab.config import DiscoverySettings, Settings, stop_time_utc
from apab.discovery.candidates import (
    KIND_INTRA,
    TIER_BULK,
    TIER_TOP,
    CandidateGroup,
    group_key,
    load_events,
    rules_fingerprint,
    tiered_candidate_groups,
)
from apab.discovery.catalog import ClarificationSource, refresh_clarifications
from apab.discovery.llm import LLMBackend, LLMError, LLMResult, UsageLimitReached, _price_key, estimate_cost
from apab.discovery.negrisk import v2_partition_complete
from apab.discovery.prompts import (
    PROPOSAL_SCHEMA,
    VERDICT_SCHEMA,
    build_proposer_prompt,
    build_verifier_prompt,
    check_verdict,
    market_refs,
    prompt_time,
    proposer_system,
    verdict_schema,
    verifier_system,
)
from apab.discovery.screen import (
    FALLBACK_SCREEN_TOKENS,
    LIKELY,
    SCREEN,
    SCREEN_SCHEMA,
    SCREEN_SYSTEM,
    ScreenCall,
    build_screen_prompt,
    parse_screen_reply,
    plan_screening,
)
from apab.discovery.templates import audit_selected, bump_counter, template_key
from apab.logic.dsl import (
    DSLError,
    parse_constraint,
    strip_comment,
    to_text,
    validate_aliases,
    validate_constraints,
    variables,
)
from apab.logic.states import (
    DEFAULT_MAX_STATES,
    WORK_PER_STATE,
    StateSpace,
    StateSpaceError,
    TooManyStates,
    WorkBudget,
    WorkBudgetExhausted,
    enumerate_states,
)
from apab.models import Event, Market, Relationship, RelationshipKind, RelationshipMarket, RelationshipStatus
from apab.storage.db import LLM_FINDER, Database, utc_now_iso

log = logging.getLogger(__name__)

MIN_TRADEABLE = 2
END_DATE_SPREAD_DAYS = 30.0
# The deterministic checks of one proposer reply share a work budget of this many enumerations'
# bound (``WORK_PER_STATE * strategy.max_states`` each): the proposals left when it runs out are
# not checked, so one reply cannot hold a run up for longer than about that many enumerations.
REPLY_WORK_BOUNDS = 2
# A group whose reply used up that budget is analysed again by a later run (the proposals saved are
# duplicates there, so the rest get the budget), up to this many such replies in all; then it is
# marked seen. A reply that differs from call to call never converges, and every call costs a
# proposer call. The count is kept in the kv table under this prefix plus the group key.
BUDGET_ATTEMPTS = 3
BUDGET_ATTEMPTS_KV = "discovery.budget_attempts:"
# Runs in a row in which a group's processing raised an unexpected exception (kv prefix + group
# key; deleted when the group is marked seen). The group stays unseen and is asked again by the
# next run - a fixed bug then gets it done - and the count makes a failure that repeats visible.
FAILED_RUNS_KV = "discovery.failed_runs:"
# Two end times on different calendar days less than this apart are one date of a date ladder:
# time-of-day noise across 00:00Z between thresholds measured at one moment (23:59Z and 04:59Z, ET
# midnight, are 5 h apart), while daily rungs are 24 h apart.
LADDER_MIN_GAP = timedelta(hours=12)
MAX_LADDER_PROBLEMS = 10  # backwards pairs of a date ladder named one by one; the rest are counted
MAX_STORED_PROBLEMS = 50  # problems saved with a relationship (a longer list is cut in the middle)
_SAVE_ATTEMPTS = 3  # compare-and-set attempts of a rules-check suspension (the row changed meanwhile)
_IDENT_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")

# Keys in Relationship.verification.
RULES_FINGERPRINTS = "rules_fingerprints"  # {condition id: rules fingerprint} the logic was checked against
# {event id: sorted condition ids} of every negRisk event with a member, as it was checked
NEGRISK_EVENT_MARKETS = "negrisk_event_markets"
# the change that suspended it: {"at", "note", "aliases", "events", "uncovered", "problems",
# "fingerprints", NEGRISK_EVENT_MARKETS} (the last three: the catalog's state then, which a person's
# resume accepts), plus GROUP_REOPENED once a discovery run has queued its candidate group again
RULES_CHANGE = "rules_change"
GROUP_REOPENED = "group_reopened"  # in RULES_CHANGE: when run_discovery forgot the candidate group
ACCEPTED_PROBLEMS = "accepted_problems"  # negRisk check problems a person accepted by resuming it
RULES_CHANGED_NOTE = "rules changed"  # status note prefix of a rules-change suspension
RULES_UNKNOWN_NOTE = "rules not recorded"  # status note prefix: verified before any of it was recorded
AUTOMATION = "auto:discovery"  # "by" of the status notes written here; notes without it are a person's
AUTO_ALL_APPROVER = "auto:auto_all"  # Relationship.approved_by of the relationships auto_all activates
LLM_SOURCE_PREFIX = "llm:"  # Relationship.source of the relationships this pipeline saves
PROPOSER_TIER = "tier"  # in Relationship.verification: TIER_TOP / TIER_BULK of the group that proposed it
PROPOSER_MODEL = "proposer_model"  # in Relationship.verification: the model that proposed it (as served)
# in Relationship.verification: which of the group's proposer runs first proposed it (1-based) and
# how many runs of the group succeeded (discovery.proposer_runs / top_proposer_runs)
PROPOSER_RUN = "proposer_run"
PROPOSER_RUNS = "proposer_runs"
# ... and the runs of that analysis that proposed it (0-based run indices, every copy counted) and
# how many runs were asked: "proposed by k of n" (the relationship_provenance table has it too)
RUNS_PROPOSING = "runs_proposing"
RUNS_ASKED = "runs_asked"
# Verdict templates (apab.discovery.templates), in Relationship.verification:
TEMPLATE_KEY = "template_key"  # the relationship's template key, recorded when it is verified with reuse on
# the template whose verdict it took: {"key", "relationship_id" (the template's source), "verdict",
# "verifiers", "summary", "at"} - no verifier of its own judged it
TEMPLATE_OF = "template_of"
# a real verification compared with an existing template: {"key", "audit" (picked as an audit
# sample, else the template was not usable for reuse), "template_verdict", "template_relationship",
# "verdict", "agreed", "at"}
TEMPLATE_AUDIT = "template_audit"
TEMPLATE_SUSPENDED = "template_suspended"  # {"at", "key", "note"}: suspended because its template disagreed
AUDIT_NOTE = "template audit disagreed"  # status note prefix of those suspensions
# llm_calls.purpose: PROPOSE + ":" + tier, VERIFY, and (compare.py) COMPARE + ":" + tier
PROPOSE = "propose"
VERIFY = "verify"
COMPARE = "compare"
# kv key prefix + group key: the top proposer's last complete reply for a top-tier group,
# {"model", "effort", "ids" (relationship ids of all its proposals), "ts"} - what
# compare.compare_proposers holds the bulk proposer's reply against.
TOP_REPLY_KV = "discovery.top_reply:"
MAX_SUMMARY_IDS = 200  # relationship ids kept in a group's discovery_seen summary / top reply
MAX_SUMMARY_NOTES = 500  # characters of the proposer's notes kept there
# Cost caps. A group's cost estimate is the mean API-equivalent cost of the last
# COST_SAMPLE_GROUPS groups of its tier (its proposer call plus the verifier calls after it in
# llm_calls, looking back at most COST_HISTORY_CALLS calls). Before a tier has any, a
# conservative constant: FALLBACK_PROPOSER_TOKENS (input, output) priced at the tier's proposer
# model plus FALLBACK_PROPOSALS x num_verifiers calls of FALLBACK_VERIFIER_TOKENS priced at
# verifier_model.
COST_SAMPLE_GROUPS = 20
COST_HISTORY_CALLS = 2000
FALLBACK_PROPOSER_TOKENS = (30_000, 12_000)
FALLBACK_VERIFIER_TOKENS = (15_000, 8_000)
FALLBACK_PROPOSALS = 2
RUN_CAP = "max_cost_usd_per_run"
DAY_CAP = "max_cost_usd_per_day"
_RULES_CHECKED = (RelationshipStatus.PROPOSED, RelationshipStatus.VERIFIED, RelationshipStatus.ACTIVE)
_HOLDS = (RelationshipStatus.SUSPENDED, RelationshipStatus.REJECTED)
_CONFIDENCE_RANK = {"high": 3, "medium": 2, "low": 1}  # proposer runs: the most confident copy is processed
_REUSE_HOLDERS = (RelationshipStatus.VERIFIED, RelationshipStatus.ACTIVE)  # suspended when their template disagrees


@dataclass
class DiscoveryReport:
    """Summary of one discovery run."""

    groups_examined: int = 0
    proposed: int = 0
    verified: int = 0
    activated: int = 0
    rejected: int = 0
    llm_calls: int = 0
    errors: list[str] = field(default_factory=list)
    usage_limit_reached: bool = False
    budget_exhausted: bool = False
    duplicates: int = 0
    relationship_ids: list[str] = field(default_factory=list)
    # existing relationships verified again (and updated in place) after a change of their markets
    # (rules, negRisk event market sets) or a suspension by check_rules_changes
    reverified: int = 0
    rules_changed: list[str] = field(default_factory=list)  # suspended by check_rules_changes at the start
    # relationships suspended by check_rules_changes whose candidate group this run queued again
    # (once per suspension), so it can propose them again even if the group did not change
    groups_reopened: list[str] = field(default_factory=list)
    # markets whose clarifications could not be fetched (run given a Gamma client): their groups
    # were not analysed (condition id -> why)
    clarifications_failed: dict[str, str] = field(default_factory=dict)
    # the refresh of the relationship members' clarifications at the start (:func:`_refresh_members`):
    # members, fresh (checked by the sync within discovery.clarifications_fresh_h: not asked),
    # asked, checked, changed, not fetched (markets, events, by kind); {} without a Gamma client
    members_refresh: dict[str, Any] = field(default_factory=dict)
    groups_by_tier: dict[str, int] = field(default_factory=dict)  # groups examined per tier
    cost_usd: float = 0.0  # API-equivalent USD of this run's LLM calls
    cost_by_tier: dict[str, float] = field(default_factory=dict)  # of it, per tier (verifier calls included)
    day_cost_usd: float = 0.0  # the UTC day's API-equivalent USD (all runs) when the run ended
    cost_cap: str = ""  # RUN_CAP / DAY_CAP when that cap stopped the run
    # verify_mode "on_demand": of ``proposed``, saved PROPOSED (passed the checks, not verified yet)
    pending: int = 0
    proposer_runs: int = 0  # proposer calls that returned a reply (several per group with proposer_runs > 1)
    template_reused: int = 0  # verdicts taken from a verdict template (no verifier call; inline mode)
    template_audited: int = 0  # reuses picked for an audit and verified for real
    template_disagreed: int = 0  # real verifications that disagreed with a template (it is never reused again)
    suspended_by_audit: list[str] = field(default_factory=list)  # inheritors of such templates suspended
    # Code ladders (``discovery.code_ladders``; ``ladders.build_code_ladders`` at the start of the
    # run, no LLM call). They are saved PROPOSED in either verify_mode - ``apab discover verify``
    # verifies them - and are not counted in ``proposed`` / ``pending`` above.
    ladder_families: int = 0  # ladder families found in the catalog
    ladders_saved: int = 0  # new code ladders saved PROPOSED
    ladders_reproposed: int = 0  # stored ones found again after a rules change / automatic suspension: PROPOSED again
    ladder_duplicates: int = 0  # found but stored already, left as they are
    ladders_held: int = 0  # of the duplicates, SUSPENDED / REJECTED rows (a person's hold included)
    ladders_check_failed: int = 0  # failed the deterministic checks: not saved
    ladders_deferred: int = 0  # families deferred to the LLM proposers (by reason: ``ladders_deferred_by``)
    ladders_deferred_by: dict[str, int] = field(default_factory=dict)
    ladder_ids: list[str] = field(default_factory=list)  # saved or proposed again by this run
    # Price links (``discovery.code_price_links``; ``prices.build_price_links`` right after the
    # code ladders, no LLM call), saved and counted like the code ladders.
    price_families: int = 0  # pairs of price series with links
    price_links_saved: int = 0  # new relationships saved PROPOSED
    price_links_reproposed: int = 0
    price_link_duplicates: int = 0
    price_links_held: int = 0
    price_links_check_failed: int = 0
    price_markets_deferred: int = 0  # price markets not read (by reason: ``price_deferred_by``)
    price_deferred_by: dict[str, int] = field(default_factory=dict)
    price_link_ids: list[str] = field(default_factory=list)  # saved or proposed again by this run
    # Number links (``discovery.code_number_links``; ``numbers.build_number_links`` right after the
    # price links, no LLM call), saved and counted like the code ladders.
    number_families: int = 0  # pairs of lists about one number
    number_links_saved: int = 0  # new relationships saved PROPOSED
    number_links_reproposed: int = 0
    number_link_duplicates: int = 0
    number_links_held: int = 0
    number_links_check_failed: int = 0
    number_lists_deferred: int = 0  # bracket lists not read (by reason: ``number_deferred_by``)
    number_deferred_by: dict[str, int] = field(default_factory=dict)
    number_link_ids: list[str] = field(default_factory=list)  # saved or proposed again by this run
    # Title screen (``discovery.title_screen``; ``screen.plan_screening`` before the groups). Its
    # calls are counted in ``llm_calls`` and its cost in ``cost_usd`` / ``cost_by_tier["screen"]``.
    screen_calls: int = 0  # screening calls that returned a reply
    screen_events: int = 0  # events whose screening this run completed
    screen_pending: int = 0  # events still not screened when the run ended (a later run goes on)
    screen_pairs: int = 0  # pairs of events newly flagged (at screen_min_strength or above): each a candidate group
    # Why the run ended before the unseen groups were all done (STOP_*), "" when it was not
    # stopped; ``resume_after``: when a run stopped by STOP_WINDOW / STOP_USAGE_LIMIT may go on
    # (UTC ISO; None when the backend did not say).
    stop_reason: str = ""
    resume_after: str | None = None
    profile: str = ""  # discovery.profile of the run
    groups_built: int = 0  # candidate groups of the current catalog, seen ones included
    groups_unseen: int = 0  # of them, not analysed yet when the run started
    groups_by_kind: dict[str, int] = field(default_factory=dict)  # built, by candidate group kind
    # groups taken from the queue but not asked: "subset" (every member sat, with unchanged rules, in
    # one group analysed before: marked seen), "fewer_markets", "clarifications" (not fetched)
    groups_skipped: dict[str, int] = field(default_factory=dict)
    proposer_calls_failed: int = 0  # proposer calls that returned no usable reply
    new_relationships: int = 0  # of ``proposed``, relationships stored for the first time
    # proposer events of this run: "k/n" -> relationships proposed by k of the n runs asked
    provenance_histogram: dict[str, int] = field(default_factory=dict)
    # proposals over the world limit split into pieces (``split_proposal``): how many, the pieces
    # processed, and the pieces rejected by the checks (by kind of problem)
    proposals_split: int = 0
    split_pieces: int = 0
    split_pieces_rejected: dict[str, int] = field(default_factory=dict)
    duration_s: float = 0.0
    remaining_groups: int = 0  # unseen groups left when the run ended (an estimate for the pass)
    remaining_calls: int = 0  # their proposer calls (remaining_groups x proposer runs)
    # groups whose processing raised an unexpected exception (left unseen, asked again by the next
    # run): group key -> runs in a row it failed (``FAILED_RUNS_KV``), this one included
    groups_failed: dict[str, int] = field(default_factory=dict)


# DiscoveryReport.stop_reason
STOP_CALL_BUDGET = "call_budget"  # max_llm_calls_per_run
STOP_COST_CAP = "cost_cap"  # max_cost_usd_per_run / max_cost_usd_per_day (report.cost_cap says which)
STOP_USAGE_LIMIT = "usage_limit"  # the backend reported a usage / rate limit
STOP_WINDOW = "window_budget"  # max_calls_per_window calls in the last window_hours
STOP_GROUP_LIMIT = "group_limit"  # candidate_groups_per_run (--max-groups) groups taken; more are unseen
STOP_DEADLINE = "deadline"  # discovery.stop_at_utc / --until reached: no new group (or screen block) started
# Splitting a proposal over the world limit (``split_proposal``): keys in Relationship.verification
WORLD_LIMIT_TEXT = "feasible worlds"  # in the TooManyStates message of the world count (logic.states)
SPLIT_OF = "split_of"  # the id the whole proposal would have had
SPLIT = "split"  # SPLIT_COMPONENT | SPLIT_CONSTRAINT
SPLIT_COMPONENT = "component"
SPLIT_CONSTRAINT = "constraint"
SPLIT_TOP, SPLIT_LINE = "top", "line"  # process_proposal levels (with SPLIT_COMPONENT)
# kv key prefix + group key: a group _reopen_suspended_groups queued again; it is asked even when
# a group analysed before held all its members ("seen: subset" never applies to it)
REOPENED_KV = "discovery.reopened:"


class _StopRun(Exception):
    """Internal: the run must stop (usage limit or call budget)."""

    def __init__(self, message: str, reason: str = "", resume_after: str | None = None):
        super().__init__(message)
        self.reason = reason
        self.resume_after = resume_after


class _Incomplete(Exception):
    """Internal: one proposal could not be fully processed (left unsaved, group not marked seen)."""


# --------------------------------------------------------------------------------------
# Deterministic checks
# --------------------------------------------------------------------------------------


def _parse_iso(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return dt if dt.tzinfo else dt.replace(tzinfo=UTC)


def check_relationship(
    rel: Relationship,
    markets: Mapping[str, Market],
    settings: Settings,
    *,
    event_markets: Mapping[str, Sequence[Market]] | None = None,
    events: Mapping[str, Event] | None = None,
    work: WorkBudget | None = None,
    enumerated: StateSpace | BaseException | None = None,
) -> list[str]:
    """Deterministic checks of a relationship; returns problems (empty list = OK).

    ``enumerated``: the outcome of ``enumerate_states`` for exactly this relationship, when the
    caller ran it already (``_world_limit``: the state space, or the StateSpaceError / DSLError
    it raised) - used instead of enumerating again; the checks are the same.

    Checks: >= 2 markets with valid, unique aliases; constraints parse and use only declared
    aliases; every alias maps to a distinct catalog market (``markets`` is keyed by condition id);
    no member is closed; >= 2 members are tradeable; the feasible worlds enumerate within
    ``settings.strategy.max_states`` (and its work budget, see ``enumerate_states``); the
    constraints actually constrain something; no alias is forced to a constant value; no claim
    that rules out one of a negRisk event's questions winning while the rest of the
    relationship's members of that event resolve NO (at most one of them resolves YES and any of
    them can); and no claim that one of a negRisk event's questions must resolve YES (questions
    can be added to the event and an unlisted outcome or "Other" can win). The only exception to
    the last is a relationship covering a complete Protocol-V2 set (every real condition plus
    Other), which ``event_markets`` (event id -> all of the event's catalog markets) must show.

    With ``events`` (event id -> Event), date ladders must run the right way: inside one
    ``cumulative_markets`` event, the member that ends on a later date than another can resolve
    YES while that one resolves NO (the event can happen between the two dates), so constraints
    that rule this out - a ladder written backwards, an equivalence across dates - are a problem;
    daily rungs are rungs too. A later date is a later calendar day (UTC; a date-only end date
    names its day). End dates on the same day are one date, and so are two timestamps less than
    ``LADDER_MIN_GAP`` (12 h) apart across 00:00Z: time-of-day noise between thresholds measured
    at one moment. Judged on the feasible worlds and end dates, never on the aliases' names; the
    first ``MAX_LADDER_PROBLEMS`` backwards pairs are named, the rest counted. Members without an
    end date cannot be judged (``auto_activation_blockers``).

    Aliases that repeat a market end the checks before the state space is enumerated: the
    relationship is rejected for that anyway, and the checks after the enumeration would cost up
    to the square of its aliases (a reply can repeat a market under hundreds of them).

    With ``work``, the enumeration also charges that budget, shared with other checks (the
    proposals of one reply); when it runs out first, ``WorkBudgetExhausted`` is raised: the
    relationship was not judged.
    """
    problems: list[str] = []
    aliases = rel.aliases()
    if len(aliases) < 2:
        problems.append("a relationship needs at least two markets")
    try:
        validate_aliases(aliases)
        validate_constraints(rel.constraints, aliases)
    except DSLError as exc:
        problems.append(f"invalid constraints: {exc}")
        return problems

    seen_cids: dict[str, str] = {}
    members: list[Market] = []
    for rm in rel.markets:
        m = markets.get(rm.condition_id)
        if m is None:
            problems.append(f"alias {rm.alias} does not map to a catalog market ({rm.condition_id or 'no id'})")
            continue
        if rm.condition_id in seen_cids:
            problems.append(f"aliases {seen_cids[rm.condition_id]} and {rm.alias} are the same market")
        seen_cids[rm.condition_id] = rm.alias
        members.append(m)
        if m.closed:
            problems.append(f"market {rm.alias} is closed")
    tradeable = sum(1 for m in members if m.tradeable)
    if tradeable < MIN_TRADEABLE:
        problems.append(f"only {tradeable} tradeable market(s); at least {MIN_TRADEABLE} are needed")
    if len(seen_cids) < len(members):  # a market repeated: rejected, whatever the worlds would show
        return problems

    if isinstance(enumerated, StateSpace):
        space = enumerated
    elif isinstance(enumerated, BaseException):
        problems.append(f"state space: {enumerated}")
        return problems
    else:
        try:
            space = enumerate_states(aliases, rel.constraints, max_states=settings.strategy.max_states, shared=work)
        except WorkBudgetExhausted:
            raise  # not judged: the shared budget ran out before this one's own bound
        except (StateSpaceError, DSLError) as exc:
            problems.append(f"state space: {exc}")
            return problems
    if space.is_unconstrained():
        problems.append("constraints exclude no world (unconstrained): no arbitrage is possible")
    forced = space.forced()
    if forced:
        desc = ", ".join(f"{a}={'YES' if v else 'NO'}" for a, v in sorted(forced.items()))
        problems.append(f"constraints force market outcomes ({desc}); almost certainly a modelling error")
    problems += _exhaustiveness_problems(rel, markets, space, event_markets or {})
    problems += _date_ladder_problems(rel, markets, space, events or {})
    return problems


def _world_limit(rel: Relationship, markets: Mapping[str, Market], settings: Settings,
                 work: WorkBudget | None) -> tuple[bool, StateSpace | BaseException | None]:
    """(``rel`` has more feasible worlds than ``strategy.max_states`` - a limit of the solver,
    never of validity; a search that takes too long or goes too deep is not this -, the outcome of
    the enumeration for ``check_relationship(enumerated=...)``). The enumeration stops at the
    limit, so this costs what the check itself would. Not enumerated (False, None) where the
    checks stop before enumerating: invalid constraints or aliases, a market used twice.
    WorkBudgetExhausted propagates (not judged)."""
    aliases = rel.aliases()
    try:
        validate_aliases(aliases)
        validate_constraints(rel.constraints, aliases)
    except DSLError:
        return False, None
    cids = [rm.condition_id for rm in rel.markets if rm.condition_id in markets]
    if len(cids) != len(set(cids)):
        return False, None
    try:
        return False, enumerate_states(aliases, rel.constraints, max_states=settings.strategy.max_states, shared=work)
    except WorkBudgetExhausted:
        raise
    except TooManyStates as exc:  # only the world count is split; a search too long / too deep is not
        return WORLD_LIMIT_TEXT in str(exc), exc
    except (StateSpaceError, DSLError) as exc:
        return False, exc


def _rejected_for_worlds(rel: Relationship) -> bool:
    """A stored REJECTED relationship whose (only) problem was the world limit: rejected whole
    before proposals were split; a new proposal of it is split."""
    problems = (rel.verification.get("checks") or {}).get("problems") or []
    return rel.status is RelationshipStatus.REJECTED and bool(problems) and all(
        str(p).startswith("state space:") and WORLD_LIMIT_TEXT in str(p) for p in problems)


def split_proposal(proposal: Mapping[str, Any], *, components: bool = True) -> list[tuple[dict[str, Any], str]]:
    """The pieces of a proposal: [(piece proposal, SPLIT_COMPONENT | SPLIT_CONSTRAINT)].

    With ``components``: the connected components of the graph whose nodes are the proposal's
    aliases and whose edges join the aliases named together in one constraint line, each with
    its markets and its lines (in the proposal's order); a proposal that is one component is cut
    into one piece per constraint line instead. Without: one piece per line, with the markets
    that line names. Markets no line names are dropped; comment-only lines and lines that name
    no market are dropped; a line that does not parse makes a piece of its own (its checks
    reject it). Every other field of the proposal is kept (the title gets "(part i of n)")."""
    lines = [str(c).strip() for c in proposal.get("constraints", []) if str(c).strip()]
    named: list[tuple[str, set[str]]] = []
    for line in lines:
        text = strip_comment(line)
        if not text.strip():
            continue
        try:
            names = set(variables(parse_constraint(text)))
        except DSLError:
            names = set()
            named.append((line, names))
            continue
        if names:
            named.append((line, names))
    parent: dict[str, str] = {}

    def find(a: str) -> str:
        while parent.setdefault(a, a) != a:
            parent[a] = parent[parent[a]]
            a = parent[a]
        return a

    for _, names in named:
        first, *rest = sorted(names) or [""]
        for other in rest:
            parent[find(other)] = find(first)
    groups: dict[str, list[int]] = {}
    for i, (_, names) in enumerate(named):
        groups.setdefault(find(min(names)) if names else f"#{i}", []).append(i)
    if components and len(groups) > 1:
        parts = [(idx, SPLIT_COMPONENT) for idx in groups.values()]
    else:
        parts = [([i], SPLIT_CONSTRAINT) for i in range(len(named))]
    items = [m for m in proposal.get("markets", []) if isinstance(m, Mapping)]
    title = str(proposal.get("title", "")).strip() or "LLM-proposed relationship"
    out: list[tuple[dict[str, Any], str]] = []
    for n, (idx, kind) in enumerate(parts, 1):
        names = set().union(*(named[i][1] for i in idx))
        out.append(({**proposal, "title": f"{title} (part {n} of {len(parts)})",
                     "markets": [dict(m) for m in items if str(m.get("alias", "")).strip() in names],
                     "constraints": [named[i][0] for i in idx]}, kind))
    return out


def problem_kind(problem: str) -> str:
    """A deterministic-check problem in a few words (for counts)."""
    text = str(problem)
    for needle, name in (("feasible worlds", "world limit"), ("too long to enumerate", "world limit"),
                         ("at least one of", "negRisk: one question must resolve YES"),
                         ("rules out one of", "negRisk: rules out a question"), ("confidence is low", "low confidence"),
                         ("unconstrained", "unconstrained"), ("force market outcomes", "forces outcomes"),
                         ("is closed", "closed member"), ("tradeable", "too few tradeable"),
                         ("invalid constraints", "invalid constraints"), ("unknown market ref", "unknown ref")):
        if needle in text:
            return name
    return text.split(":", 1)[0][:60]


# When a market ends: its calendar day (UTC) and, for a timestamp, the instant (None for a
# date-only end date, which has no time of day).
_End = tuple[date, datetime | None]


def _end_of(value: str | None) -> _End | None:
    """When a market ends: a timestamp ends on its UTC date (``endDateIso`` is that date) at its
    instant, a date-only end date (Gamma's ``endDateIso``) names its day only. None: no usable
    end date."""
    end = _parse_iso(value)
    if end is None or value is None:
        return None
    end = end.astimezone(UTC)
    try:
        date.fromisoformat(value)
    except ValueError:
        return end.date(), end
    return end.date(), None


def _days_after(early: _End, late: _End) -> int:
    """Calendar days ``late`` ends after ``early`` when the two are different dates of a ladder,
    else 0. End dates on the same day are one date, and so are two timestamps on different days
    less than ``LADDER_MIN_GAP`` apart: time-of-day noise (also across 00:00Z) between thresholds
    measured at one moment. A date-only end date has no time of day, so only its day counts:
    whether it is hours or a day from a timestamp on another day cannot be told."""
    days = (late[0] - early[0]).days
    if days < 1:
        return 0
    if early[1] is not None and late[1] is not None and late[1] - early[1] < LADDER_MIN_GAP:
        return 0
    return days


def _cumulative_members(rel: Relationship, markets: Mapping[str, Market],
                        events: Mapping[str, Event]) -> dict[str, list[tuple[str, _End | None]]]:
    """cumulative event id -> (alias, end or None) of the relationship's members of it, for
    every ``cumulative_markets`` event it has at least two members of."""
    out: dict[str, list[tuple[str, _End | None]]] = {}
    for rm in rel.markets:
        m = markets.get(rm.condition_id)
        ev = events.get(m.event_id) if m is not None else None
        if m is not None and ev is not None and ev.cumulative_markets:
            out.setdefault(m.event_id, []).append((rm.alias, _end_of(m.end_date)))
    return {eid: members for eid, members in out.items() if len(members) >= 2}


def _date_ladder_problems(rel: Relationship, markets: Mapping[str, Market], space: StateSpace,
                          events: Mapping[str, Event]) -> list[str]:
    """Pairs of members of one cumulative event whose constraints rule out the one ending on a
    later date resolving YES while the earlier one resolves NO (see ``check_relationship``): the
    first ``MAX_LADDER_PROBLEMS`` by name, then how many more."""
    problems: list[str] = []
    more = 0
    for event_id, members in _cumulative_members(rel, markets, events).items():
        dated = [(alias, end, space.matrix[:, space.index(alias)]) for alias, end in members if end is not None]
        for early, early_end, early_yes in dated:
            early_no = ~early_yes
            for late, late_end, late_yes in dated:
                days = _days_after(early_end, late_end)
                if days < 1 or (late_yes & early_no).any():  # one date, or the later one can win alone
                    continue
                if len(problems) >= MAX_LADDER_PROBLEMS:
                    more += 1
                    continue
                problems.append(
                    f"constraints rule out {late}=YES with {early}=NO, but in cumulative event "
                    f"{event_id or '?'} {late} ends {days} day{'s' if days != 1 else ''} after {early}: the "
                    "event can happen between the two dates (a date ladder runs EARLIER -> LATER, never the "
                    "reverse)"
                )
    if more:
        problems.append(f"... and {more} more pair(s) of members of a cumulative event whose constraints rule "
                        "out the later one resolving YES while the earlier one resolves NO")
    return problems


def _undated_ladder_members(rel: Relationship, markets: Mapping[str, Market],
                            events: Mapping[str, Event]) -> dict[str, list[str]]:
    """cumulative event id -> the aliases of the relationship's members of it without a usable
    end date: the date-ladder check of ``check_relationship`` cannot judge those."""
    out: dict[str, list[str]] = {}
    for event_id, members in _cumulative_members(rel, markets, events).items():
        undated = [alias for alias, end in members if end is None]
        if undated:
            out[event_id or "?"] = undated
    return out


def _negrisk_members(rel: Relationship, markets: Mapping[str, Market]) -> dict[str, list[RelationshipMarket]]:
    """event id -> the relationship's members that are questions of that negRisk event."""
    out: dict[str, list[RelationshipMarket]] = {}
    for rm in rel.markets:
        m = markets.get(rm.condition_id)
        if m is not None and m.neg_risk:
            out.setdefault(m.event_id, []).append(rm)
    return out


def _complete_v2_set(members: Sequence[RelationshipMarket], everything: Sequence[Market]) -> bool:
    """The members are exactly all of an event's catalog markets, and those form a complete
    Protocol-V2 negRisk set (real conditions plus Other): exactly one of them must resolve YES."""
    if not everything or {m.condition_id for m in everything} != {rm.condition_id for rm in members}:
        return False
    return v2_partition_complete(list(everything))[0]


def _exhaustiveness_problems(rel: Relationship, markets: Mapping[str, Market], space: StateSpace,
                             event_markets: Mapping[str, Sequence[Market]]) -> list[str]:
    """Outcomes of a negRisk event's questions that the chain allows and the constraints rule
    out. At most one question of a negRisk event resolves YES and any of them can be that one, so
    the feasible worlds must keep each member winning while the rest of its event's members
    resolve NO (a ladder implication between two buckets, or ``A <-> B``, rules one out); and,
    unless the members are the event's complete v2 outcome set, all of them resolving NO."""
    problems: list[str] = []
    for event_id, members in _negrisk_members(rel, markets).items():
        sub = space.matrix[:, [space.index(rm.alias) for rm in members]]
        alone = sub.sum(axis=1) == 1  # the worlds in which exactly one of them resolves YES
        excluded = [rm.alias for j, rm in enumerate(members) if not (alone & sub[:, j]).any()]
        if excluded:
            who = excluded[0] if len(excluded) == 1 else f"any one of {', '.join(excluded)}"
            problems.append(
                f"constraints rule out that {who} resolves YES while the rest of "
                f"{', '.join(rm.alias for rm in members)} (negRisk event {event_id or '?'}) resolve NO; at most "
                "one question of a negRisk event resolves YES and any of them can be that one"
            )
        if not sub.any(axis=1).all():
            continue  # some feasible world has every one of them NO: no exhaustiveness claim
        if _complete_v2_set(members, event_markets.get(event_id, ())):
            continue
        problems.append(
            f"constraints claim that at least one of {', '.join(rm.alias for rm in members)} (negRisk event "
            f"{event_id or '?'}) resolves YES; that is not guaranteed: questions can be added to a negRisk "
            "event and an unlisted outcome or 'Other' can win"
        )
    return problems


def _negrisk_problems(rel: Relationship, markets: Mapping[str, Market],
                      event_markets: Mapping[str, Sequence[Market]], max_states: int | None = None) -> list[str]:
    """The negRisk check of ``check_relationship`` (``_exhaustiveness_problems``) on its own,
    enumerating within ``max_states`` (``strategy.max_states``; None: ``enumerate_states``'
    default). Empty when the relationship has no negRisk member, or when its constraints are
    malformed or contradictory (the detector refuses to trade those anyway). Worlds too many or
    too costly to enumerate are a problem: the check cannot be done, which is not a pass."""
    if not _negrisk_members(rel, markets):
        return []
    try:
        space = enumerate_states(rel.aliases(), rel.constraints,
                                 max_states=DEFAULT_MAX_STATES if max_states is None else max_states)
    except TooManyStates as exc:
        return [f"state space: {exc}; the negRisk check cannot be done"]
    except (StateSpaceError, DSLError):
        return []
    return _exhaustiveness_problems(rel, markets, space, event_markets)


def _uncovered_markets(rel: Relationship, markets: Mapping[str, Market],
                       event_markets: Mapping[str, Sequence[Market]]) -> dict[str, list[str]]:
    """negRisk event id -> the sorted condition ids of the event's open markets the relationship
    has no member for, for every negRisk event it has members of without covering every open
    market of the event (an event without any catalog market counts too, with nothing listed)."""
    out: dict[str, list[str]] = {}
    for event_id, members in _negrisk_members(rel, markets).items():
        everything = event_markets.get(event_id) or ()
        member_ids = {rm.condition_id for rm in members}
        missing = sorted({m.condition_id for m in everything if not m.closed} - member_ids)
        if not everything or missing:
            out[event_id or "?"] = missing
    return out


def _uncovered_negrisk_events(rel: Relationship, markets: Mapping[str, Market],
                              event_markets: Mapping[str, Sequence[Market]]) -> list[str]:
    """negRisk events the relationship has members of without covering every open market of the event."""
    return list(_uncovered_markets(rel, markets, event_markets))


def relationship_risk_notes(rel: Relationship, markets: Mapping[str, Market]) -> list[str]:
    """Non-blocking risk notes: end-date spread, differing resolution sources, 50-50 exposure."""
    notes: list[str] = []
    members = [markets[rm.condition_id] for rm in rel.markets if rm.condition_id in markets]
    dates = [d for d in (_parse_iso(m.end_date) for m in members) if d is not None]
    if len(dates) >= 2:
        spread = (max(dates) - min(dates)).total_seconds() / 86400.0
        if spread > END_DATE_SPREAD_DAYS:
            notes.append(f"end dates differ by {spread:.0f} days: capital may be locked until the latest one "
                         "and the markets can resolve on different information")
    sources = {m.resolution_source.strip() for m in members if m.resolution_source.strip()}
    if len(sources) > 1:
        notes.append("markets name different resolution sources; they could resolve inconsistently")
    if any(not m.neg_risk for m in members):
        notes.append("non-negRisk member markets can resolve 50-50 (each token pays 0.5)")
    if len({m.event_id for m in members}) > 1:
        notes.append("markets belong to different events and resolve through separate oracle requests")
    return notes


# --------------------------------------------------------------------------------------
# Verdicts and approval
# --------------------------------------------------------------------------------------


def _accepts(verdict: Mapping[str, Any]) -> bool:
    """"valid" with more than low confidence and no counterexample (a counterexample contradicts
    "valid": such an answer is never trusted)."""
    return (verdict.get("verdict") == "valid" and verdict.get("confidence") != "low"
            and not str(verdict.get("counterexample") or "").strip())


def _suggests_constraints(verdict: Mapping[str, Any]) -> bool:
    return any(str(c).strip() for c in verdict.get("suggested_constraints") or [])


def auto_activation_blockers(rel: Relationship, markets: Mapping[str, Market], verdicts: Sequence[Mapping[str, Any]],
                             event_markets: Mapping[str, Sequence[Market]],
                             events: Mapping[str, Event] | None = None) -> list[str]:
    """Why an accepted relationship must still wait for a person under ``auto_all`` (empty: it
    may activate itself). Only unanimous, highly confident verdicts that suggest nothing weaker
    qualify, never a relationship with negRisk members of an event it does not fully cover, and
    (with ``events``) never one whose date-ladder direction the deterministic check could not
    judge: members of a cumulative event without an end date."""
    reasons: list[str] = []
    for event_id, aliases in _undated_ladder_members(rel, markets, events or {}).items():
        reasons.append(f"{', '.join(aliases)} of cumulative event {event_id} {'has' if len(aliases) == 1 else 'have'} "
                       "no end date: the direction of the date ladder cannot be checked")
    if any(v.get("confidence") != "high" for v in verdicts):
        reasons.append("not every verifier is highly confident")
    if any(_suggests_constraints(v) for v in verdicts):
        reasons.append("a verifier suggested weaker constraints")
    uncovered = _uncovered_negrisk_events(rel, markets, event_markets)
    if uncovered:
        reasons.append(f"has negRisk members of event(s) {', '.join(uncovered)} without covering every open "
                       "market of the event")
    return reasons


# --------------------------------------------------------------------------------------
# Rules fingerprints
# --------------------------------------------------------------------------------------


def member_fingerprints(rel: Relationship, markets: Mapping[str, Market],
                        events: Mapping[str, Event]) -> dict[str, str]:
    """{condition id: rules fingerprint} of the relationship's members found in ``markets`` (keyed
    by condition id; ``events`` by event id supplies the event descriptions)."""
    out: dict[str, str] = {}
    for rm in rel.markets:
        m = markets.get(rm.condition_id)
        if m is not None:
            ev = events.get(m.event_id)
            out[rm.condition_id] = rules_fingerprint(m, ev.description if ev is not None else "")
    return out


def negrisk_event_markets(rel: Relationship, markets: Mapping[str, Market],
                          events: Mapping[str, Event]) -> dict[str, list[str]]:
    """{event id: sorted condition ids} of every negRisk event the relationship has members of
    (``markets`` keyed by condition id, ``events`` by event id): the markets the catalog lists for
    the event (``Event.market_condition_ids``) plus the members themselves. A question added to
    the event changes it: an outcome the relationship does not cover may now win.

    VERIFY-LIVE: an open event's Gamma listing is assumed to keep its closed (resolved) markets;
    if it drops them, a resolution changes the set too and suspends the relationships touching
    the event (the fail-closed direction).
    """
    out: dict[str, list[str]] = {}
    for event_id, members in _negrisk_members(rel, markets).items():
        ev = events.get(event_id)
        ids = set(ev.market_condition_ids) if ev is not None else set()
        ids.update(rm.condition_id for rm in members)
        out[event_id] = sorted(ids)
    return out


def _changed_aliases(rel: Relationship, stored: Mapping[str, Any], current: Mapping[str, str]) -> list[str]:
    """Aliases whose market's rules differ from the stored fingerprint (or whose market is gone)."""
    return [rm.alias for rm in rel.markets
            if rm.condition_id and stored.get(rm.condition_id) != current.get(rm.condition_id)]


def _event_market_changes(stored: Mapping[str, Any],
                          current: Mapping[str, list[str]]) -> dict[str, dict[str, list[str]]]:
    """negRisk event id -> {"added": [...], "removed": [...]} for every event whose market set
    differs from the stored one (an event only on one side counts as changed)."""
    out: dict[str, dict[str, list[str]]] = {}
    for event_id in sorted(set(stored) | set(current)):
        before, after = stored.get(event_id), current.get(event_id)
        old = {str(c) for c in before} if isinstance(before, list) else set()
        new = set(after or ())
        if isinstance(before, list) and after is not None and old == new:
            continue
        out[event_id] = {"added": sorted(new - old), "removed": sorted(old - new)}
    return out


def _events_of(db: Database, markets: Iterable[Market], cache: dict[str, Event | None]) -> dict[str, Event]:
    out: dict[str, Event] = {}
    for m in markets:
        if m.event_id not in cache:
            cache[m.event_id] = db.get_event(m.event_id) if m.event_id else None
        ev = cache[m.event_id]
        if ev is not None:
            out[m.event_id] = ev
    return out


def _status_note(rel: Relationship, status: RelationshipStatus, note: str) -> None:
    """Set ``status`` and log it like ``Database.set_relationship_status`` does, marked as automatic."""
    rel.status = status
    rel.verification.setdefault("status_notes", []).append(
        {"at": utc_now_iso(), "status": str(status), "note": note, "by": AUTOMATION})


def _human_hold(rel: Relationship) -> bool:
    """Whether a person suspended or rejected the relationship (discovery never overrides that).

    The deciding entry is the latest status note for the current status: the pipeline's own
    rejections carry none, and its own suspensions are marked ``by: AUTOMATION``; a suspension
    without any note has an unknown origin and counts as a person's.
    """
    if rel.status not in _HOLDS:
        return False
    notes = [n for n in rel.verification.get("status_notes") or []
             if isinstance(n, dict) and n.get("status") == str(rel.status)]
    if not notes:
        return rel.status is RelationshipStatus.SUSPENDED
    return notes[-1].get("by") != AUTOMATION


@dataclass
class _Catalog:
    """What a relationship is checked against, read from the current catalog."""

    fingerprints: dict[str, str]  # RULES_FINGERPRINTS
    event_markets: dict[str, list[str]]  # NEGRISK_EVENT_MARKETS
    problems: list[str]  # the negRisk exhaustiveness check of check_relationship
    events: dict[str, Event]  # the members' events
    markets: dict[str, Market]  # every market of those negRisk events (for the notes)
    uncovered: dict[str, list[str]]  # negRisk event id -> its open markets that are not members


def _current_catalog(db: Database, rel: Relationship, cache: dict[str, Event | None],
                     max_states: int | None = None) -> _Catalog:
    """Reads only ``get_markets`` / ``get_event``; the negRisk check enumerates within
    ``max_states`` (``_negrisk_problems``)."""
    markets = db.get_markets(rm.condition_id for rm in rel.markets if rm.condition_id)
    events = _events_of(db, markets.values(), cache)
    sets = negrisk_event_markets(rel, markets, events)
    listed = db.get_markets(cid for ids in sets.values() for cid in ids) if sets else {}
    by_event = {eid: [listed[cid] for cid in ids if cid in listed] for eid, ids in sets.items()}
    return _Catalog(member_fingerprints(rel, markets, events), sets,
                    _negrisk_problems(rel, markets, by_event, max_states), events, listed,
                    _uncovered_markets(rel, markets, by_event))


def rules_baseline(db: Database, rel: Relationship) -> dict[str, Any]:
    """The ``Relationship.verification`` entries recording what ``rel`` is checked against in
    ``db``'s current catalog (``RULES_FINGERPRINTS``, ``NEGRISK_EVENT_MARKETS``), as the pipeline
    stores them when it verifies a relationship: for relationships made elsewhere (tests,
    migrations) - ``rel.verification.update(rules_baseline(db, rel))``."""
    now = _current_catalog(db, rel, {})
    return {RULES_FINGERPRINTS: now.fingerprints, NEGRISK_EVENT_MARKETS: now.event_markets}


@dataclass
class _Change:
    """How the current catalog differs from what a relationship was checked against."""

    aliases: list[str]  # members whose rules fingerprint changed (or whose market vanished)
    events: dict[str, dict[str, list[str]]]  # negRisk event id -> {"added": [...], "removed": [...]}
    problems: list[str]  # negRisk check problems a person has not accepted
    unrecorded: bool  # an LLM relationship verified before its fingerprints were recorded
    # auto_all activated it (it covered every open market of its negRisk events then), and these
    # events now list open markets it does not cover that ``events`` does not already report as
    # added (event id -> their condition ids)
    uncovered: dict[str, list[str]] = field(default_factory=dict)

    def __bool__(self) -> bool:
        return bool(self.aliases or self.events or self.problems or self.unrecorded or self.uncovered)


def _change_since_check(rel: Relationship, now: _Catalog) -> _Change:
    stored = rel.verification.get(RULES_FINGERPRINTS)
    recorded = isinstance(stored, dict) and bool(stored)
    sets = rel.verification.get(NEGRISK_EVENT_MARKETS)
    accepted = rel.verification.get(ACCEPTED_PROBLEMS) or []
    events = _event_market_changes(sets, now.event_markets) if isinstance(sets, dict) else {}
    # auto_all activates a relationship only while it covers every open market of its negRisk
    # events, so a market it does not cover now may be a question added since - fail closed. Not
    # only when the market sets are compared above: a version saved none (nothing to compare
    # with), and the previous one recorded the sets it found, adopting such a market as the
    # baseline. A market the comparison reports as added is named there only.
    uncovered: dict[str, list[str]] = {}
    if rel.approved_by == AUTO_ALL_APPROVER:
        for event_id, missing in now.uncovered.items():
            added = set(events.get(event_id, {}).get("added", []))
            rest = [c for c in missing if c not in added]
            if rest or not missing:
                uncovered[event_id] = rest
    return _Change(
        aliases=_changed_aliases(rel, stored, now.fingerprints) if recorded else [],
        events=events,
        problems=[p for p in now.problems if p not in accepted],
        unrecorded=not recorded and rel.source.startswith(LLM_SOURCE_PREFIX),
        uncovered=uncovered,
    )


def _market_label(condition_id: str, markets: Mapping[str, Market]) -> str:
    m = markets.get(condition_id)
    if m is None:
        return condition_id
    return f"{' '.join(m.question.split())} [{condition_id}]{' (closed)' if m.closed else ''}"


def _event_name(event_id: str, now: _Catalog) -> str:
    ev = now.events.get(event_id)
    name = f"negRisk event {event_id or '?'}"
    if ev is not None and ev.title.strip():
        name += f" ({' '.join(ev.title.split())})"
    return name


def _event_change_text(event_id: str, diff: Mapping[str, list[str]], now: _Catalog) -> str:
    name = _event_name(event_id, now)
    if event_id not in now.event_markets:
        return f"{name}: no member market is in it any more"
    parts = []
    if diff["added"]:
        parts.append("new market(s) " + ", ".join(_market_label(c, now.markets) for c in diff["added"]))
    if diff["removed"]:
        parts.append("no longer lists " + ", ".join(diff["removed"]))
    return f"{name}: {'; '.join(parts)}"


def _uncovered_text(event_id: str, missing: Sequence[str], now: _Catalog) -> str:
    listed = ", ".join(_market_label(c, now.markets) for c in missing) or "(no market listed)"
    return (f"{_event_name(event_id, now)}: open market(s) it does not cover - {listed} (auto_all approved it "
            "as covering every open market of the event, so they may have been added since)")


def _change_note(change: _Change, now: _Catalog) -> str:
    parts: list[str] = []
    if change.unrecorded:
        parts.append("it was verified before APAB recorded the rules it was checked against; verify it again "
                     "(a discovery run that proposes it again does) or re-approve it (apab rel resume) to "
                     "accept the current rules")
    if change.aliases:
        parts.append(", ".join(change.aliases))
    parts += [_event_change_text(eid, diff, now) for eid, diff in change.events.items()]
    parts += [_uncovered_text(eid, missing, now) for eid, missing in change.uncovered.items()]
    parts += change.problems
    return f"{RULES_UNKNOWN_NOTE if change.unrecorded else RULES_CHANGED_NOTE}: {'; '.join(parts)}"


def _activated_by_a_person_since(rel: Relationship, change: Any) -> bool:
    """``rel`` is ACTIVE and a person approved / resumed it after the rules-change record
    ``change`` (``RULES_CHANGE``) was written."""
    approver = rel.approved_by or ""
    return (rel.status is RelationshipStatus.ACTIVE and isinstance(change, dict)
            and bool(approver) and not approver.startswith("auto:")
            and (rel.approved_at or "") > str(change.get("at") or ""))


def _rules_change_acknowledged(rel: Relationship, now: _Catalog) -> bool:
    """A person re-approved (resumed) the relationship after it was suspended for exactly the
    catalog's current state: they accepted the change. A record written before market sets and
    problems were recorded is compared on its fingerprints, and accepts no negRisk check problem
    (the person was never shown one)."""
    change = rel.verification.get(RULES_CHANGE)
    return (_activated_by_a_person_since(rel, change)
            and change.get("fingerprints") == now.fingerprints
            and change.get(NEGRISK_EVENT_MARKETS, now.event_markets) == now.event_markets
            and change.get("problems", []) == now.problems)


def _accept_catalog(rel: Relationship, now: _Catalog) -> None:
    """Make ``now`` the baseline ``rel`` is checked against (a person accepted it) and drop its
    rules-change record."""
    rel.verification[RULES_FINGERPRINTS] = now.fingerprints
    rel.verification[NEGRISK_EVENT_MARKETS] = now.event_markets
    if now.problems:
        rel.verification[ACCEPTED_PROBLEMS] = now.problems
    else:
        rel.verification.pop(ACCEPTED_PROBLEMS, None)
    rel.verification.pop(RULES_CHANGE, None)


def settle_rules_change(db: Database, rel_id: str, max_states: int | None = None) -> bool | None:
    """Decide the rules-change record (``RULES_CHANGE``) of a relationship a person has just
    activated (``apab rel approve`` / ``resume``: call it right after
    ``Database.set_relationship_status``) against the catalog APAB holds at that moment, instead of
    leaving the record to match some later catalog.

    True: the catalog is still in the state the suspension recorded - the person accepted it; it
    becomes the baseline the relationship is checked against (what the next check would do).
    False: the catalog changed back or moved on since - the record is stale and dropped, so the
    baseline the relationship was verified on (or last accepted) governs again: the next check
    suspends it for any difference from that baseline, a later return of the recorded state
    included. None: nothing to settle (no such relationship, no record, not ACTIVE, or not
    activated by a person after the record was written), or the row kept changing while this ran
    (the rules check then decides). Pass the ``max_states`` the rules check runs with
    (``strategy.max_states``), so both see the same negRisk check problems. Reads only
    ``get_relationship`` / ``get_markets`` / ``get_event`` and writes only through a
    compare-and-set ``save_relationship``."""
    for _ in range(_SAVE_ATTEMPTS):
        rel = db.get_relationship(rel_id)
        if rel is None or not _activated_by_a_person_since(rel, rel.verification.get(RULES_CHANGE)):
            return None
        now = _current_catalog(db, rel, {}, max_states)
        accepted = _rules_change_acknowledged(rel, now)
        read = rel.updated_at
        if accepted:
            _accept_catalog(rel, now)
        else:
            rel.verification.pop(RULES_CHANGE, None)
        if db.save_relationship(rel, expected_updated_at=read):
            log.info("relationship %s: activated by %s, %s", rel.id, rel.approved_by,
                     "accepting the catalog changes it was suspended for" if accepted else
                     "but the catalog is no longer what it was suspended for: checked against its baseline again")
            return accepted
    return None


def _record_missing(rel: Relationship, now: _Catalog) -> bool:
    """Record the parts of the baseline a relationship saved by an older version lacks; True if
    anything was added. A recorded baseline is never overwritten here (only a verification or a
    person's acceptance moves it)."""
    added = False
    stored = rel.verification.get(RULES_FINGERPRINTS)
    if (not isinstance(stored, dict) or not stored) and stored != now.fingerprints:
        rel.verification[RULES_FINGERPRINTS] = now.fingerprints
        added = True
    if not isinstance(rel.verification.get(NEGRISK_EVENT_MARKETS), dict):
        rel.verification[NEGRISK_EVENT_MARKETS] = now.event_markets
        added = True
    return added


@dataclass
class _Assessment:
    """One relationship the rules check covers, against the current catalog."""

    rel: Relationship
    now: _Catalog
    change: _Change  # how the catalog differs from what it was checked against
    accepted: bool  # a person approved / resumed it after a suspension for exactly this catalog

    @property
    def suspend(self) -> bool:
        return bool(self.change) and not self.accepted


def rules_checked_members(db: Database) -> list[str]:
    """Condition ids (sorted) of the members of every relationship :func:`check_rules_changes`
    covers (PROPOSED / VERIFIED / ACTIVE, not negRisk partitions): the markets whose
    clarifications must be refreshed (``catalog.refresh_clarifications``) before that check."""
    return sorted({rm.condition_id for rel in db.list_relationships(status=_RULES_CHECKED)
                   if rel.kind is not RelationshipKind.NEGRISK_PARTITION
                   for rm in rel.markets if rm.condition_id})


def _assess(db: Database, rel: Relationship, cache: dict[str, Event | None],
            max_states: int | None) -> _Assessment:
    now = _current_catalog(db, rel, cache, max_states)
    change = _change_since_check(rel, now)
    accepted = bool(change or RULES_CHANGE in rel.verification) and _rules_change_acknowledged(rel, now)
    return _Assessment(rel, now, change, accepted)


def _rules_checked(rel: Relationship) -> bool:
    """Whether the rules check covers ``rel``: PROPOSED / VERIFIED / ACTIVE, not a negRisk partition."""
    return rel.status in _RULES_CHECKED and rel.kind is not RelationshipKind.NEGRISK_PARTITION


def _assess_rules(db: Database, max_states: int | None = None) -> Iterator[_Assessment]:
    """Every relationship the rules check covers with the current catalog. Reads only
    ``list_relationships`` / ``get_markets`` / ``get_event``."""
    event_cache: dict[str, Event | None] = {}
    for rel in db.list_relationships(status=_RULES_CHECKED):
        if _rules_checked(rel):
            yield _assess(db, rel, event_cache, max_states)


def rules_changes(db: Database, max_states: int | None = None) -> dict[str, str]:
    """What :func:`check_rules_changes` would suspend now: relationship id -> the status note it
    would get. Read-only - it writes and logs nothing and reads only ``list_relationships`` /
    ``get_markets`` / ``get_event`` - so it also answers while another connection holds the
    database write lock (the monitor keeps these relationships out of trading until the
    suspensions are saved). Pass the same ``max_states`` as to ``check_rules_changes``."""
    return {a.rel.id: _change_note(a.change, a.now) for a in _assess_rules(db, max_states) if a.suspend}


class RulesCheckNotSaved(RuntimeError):
    """:func:`check_rules_changes` could not save a suspension: the row changed again on every
    attempt (``unsaved``; nothing was overwritten). ``suspended``: the ids it did suspend."""

    def __init__(self, suspended: list[str], unsaved: list[str]):
        super().__init__(f"rules check: the suspension of {', '.join(unsaved)} could not be saved (the "
                         f"relationship changed on each of {_SAVE_ATTEMPTS} attempts); not suspended - run the "
                         "check again")
        self.suspended = suspended
        self.unsaved = unsaved


def check_rules_changes(db: Database, max_states: int | None = None) -> list[str]:
    """Suspend every relationship whose logic may no longer hold in the current catalog; returns
    the ids suspended by this call (exactly those :func:`rules_changes` lists just before it).

    Covers PROPOSED / VERIFIED / ACTIVE relationships except negRisk partitions (their logic is
    enforced on-chain) and compares them with what they were checked against:

    * each member's rules fingerprint (question, rules text, resolution source, end date, event
      description, clarifications; ``RULES_FINGERPRINTS``) - a difference or a member missing
      from the catalog is noted as ``rules changed: <aliases>``. A clarification counts once it
      is stored (``catalog.refresh_clarifications``, run for ``rules_checked_members`` by every
      catalog sync and by a discovery run given a Gamma client);
    * the market set of every negRisk event it has members of (``NEGRISK_EVENT_MARKETS``) - a
      question added to the event may be an outcome it does not cover (the note names the event
      and the new markets); any other change of the set counts too;
    * the negRisk exhaustiveness check of ``check_relationship``, run again on the current
      catalog within ``max_states`` (pass ``strategy.max_states``, which discovery checked it
      with; None: ``enumerate_states``' default) - a claim that one of an event's questions must
      win that is no longer the event's complete v2 outcome set, or worlds too many to check.

    Any of these sets SUSPENDED with a ``rules changed: ...`` note and the details in
    ``verification[RULES_CHANGE]``. The relationship then needs a fresh verification (a
    discovery run that proposes it again verifies it again in place) or a person's approval /
    resume, which accepts the catalog state the suspension recorded while the catalog is still in
    it (later changes suspend it again). ``settle_rules_change`` decides that when the person
    activates it, else the next check does; a record the catalog has moved away from (an edit
    reverted before the person resumed it) is dropped, so the baseline governs again and a later
    return of the recorded state suspends it again too.

    A relationship auto_all approved (``AUTO_ALL_APPROVER``) also fails closed whenever one of
    its negRisk events lists an open market it does not cover: auto_all requires full coverage,
    so that market may have been added since - also before APAB recorded the event's market set,
    or while a previous version adopted it into that set (the note names it).

    Older rows: an LLM relationship (source ``llm:...``) saved before fingerprints were recorded
    has no baseline to compare with, so it fails closed - its fingerprints and market sets are
    recorded and it is suspended with a ``rules not recorded: ...`` note asking for a new
    verification or approval. Any other relationship without them gets the missing parts
    recorded without suspension.

    Reads only ``list_relationships`` / ``get_relationship`` / ``get_markets`` / ``get_event`` and
    writes only through compare-and-set ``save_relationship`` calls, so a change saved since the
    row was read (a person's ``apab rel reject`` / ``suspend`` / ``approve``, another process's
    check) is never overwritten: a write that keeps a relationship tradeable (an acceptance, a
    baseline recorded, a stale record dropped) then leaves it alone, and a suspension decides
    again on the stored row - nothing to do once it is no longer PROPOSED / VERIFIED / ACTIVE,
    else that row is suspended, its status notes kept. When a suspension still cannot be saved
    after ``_SAVE_ATTEMPTS`` tries, the check finishes the others and then raises
    ``RulesCheckNotSaved`` (fail closed: callers treat the check as not saved). Run it after every
    catalog sync and before loading relationships to trade.
    """
    suspended: list[str] = []
    unsaved: list[str] = []
    for a in _assess_rules(db, max_states):
        for _ in range(_SAVE_ATTEMPTS):
            if _save_rules_check(db, a):  # False: a suspension lost the race (the row changed since it was read)
                if a.suspend:
                    suspended.append(a.rel.id)
                    log.warning("relationship %s (%s) suspended: %s", a.rel.id, a.rel.title,
                                a.rel.verification[RULES_CHANGE]["note"])
                break
            fresh = db.get_relationship(a.rel.id)
            if fresh is None or not _rules_checked(fresh):
                break  # rejected, suspended or retired meanwhile (by a person or another check): theirs stands
            a = _assess(db, fresh, {}, max_states)  # decide again on the row as it is stored now
        else:
            if a.suspend:
                unsaved.append(a.rel.id)
                log.error("relationship %s: its rules-check suspension could not be saved (the row changed on "
                          "every attempt)", a.rel.id)
    if unsaved:
        raise RulesCheckNotSaved(suspended, unsaved)
    return suspended


def _save_rules_check(db: Database, a: _Assessment) -> bool:
    """Save what the rules check decided for one assessed relationship, as a compare-and-set
    against the row it read. False only when a suspension could not be saved (the row changed
    since); a write that keeps the relationship tradeable is simply dropped then."""
    rel, now, change = a.rel, a.now, a.change
    read = rel.updated_at
    if a.accepted:
        _accept_catalog(rel, now)
        if db.save_relationship(rel, expected_updated_at=read):
            log.info("relationship %s: the catalog changes since it was checked were accepted by %s",
                     rel.id, rel.approved_by)
        return True
    if not change:
        # The catalog is its baseline again, and a rules-change record left from a suspension
        # does not describe it (an edit reverted before a person resumed it): drop the record,
        # or a later return of the recorded state would count as accepted although nobody saw it.
        stale = rel.verification.pop(RULES_CHANGE, None) is not None
        if _record_missing(rel, now) or stale:
            db.save_relationship(rel, expected_updated_at=read)
        return True
    note = _change_note(change, now)
    _record_missing(rel, now)
    rel.verification[RULES_CHANGE] = {
        "at": utc_now_iso(), "note": note, "aliases": change.aliases, "events": change.events,
        "uncovered": change.uncovered, "problems": now.problems, "fingerprints": now.fingerprints,
        NEGRISK_EVENT_MARKETS: now.event_markets,
    }
    _status_note(rel, RelationshipStatus.SUSPENDED, note)
    return db.save_relationship(rel, expected_updated_at=read)


def _reopen_suspended_groups(db: Database) -> list[str]:
    """Forget (``Database.forget_seen``) the candidate group of every relationship
    :func:`check_rules_changes` suspended, once per suspension (``RULES_CHANGE[GROUP_REOPENED]``),
    so a run analyses that group again although its key may not have changed - a question added
    to a negRisk event outside a capped group, a legacy row, a failed exhaustiveness re-check -
    and a proposal of the relationship verifies it again in place. A person's suspension is left
    alone, and so is a relationship that changed after it was listed (compare-and-set). Returns
    the ids of the relationships whose group was queued again."""
    reopened: list[str] = []
    for rel in db.list_relationships(status=RelationshipStatus.SUSPENDED):
        change = rel.verification.get(RULES_CHANGE)
        key = rel.verification.get("group_key")
        if (_human_hold(rel) or not isinstance(change, dict) or change.get(GROUP_REOPENED)
                or not isinstance(key, str) or not key):
            continue
        db.forget_seen(key)
        db.forget_group_members(key)
        db.set_kv(REOPENED_KV + key, utc_now_iso())  # asked again even if another group held all its members
        change[GROUP_REOPENED] = utc_now_iso()
        if not db.save_relationship(rel, expected_updated_at=rel.updated_at):
            continue  # changed since it was listed (a person's decision wins); a re-proposal re-reads it
        reopened.append(rel.id)
    if reopened:
        log.info("discovery: the candidate groups of %d suspended relationship(s) are analysed again: %s",
                 len(reopened), ", ".join(reopened))
    return reopened


# --------------------------------------------------------------------------------------
# Proposal -> Relationship
# --------------------------------------------------------------------------------------


def canonical_constraints(constraints: Sequence[str], alias_to_cid: Mapping[str, str]) -> list[str]:
    """Sorted constraint texts with aliases replaced by condition ids (alias-independent)."""
    out: list[str] = []
    for c in constraints:
        try:
            text = to_text(parse_constraint(c))
        except DSLError:
            text = " ".join(c.split())
        out.append(_IDENT_RE.sub(lambda mo: alias_to_cid.get(mo.group(), mo.group()), text))
    return sorted(out)


def llm_relationship_id(alias_to_cid: Mapping[str, str], constraints: Sequence[str]) -> str:
    """"llm-" + sha1(sorted condition ids + canonical constraint text)[:16]."""
    payload = ",".join(sorted(alias_to_cid.values())) + "|" + "\n".join(
        canonical_constraints(constraints, alias_to_cid))
    return "llm-" + hashlib.sha1(payload.encode()).hexdigest()[:16]


def proposal_to_relationship(
    proposal: Mapping[str, Any], refs: Mapping[str, Market], source: str
) -> tuple[Relationship, list[str]]:
    """Build a PROPOSED relationship from one proposal; returns it and mapping problems."""
    problems: list[str] = []
    rms: list[RelationshipMarket] = []
    for item in proposal.get("markets", []):
        ref, alias = str(item.get("ref", "")).strip(), str(item.get("alias", "")).strip()
        m = refs.get(ref) or refs.get(ref.upper())
        if m is None:
            problems.append(f"unknown market ref {ref!r} (alias {alias!r})")
            rms.append(RelationshipMarket(alias, ""))
        else:
            rms.append(RelationshipMarket(alias, m.condition_id))
    alias_to_cid = {rm.alias: rm.condition_id for rm in rms}
    constraints = [str(c).strip() for c in proposal.get("constraints", []) if str(c).strip()]
    mapped = {rm.condition_id for rm in rms if rm.condition_id}
    event_ids = {m.event_id for m in refs.values() if m.condition_id in mapped}
    kind = RelationshipKind.INTRA_EVENT if len(event_ids) == 1 and not problems else RelationshipKind.CROSS_EVENT
    rel = Relationship(
        id=llm_relationship_id(alias_to_cid, constraints),
        kind=kind,
        title=str(proposal.get("title", "")).strip() or "LLM-proposed relationship",
        markets=rms,
        constraints=constraints,
        reasoning=str(proposal.get("reasoning", "")),
        risks=[str(r) for r in proposal.get("risks", [])],
        status=RelationshipStatus.PROPOSED,
        source=source,
    )
    return rel, problems


def _storable_legs(rel: Relationship) -> list[RelationshipMarket]:
    """Make a REJECTED relationship's legs storable (``relationship_markets`` has one row per
    alias: primary key (relationship id, alias)): of legs repeating an alias the first is kept,
    the others are dropped and named in its problems (``checks.problems``, ``checks.dropped_legs``)
    so the record says what the reply had. Returns the dropped legs. Only for a rejected one: a
    relationship that is not rejected never has its legs altered (it cannot repeat an alias:
    ``check_relationship`` rejects that)."""
    kept: dict[str, RelationshipMarket] = {}
    dropped: list[RelationshipMarket] = []
    for rm in rel.markets:
        if rm.alias in kept:
            dropped.append(rm)
        else:
            kept[rm.alias] = rm
    if not dropped:
        return dropped
    rel.markets = list(kept.values())
    checks = rel.verification.setdefault("checks", {})
    legs = [f"{rm.alias}={rm.condition_id or 'no id'}" for rm in dropped]
    checks["problems"] = _stored_problems([
        *list(checks.get("problems") or []),
        f"repeated alias(es): {len(dropped)} leg(s) not stored (the first leg of each alias is): {', '.join(legs)}"])
    checks["dropped_legs"] = [{"alias": rm.alias, "condition_id": rm.condition_id} for rm in dropped]
    return dropped


def _stored_problems(problems: list[str]) -> list[str]:
    """The problems saved with a relationship: at most ``MAX_STORED_PROBLEMS`` (a garbled reply
    can have one per alias). A longer list keeps its first and last ones - the per-alias problems
    come first, the checks of the whole relationship last - and says how many it leaves out."""
    if len(problems) <= MAX_STORED_PROBLEMS:
        return problems
    head = MAX_STORED_PROBLEMS // 2
    tail = MAX_STORED_PROBLEMS - head - 1
    return [*problems[:head], f"... and {len(problems) - head - tail} more problem(s)", *problems[-tail:]]


# --------------------------------------------------------------------------------------
# Tiers and costs
# --------------------------------------------------------------------------------------


def proposer_for(d: DiscoverySettings, tier: str) -> tuple[str, str]:
    """(model, effort) of the proposer of a group of ``tier``: the top proposer for TIER_TOP, the
    bulk proposer otherwise (effort "" = the model's default)."""
    if tier == TIER_TOP:
        return d.proposer_model, d.proposer_effort
    return d.bulk_proposer_model, d.bulk_proposer_effort


def split_purpose(purpose: str) -> tuple[str, str]:
    """llm_calls.purpose -> (purpose, tier): "propose:bulk" -> ("propose", "bulk"), "verify" -> ("verify", "")."""
    base, _, tier = purpose.partition(":")
    return base, tier


def utc_day_start_iso(now_ms: int) -> str:
    """Midnight UTC of ``now_ms``'s day in llm_calls.ts form (ts >= it: that day's calls)."""
    day = datetime.fromtimestamp(now_ms / 1000, tz=UTC).date()
    return f"{day.isoformat()}T00:00:00.000000Z"


def _now_ms() -> int:
    return int(time.time() * 1000)


def same_model(served: str, configured: str) -> bool:
    """Whether a call ``served`` by a model was asked of ``configured`` (a snapshot date or an
    option suffix of the served id aside, as ``llm.model_prices`` reads them)."""
    return served == configured or _price_key(served) == _price_key(configured)


def _usage_cost(row: Mapping[str, Any]) -> float:
    """API-equivalent USD of an ``llm_usage_groups`` row: the recorded estimates plus the tokens of
    rows recorded without one, priced now."""
    return float(row["api_cost_usd"] or 0.0) + estimate_cost(
        str(row["model"]), int(row["unpriced_input_tokens"] or 0), int(row["unpriced_output_tokens"] or 0))


def _call_cost(row: Mapping[str, Any]) -> float:
    """API-equivalent USD of one ``recent_llm_calls`` row."""
    if row["api_cost_usd"] is not None:
        return float(row["api_cost_usd"])
    return estimate_cost(str(row["model"]), int(row["input_tokens"] or 0), int(row["output_tokens"] or 0))


def llm_cost_since(db: Database, since_iso: str | None = None) -> float:
    """API-equivalent USD of every LLM call since ``since_iso`` (all of them when None)."""
    return sum(_usage_cost(r) for r in db.llm_usage_groups(since_iso))


def _recent_group_parts(db: Database, history: int = COST_HISTORY_CALLS,
                        model: str | None = None) -> dict[str, list[tuple[float, float]]]:
    """tier -> (proposer USD, verifier USD) of each recent sample of that tier, oldest first: a
    successful "propose:<tier>" call and the verifier calls right after it (see
    ``recent_group_costs``). ``model``: only samples whose proposer call that model answered
    (``llm.same_model``)."""
    out: dict[str, list[tuple[float, float]]] = {}
    tier, propose, verify = "", 0.0, 0.0

    def close() -> None:
        if tier:
            out.setdefault(tier, []).append((propose, verify))

    for row in db.recent_llm_calls(history):
        base, row_tier = split_purpose(str(row["purpose"]))
        if base == VERIFY and tier:
            verify += _call_cost(row)
            continue
        close()
        sample = base == PROPOSE and row_tier and row["ok"] and (model is None or same_model(str(row["model"]), model))
        tier, propose, verify = (row_tier, _call_cost(row), 0.0) if sample else ("", 0.0, 0.0)
    close()
    return out


def recent_group_costs(db: Database, history: int = COST_HISTORY_CALLS) -> dict[str, list[float]]:
    """tier -> API-equivalent USD of each recent group of that tier, oldest first: a successful
    "propose:<tier>" call plus the verifier calls right after it (the calls of one group are
    consecutive in a run). Groups whose proposer call failed cost nothing known and are left out.
    A group proposed by several runs (``proposer_runs``) is one sample per run: its verifier
    calls (inline mode) follow its last run, so the samples of the group sum to its cost."""
    return {tier: [p + v for p, v in parts] for tier, parts in _recent_group_parts(db, history).items()}


def call_cost(res: LLMResult, purpose: str) -> float:
    """API-equivalent USD of a call: its tokens x ``llm.MODEL_PRICES`` - or, when the backend
    reported no token counts, the conservative constant of its kind (FALLBACK_PROPOSER_TOKENS /
    FALLBACK_VERIFIER_TOKENS at the served model), never 0: the caps must not go blind."""
    if res.usage_known:
        return estimate_cost(res.model, res.input_tokens, res.output_tokens)
    tokens = FALLBACK_VERIFIER_TOKENS if split_purpose(purpose)[0] == VERIFY else FALLBACK_PROPOSER_TOKENS
    log.warning("%s reported no token counts for a %s call to %s: priced at %d input / %d output tokens",
                res.backend, purpose, res.model, *tokens)
    return estimate_cost(res.model, *tokens)


def fallback_group_cost(settings: Settings, tier: str, *, runs: int = 1, verify: bool = True) -> float:
    """Conservative cost of a group of ``tier`` before any was recorded (see
    FALLBACK_PROPOSER_TOKENS): ``runs`` proposer calls, plus - with ``verify`` (inline
    verification) - FALLBACK_PROPOSALS x num_verifiers verifier calls."""
    d = settings.discovery
    model, _ = proposer_for(d, tier)
    verifier_calls = FALLBACK_PROPOSALS * max(1, d.num_verifiers) if verify else 0
    return (max(1, runs) * estimate_cost(model, *FALLBACK_PROPOSER_TOKENS)
            + verifier_calls * estimate_cost(d.verifier_model, *FALLBACK_VERIFIER_TOKENS))


def estimate_group_cost(db: Database, settings: Settings, tier: str, *, runs: int = 1, verify: bool = True,
                        model: str | None = None) -> float:
    """API-equivalent USD a group of ``tier`` is expected to cost with ``runs`` proposer runs
    and, with ``verify`` (inline verification), its verifier calls: ``runs`` x the mean of the
    last COST_SAMPLE_GROUPS recorded samples of the tier (a sample: one proposer call plus the
    verifier calls after it; without ``verify`` the proposer call only), else
    ``fallback_group_cost``. With one run per group recorded this is the mean group cost; samples
    of groups proposed by several runs spread a group's verifier calls over its runs, so ``runs``
    times their mean is again a group's cost. ``model`` (the group's proposer): only that model's
    samples count - a tier's history of another model (a fork's Haiku calls before its Opus pass)
    says nothing of this one's cost; without any, the fallback (priced at the tier's model)."""
    samples = _recent_group_parts(db, model=model).get(tier, [])[-COST_SAMPLE_GROUPS:]
    if not samples:
        return fallback_group_cost(settings, tier, runs=runs, verify=verify)
    per_run = sum(p + (v if verify else 0.0) for p, v in samples) / len(samples)
    return max(1, runs) * per_run


def estimate_call_cost(db: Database, purposes: Sequence[str], fallback: float) -> float:
    """Mean API-equivalent USD of the last COST_SAMPLE_GROUPS successful calls of the first of
    ``purposes`` that has any recorded, else ``fallback``."""
    rows = db.recent_llm_calls(COST_HISTORY_CALLS)
    for purpose in purposes:
        costs = [_call_cost(r) for r in rows if r["purpose"] == purpose and r["ok"]][-COST_SAMPLE_GROUPS:]
        if costs:
            return sum(costs) / len(costs)
    return fallback


class CostTracker:
    """API-equivalent cost of one discovery (or compare) run against the discovery cost caps:
    ``max_cost_usd_per_run`` for the run, ``max_cost_usd_per_day`` for the UTC day's calls of all
    runs (read from llm_calls, so concurrent runs count). A cap of 0 is no cap."""

    def __init__(self, db: Database, settings: Settings):
        self.db = db
        self.settings = settings
        self.run_usd = 0.0
        self.by_tier: dict[str, float] = {}

    def add(self, usd: float, tier: str = "") -> None:
        self.run_usd += usd
        if tier:
            self.by_tier[tier] = self.by_tier.get(tier, 0.0) + usd

    def day_usd(self, now_ms: int | None = None) -> float:
        """The UTC day's API-equivalent USD so far, all runs."""
        return llm_cost_since(self.db, utc_day_start_iso(_now_ms() if now_ms is None else now_ms))

    def would_pass(self, estimate: float, what: str = "the next group") -> tuple[str, str] | None:
        """(cap, why) of the first cap that ``estimate`` more USD would pass, else None."""
        return self._check(estimate, what)

    def reached(self) -> tuple[str, str] | None:
        """(cap, why) of the first cap the run or the day has reached already, else None."""
        return self._check(None, "")

    def _check(self, estimate: float | None, what: str) -> tuple[str, str] | None:
        d = self.settings.discovery
        caps = ((RUN_CAP, d.max_cost_usd_per_run, "this run", lambda: self.run_usd),
                (DAY_CAP, d.max_cost_usd_per_day, "today (UTC, all runs)", self.day_usd))
        for name, cap, scope, spent in caps:
            if cap <= 0:
                continue
            total = spent()
            if estimate is None and total >= cap:
                return name, f"{name} {cap:.2f} USD reached: {scope} {total:.4f} USD (API-equivalent)"
            if estimate is not None and total + estimate > cap:
                return name, (f"{name} {cap:.2f} USD: {scope} {total:.4f} + {what} ~{estimate:.4f} USD "
                              "(API-equivalent) would pass it")
        return None


def _summary_purpose_rows(rows: Iterable[Mapping[str, Any]]) -> dict[str, Any]:
    counters = ("calls", "failures", "input_tokens", "output_tokens")
    out: dict[str, Any] = {k: 0 for k in counters} | {"cost_usd": 0.0, "api_cost_usd": 0.0, "rows": []}
    for r in rows:
        purpose, tier = split_purpose(str(r["purpose"]))
        item: dict[str, Any] = {"purpose": purpose, "tier": tier, "model": str(r["model"])}
        item |= {k: int(r[k] or 0) for k in counters}
        item |= {"cost_usd": float(r["cost_usd"] or 0.0), "api_cost_usd": _usage_cost(r)}
        out["rows"].append(item)
        for k in (*counters, "cost_usd", "api_cost_usd"):
            out[k] += item[k]
    out["rows"].sort(key=lambda i: (i["purpose"], i["tier"], i["model"]))
    return out


def llm_usage_summary(db: Database, now_ms: int | None = None) -> dict[str, Any]:
    """LLM calls by purpose, tier and model, for the UTC day of ``now_ms`` (default now) and in total.

    ``{"today": part, "total": part}``, each part ``{"since": ISO or None, "calls", "failures",
    "input_tokens", "output_tokens", "cost_usd" (billed: 0 on a subscription), "api_cost_usd"
    (API-equivalent: tokens x llm.MODEL_PRICES, whatever the backend), "rows": [{"purpose",
    "tier", "model", and the same counters}]}``. purpose "propose" / "verify" / "compare" (tier
    "top" / "bulk" for proposer calls, "" for verifier calls and calls made before tiers existed).
    Calls recorded before the API-equivalent cost was stored are priced from their tokens."""
    since = utc_day_start_iso(_now_ms() if now_ms is None else now_ms)
    today = _summary_purpose_rows(db.llm_usage_groups(since))
    total = _summary_purpose_rows(db.llm_usage_groups(None))
    return {"today": {"since": since, **today}, "total": {"since": None, **total}}


def _proposal_ids(proposals: Sequence[Any], refs: Mapping[str, Market], source: str) -> list[str]:
    """Relationship ids (``llm_relationship_id``: condition ids + canonical constraints) of a
    reply's proposals, in order, without repeats."""
    ids: list[str] = []
    for proposal in proposals:
        try:
            rel_id = proposal_to_relationship(proposal, refs, source)[0].id
        except Exception:  # a malformed proposal has no id; its processing reports it
            continue
        if rel_id not in ids:
            ids.append(rel_id)
    return ids


def _proposal_id(proposal: Any, refs: Mapping[str, Market], source: str) -> str | None:
    """The relationship id of one proposal (None: malformed, it has none)."""
    try:
        return proposal_to_relationship(proposal, refs, source)[0].id
    except Exception:
        return None


def _budget_attempts(raw: str | None) -> int:
    """Replies of a group that used up their work budget so far (``BUDGET_ATTEMPTS_KV``)."""
    try:
        return max(0, int(raw or 0))
    except ValueError:
        return 0


# --------------------------------------------------------------------------------------
# Run
# --------------------------------------------------------------------------------------


def event_markets_for(db: Database, rel: Relationship, markets: Mapping[str, Market]) -> dict[str, list[Market]]:
    """event id -> every catalog market of the event (closed ones included), for the events of
    the relationship's members found in ``markets`` (keyed by condition id): what the verifier
    prompt lists and the negRisk exhaustiveness check needs."""
    ids = {markets[rm.condition_id].event_id for rm in rel.markets if rm.condition_id in markets}
    return {eid: db.markets_for_event(eid) for eid in sorted(ids) if eid}


def _template_usable(tpl: Mapping[str, Any], required: int) -> bool:
    """A stored verdict template that may be reused: not in conflict, and "invalid", or "valid"
    from at least ``required`` (num_verifiers) unanimous verifiers."""
    if tpl.get("conflict"):
        return False
    if tpl.get("verdict") == "invalid":
        return True
    return tpl.get("verdict") == "valid" and int(tpl.get("verifiers") or 0) >= required


def _verdict_summary(outcome: str, verdicts: Sequence[Mapping[str, Any]]) -> str:
    """One line on a complete automated verifier outcome, for the template's data."""
    text = f"{outcome}: {len(verdicts)} verifier call(s)"
    dissent = next((v for v in verdicts if not _accepts(v)), None)
    if dissent is not None:
        why = str(dissent.get("counterexample") or "").strip() or "; ".join(str(i) for i in dissent.get("issues") or [])
        text += f"; dissent ({dissent.get('verdict')}, {dissent.get('confidence')} confidence): {' '.join(why.split())}"
    return text[:MAX_SUMMARY_NOTES]


def suspend_template_inheritors(db: Database, key: str, note: str) -> list[str]:
    """Suspend every VERIFIED / ACTIVE relationship whose verdict was reused from the verdict
    template ``key`` (``verification[TEMPLATE_OF]["key"] == key``), with the status note
    ``note`` (by ``AUTOMATION``) and ``verification[TEMPLATE_SUSPENDED]`` = {"at", "key", "note"}.
    Compare-and-set: a row changed since it was read is read again and suspended only while it
    is still VERIFIED / ACTIVE and still inherits ``key`` (a person's decision in between, e.g. a
    rejection or suspension, stands). Returns the ids suspended, sorted. ``apab discover verify``
    queues them for a verification of their own."""
    out: list[str] = []
    for rel in db.list_relationships(status=_REUSE_HOLDERS):
        for _ in range(_SAVE_ATTEMPTS):
            info = rel.verification.get(TEMPLATE_OF)
            if rel.status not in _REUSE_HOLDERS or not isinstance(info, dict) or info.get("key") != key:
                break
            read = rel.updated_at
            rel.verification[TEMPLATE_SUSPENDED] = {"at": utc_now_iso(), "key": key, "note": note}
            _status_note(rel, RelationshipStatus.SUSPENDED, note)
            if db.save_relationship(rel, expected_updated_at=read):
                out.append(rel.id)
                log.warning("relationship %s (%s) suspended: %s", rel.id, rel.title, note)
                break
            fresh = db.get_relationship(rel.id)
            if fresh is None:
                break
            rel = fresh
    return sorted(out)


def template_suspended(rel: Relationship) -> bool:
    """``rel`` is SUSPENDED because the verdict template it inherited was found in disagreement
    (``suspend_template_inheritors``), not by a person (``_human_hold``): it needs a verification
    of its own (``apab discover verify`` queues it)."""
    return (rel.status is RelationshipStatus.SUSPENDED and isinstance(rel.verification.get(TEMPLATE_SUSPENDED), dict)
            and not _human_hold(rel))


@dataclass
class _Decision:
    """The verification outcome of one relationship (``_Session.decide``)."""

    status: RelationshipStatus
    # (template key, "valid" | "invalid", verdicts) of a complete automated verifier outcome, to
    # store as the verdict template once the relationship is saved; None: nothing to store
    template: tuple[str, str, list[dict[str, Any]]] | None = None


class _Session:
    """The LLM-calling, verifying and saving pieces shared by a discovery run (``_Runner``) and
    on-demand verification (``apab.discovery.verify``): one call budget
    (``max_llm_calls_per_run``), the cost caps (``CostTracker``), the usage-limit stop, the
    verifier calls, verdict-template reuse and audits, the approval rules and compare-and-set
    saves. ``report`` is the run's report: it must have the attributes ``llm_calls``,
    ``budget_exhausted``, ``cost_cap``, ``usage_limit_reached``, ``cost_usd``, ``cost_by_tier``,
    ``errors``, ``template_reused``, ``template_audited``, ``template_disagreed`` and
    ``suspended_by_audit`` (``DiscoveryReport`` and ``verify.VerifyReport`` have them)."""

    def __init__(self, db: Database, settings: Settings, backend: LLMBackend, report: Any,
                 gamma: ClarificationSource | None = None, *, clock: Callable[[], datetime] | None = None):
        self.db = db
        self.settings = settings
        self.backend = backend
        self.report = report
        self.gamma = gamma
        self.budget = max(0, settings.discovery.max_llm_calls_per_run)
        self.costs = CostTracker(db, settings)
        self.tier = ""  # of the group / relationship being worked on: its calls count for it
        self.clock = clock or (lambda: datetime.now(UTC))
        self._slots: asyncio.Semaphore | None = None  # discovery.max_parallel_calls calls in flight
        # False (the judge of a past window): the verifier prompt says nothing about the markets'
        # state of today (``build_verifier_prompt(market_state=False)``)
        self.market_state = True
        # A block appended to the verifier's user message ("" = none: the prompt is unchanged);
        # the recheck after a conflict (``verify.recheck_conflicts``) shows the other side's finding
        self.prompt_extra = ""

    def stop(self, reason: str, message: str, resume_after: str | None = None) -> _StopRun:
        """The _StopRun to raise for ``reason`` (STOP_*), recorded in the report."""
        self.report.stop_reason = reason
        self.report.resume_after = resume_after
        return _StopRun(message, reason, resume_after)

    def window_check(self, needed: int) -> None:
        """Stop (STOP_WINDOW) when ``needed`` more calls would pass ``max_calls_per_window`` calls in
        the last ``window_hours`` (every call in llm_calls, all processes); ``resume_after`` is when
        enough of the oldest calls have left the window."""
        d = self.settings.discovery
        cap = d.max_calls_per_window
        if cap <= 0:
            return
        window = timedelta(hours=d.window_hours)
        now = datetime.now(UTC)
        recent = self.db.llm_calls_since((now - window).strftime("%Y-%m-%dT%H:%M:%S.%fZ"))
        if len(recent) + needed <= cap:
            return
        resume: str | None = None
        drop = len(recent) + needed - cap  # this many of the oldest calls must leave the window first
        if needed <= cap and 0 < drop <= len(recent):
            oldest = _parse_iso(recent[drop - 1])
            if oldest is not None:
                resume = (oldest + window).strftime("%Y-%m-%dT%H:%M:%SZ")
        raise self.stop(STOP_WINDOW, f"call window budget: {len(recent)} calls in the last {d.window_hours:g} h, "
                                     f"{needed} more would pass max_calls_per_window {cap}", resume)

    def slots(self) -> asyncio.Semaphore:
        if self._slots is None:
            self._slots = asyncio.Semaphore(max(1, self.settings.discovery.max_parallel_calls))
        return self._slots

    async def call(self, *, system: str, prompt: str, schema: dict[str, Any], model: str, effort: str,
                   purpose: str, tier: str | None = None) -> LLMResult:
        """One budgeted, recorded LLM call (``tier``: whose cost it is, default ``self.tier``).
        Raises _StopRun on budget/usage limit, the call window or a reached cost cap, LLMError
        otherwise. The result's ``call_id`` is its llm_calls row."""
        if self.report.usage_limit_reached:  # another call in flight hit it: do not start more
            raise _StopRun("usage limit reached", STOP_USAGE_LIMIT, self.report.resume_after)
        if self.report.llm_calls >= self.budget:
            self.report.budget_exhausted = True
            raise self.stop(STOP_CALL_BUDGET, f"LLM call budget of {self.budget} per run exhausted")
        reached = self.costs.reached()
        if reached is not None:
            self.report.cost_cap = reached[0]
            raise self.stop(STOP_COST_CAP, f"cost cap: {reached[1]}")
        self.window_check(1)
        self.report.llm_calls += 1
        try:
            res = await self.backend.complete_json(system=system, prompt=prompt, schema=schema, model=model,
                                                   effort=effort, purpose=purpose)
        except UsageLimitReached as exc:
            self._record_failure(model, purpose, exc)
            self.report.usage_limit_reached = True
            retry = exc.retry_after
            raise self.stop(STOP_USAGE_LIMIT, f"usage limit reached: {exc}"
                            + (f" (the backend says it resets at {retry})" if retry else ""), retry) from exc
        except LLMError as exc:
            self._record_failure(model, purpose, exc)
            raise
        except Exception as exc:  # any other backend failure fails this group only, never the run
            self._record_failure(model, purpose, exc)
            raise LLMError(f"{type(exc).__name__}: {exc}") from exc
        usd = call_cost(res, purpose)
        self.costs.add(usd, self.tier if tier is None else tier)
        self.report.cost_usd = self.costs.run_usd
        self.report.cost_by_tier = dict(self.costs.by_tier)
        res.call_id = self.db.record_llm_call(res.backend, res.model, purpose, input_tokens=res.input_tokens,
                                              output_tokens=res.output_tokens, cost_usd=res.cost_usd, ok=True,
                                              api_cost_usd=usd)
        return res

    def _record_failure(self, model: str, purpose: str, exc: BaseException) -> None:
        # The tokens of a failed call are not known: it is recorded at no cost.
        self.db.record_llm_call(getattr(self.backend, "name", "?"), model, purpose, ok=False,
                                error=f"{type(exc).__name__}: {exc}"[:500], api_cost_usd=0.0)

    def precheck_verifiers(self, rel: Relationship) -> None:
        """Before the verifier calls of one relationship (on-demand verification): stop
        (_StopRun) when the call budget cannot take ``num_verifiers`` more calls, or when their
        estimated cost (``num_verifiers`` x the mean recent verifier call, else
        FALLBACK_VERIFIER_TOKENS at ``verifier_model``) would pass a cost cap."""
        d = self.settings.discovery
        needed = max(1, d.num_verifiers)
        left = self.budget - self.report.llm_calls
        if left < needed:
            self.report.budget_exhausted = True
            raise self.stop(STOP_CALL_BUDGET,
                            f"LLM call budget too small for another verification ({needed} calls needed, {left} left)")
        estimate = needed * estimate_call_cost(self.db, (VERIFY,),
                                               estimate_cost(d.verifier_model, *FALLBACK_VERIFIER_TOKENS))
        passed = self.costs.would_pass(estimate, f"verifying {rel.id}")
        if passed is not None:
            self.report.cost_cap = passed[0]
            raise self.stop(STOP_COST_CAP, f"cost cap: {passed[1]}; the remaining relationships wait for a later run")
        self.window_check(needed)

    async def verify(self, rel: Relationship, markets: Mapping[str, Market], events: Mapping[str, Event],
                     event_markets: Mapping[str, Sequence[Market]]) -> list[dict[str, Any]]:
        """Run verifiers until one is not valid (or all are). Raises _Incomplete / _StopRun."""
        d = self.settings.discovery
        system = verifier_system(d.verifier_notes)
        schema = verdict_schema(d.verifier_notes)  # VERDICT_SCHEMA itself without "arrow_test" and "cases"
        prompt = build_verifier_prompt(rel, markets, events, event_markets,
                                       now=prompt_time(d.verifier_notes, self.clock()), market_state=self.market_state)
        if self.prompt_extra:
            prompt += "\n\n" + self.prompt_extra
        verdicts: list[dict[str, Any]] = []
        for i in range(max(1, d.num_verifiers)):
            try:
                res = await self.call(system=system, prompt=prompt, schema=schema,
                                      model=d.verifier_model, effort=d.verifier_effort, purpose=VERIFY)
            except LLMError as exc:
                raise _Incomplete(f"verifier {i + 1} failed for {rel.id}: {exc}") from exc
            # with the notes: a "valid" without full, passing arrow tests, or with a case that breaks
            # the constraints, is taken as "uncertain"
            data = res.data if schema is VERDICT_SCHEMA else check_verdict(res.data, rel, d.verifier_notes)
            verdicts.append({**data, "model": res.model, "backend": res.backend})
            if not _accepts(data):
                break  # one dissent is enough to reject; save the remaining calls
        return verdicts

    def _approval(self, rel: Relationship, markets: Mapping[str, Market], verdicts: Sequence[Mapping[str, Any]],
                  event_markets: Mapping[str, Sequence[Market]], events: Mapping[str, Event]) -> RelationshipStatus:
        """The status of a relationship every verifier accepted: VERIFIED, or ACTIVE under
        ``auto_all`` when ``auto_activation_blockers`` finds nothing (``approved_by`` set)."""
        if self.settings.discovery.approval_mode != "auto_all":
            return RelationshipStatus.VERIFIED
        blockers = auto_activation_blockers(rel, markets, verdicts, event_markets, events)
        if blockers:
            rel.verification["auto_activation_blocked"] = blockers
            log.info("relationship %s needs a human approval: %s", rel.id, "; ".join(blockers))
            return RelationshipStatus.VERIFIED
        rel.approved_by = AUTO_ALL_APPROVER
        rel.approved_at = utc_now_iso()
        return RelationshipStatus.ACTIVE

    def _reuse(self, rel: Relationship, key: str, tpl: Mapping[str, Any], *, writes: bool = True) -> _Decision:
        """Take the verdict of the template ``key`` for ``rel`` (no LLM call). ``writes`` False:
        the reuse counter is not bumped (a decide-only verification writes nothing)."""
        data = tpl.get("data") if isinstance(tpl.get("data"), dict) else {}
        rel.verification[TEMPLATE_OF] = {
            "key": key, "relationship_id": tpl.get("relationship_id"), "verdict": tpl.get("verdict"),
            "verifiers": tpl.get("verifiers"), "summary": str(data.get("summary") or ""), "at": utc_now_iso(),
        }
        if writes:
            bump_counter(self.db, "reused")
        self.report.template_reused += 1
        log.info("relationship %s: verdict %s reused from template %s (relationship %s)", rel.id, tpl.get("verdict"),
                 key, tpl.get("relationship_id"))
        if tpl.get("verdict") != "valid":
            return _Decision(RelationshipStatus.REJECTED)
        if self.settings.discovery.approval_mode == "auto_all":
            rel.verification["auto_activation_blocked"] = [
                f"verdict reused from template {key} (relationship {tpl.get('relationship_id')}); needs its own "
                "verification for automatic activation"]
        return _Decision(RelationshipStatus.VERIFIED)

    def _compare_with_template(self, rel: Relationship, key: str, tpl: Mapping[str, Any], outcome: str,
                               audit: bool, *, writes: bool = True) -> None:
        """A complete automated outcome for a relationship whose template ``tpl`` exists: record
        the comparison (``TEMPLATE_AUDIT``) and, on disagreement, mark the template in conflict and
        suspend every relationship that inherited its verdict. ``writes`` False (a decide-only
        verification): the comparison is recorded on ``rel`` (in memory) only - no counter, no
        conflict mark, no suspension."""
        agreed = outcome == tpl.get("verdict")
        rel.verification[TEMPLATE_AUDIT] = {
            "key": key, "audit": audit, "template_verdict": tpl.get("verdict"),
            "template_relationship": tpl.get("relationship_id"), "verdict": outcome, "agreed": agreed,
            "at": utc_now_iso(),
        }
        if not writes:
            return
        if audit:
            bump_counter(self.db, "audited")
            self.report.template_audited += 1
            if agreed:
                bump_counter(self.db, "agreed")
        if agreed:
            return
        note = (f"{AUDIT_NOTE}: template {key} said {tpl.get('verdict')} (relationship {tpl.get('relationship_id')}), "
                f"a verification of {rel.id} says {outcome}")
        if not tpl.get("conflict"):  # a template already in conflict is out of reuse (and was noted) already
            bump_counter(self.db, "disagreed")
            self.report.template_disagreed += 1
            self.db.mark_verdict_template_conflict(key, note)
        suspended = suspend_template_inheritors(self.db, key, note)  # idempotent: also any one missed before
        self.report.suspended_by_audit.extend(suspended)
        log.warning("verdict template %s: %s; no further reuse; %d inheriting relationship(s) suspended", key, note,
                    len(suspended))

    async def decide(self, rel: Relationship, markets: Mapping[str, Market], events: Mapping[str, Event],
                     event_markets: Mapping[str, Sequence[Market]], *, precheck: bool = False,
                     writes: bool = True) -> _Decision:
        """Verify a relationship that passed the deterministic checks; records the verdicts (or
        the template it inherited) in ``rel.verification`` and returns the status to save.

        With ``discovery.template_reuse``: its template (``templates.template_key``, recorded as
        ``TEMPLATE_KEY``) is looked up first. A usable one (``_template_usable``) is reused - no
        LLM call; "invalid" -> REJECTED, "valid" -> VERIFIED (never ACTIVE: an auto_all blocker
        says why), ``TEMPLATE_OF`` records the source - unless ``templates.audit_selected``
        picks this relationship for an audit: then it is verified for real like any other. A real
        verification whose outcome differs from an existing template (an audit, or a template not
        usable for reuse) marks the template in conflict and suspends its inheritors
        (``suspend_template_inheritors``). A real verification is always complete ("valid": all
        ``num_verifiers`` accepted; "invalid": a dissent - "uncertain" and low confidence
        included), and ``_Decision.template`` asks the caller to store it once the relationship is
        saved. ``precheck``: ``precheck_verifiers`` before the verifier calls. ``writes`` False
        (decide only: a verification from the observer's requests or ``apab discover judge``):
        nothing but the ``llm_calls`` rows is written - no template counter, conflict mark or
        suspension of inheritors. Raises _Incomplete / _StopRun as ``verify`` does."""
        d = self.settings.discovery
        required = max(1, d.num_verifiers)
        key: str | None = None
        tpl: dict[str, Any] | None = None
        audit = False
        if d.template_reuse:
            try:
                key = template_key(rel, markets, events, event_markets=event_markets)
            except Exception as exc:  # never fatal: verified for real, and no template is written
                log.error("relationship %s: no template key (%s: %s); verified without template reuse", rel.id,
                          type(exc).__name__, exc)
        if key is not None:
            rel.verification[TEMPLATE_KEY] = key
            tpl = self.db.get_verdict_template(key)
            if tpl is not None and _template_usable(tpl, required):
                if not audit_selected(rel.id, key, d.template_audit_share):
                    return self._reuse(rel, key, tpl, writes=writes)
                audit = True
                log.info("relationship %s: template %s reuse audited (verified for real)", rel.id, key)
        if precheck:
            self.precheck_verifiers(rel)
        verdicts = await self.verify(rel, markets, events, event_markets)
        rel.verification["verdicts"] = verdicts
        rel.verification["verifiers_required"] = required
        valid = len(verdicts) == required and all(_accepts(v) for v in verdicts)
        outcome = "valid" if valid else "invalid"
        if key is not None and tpl is not None:
            self._compare_with_template(rel, key, tpl, outcome, audit, writes=writes)
        status = self._approval(rel, markets, verdicts, event_markets, events) if valid else RelationshipStatus.REJECTED
        return _Decision(status, (key, outcome, verdicts) if key is not None else None)

    def store_template(self, rel: Relationship, decision: _Decision) -> None:
        """Write (or refresh) the verdict template of a saved relationship's complete automated
        outcome (``decision.template``; nothing else ever writes one). A template in conflict is
        left as it is - out of reuse for good, with the verdict and the disagreements it holds.

        Atomic against other processes (``Database.store_verdict_template``): when the stored
        template holds the other verdict - typically written by another ``apab discover verify``
        / ``discover llm`` while this relationship's verifiers ran, so ``decide`` saw no template
        to compare with - it is never overwritten: the two real verdicts disagree, so the template
        is flagged in conflict and every relationship that inherited it is suspended, as an audit
        disagreement does (counters, ``report.template_disagreed``, ``suspended_by_audit``).

        A relationship saved with a REUSED verdict (no ``decision.template``) is checked once more
        after its save: when its template went into conflict meanwhile (an audit elsewhere swept
        the inheritors before this one was saved), it is suspended like the others."""
        if decision.template is None:
            info = rel.verification.get(TEMPLATE_OF)
            if decision.status in _REUSE_HOLDERS and isinstance(info, dict) and info.get("key"):
                tpl = self.db.get_verdict_template(str(info["key"]))
                if tpl is not None and tpl.get("conflict"):
                    conflicts = (tpl.get("data") or {}).get("conflicts") or [{}]
                    note = str(conflicts[-1].get("note") or f"{AUDIT_NOTE}: template {info['key']} in conflict")
                    self.report.suspended_by_audit.extend(suspend_template_inheritors(self.db, str(info["key"]), note))
            return
        key, outcome, verdicts = decision.template
        data = {
            "summary": _verdict_summary(outcome, verdicts),
            "verdicts": [{k: v.get(k) for k in ("verdict", "confidence", "model", "backend")} for v in verdicts],
            "models": sorted({str(v.get("model")) for v in verdicts}),
            "verifier_notes": list(self.settings.discovery.verifier_notes),
            "num_verifiers": max(1, self.settings.discovery.num_verifiers),
            "title": rel.title,
        }
        other = "invalid" if outcome == "valid" else "valid"
        note = (f"{AUDIT_NOTE}: template {key} said {other} (written while {rel.id} was being verified), a "
                f"verification of {rel.id} says {outcome}")
        result = self.db.store_verdict_template(key, outcome, rel.id, len(verdicts), data, note)
        if result != "disagreed":
            return
        bump_counter(self.db, "disagreed")
        self.report.template_disagreed += 1
        suspended = suspend_template_inheritors(self.db, key, note)
        self.report.suspended_by_audit.extend(suspended)
        log.warning("verdict template %s: %s; no further reuse; %d inheriting relationship(s) suspended", key, note,
                    len(suspended))
        # Record the comparison on the relationship too (best effort: a change saved since wins).
        rel.verification[TEMPLATE_AUDIT] = {
            "key": key, "audit": False, "template_verdict": other, "template_relationship": None, "verdict": outcome,
            "agreed": False, "at": utc_now_iso(), "note": "the template was written while this one was verified",
        }
        self.db.save_relationship(rel, expected_updated_at=rel.updated_at)

    def save(self, rel: Relationship, status: RelationshipStatus, *, expected_updated_at: str | None,
             what: str) -> bool:
        """Save ``rel`` with ``status``: compare-and-set against the row read before the LLM calls
        (``expected_updated_at``; None: insert only). A change saved since - a person's ``apab rel
        reject`` / ``approve`` / ``resume`` / ``suspend``, the monitor's suspension, another
        process - wins: nothing is written, ``report.errors`` says so (``what``: how the row
        changed, e.g. "changed while it was being verified again") and False is returned."""
        rel.status = status
        if expected_updated_at is not None:
            saved = self.db.save_relationship(rel, expected_updated_at=expected_updated_at)
        else:
            saved = self.db.save_relationship(rel, insert_only=True)
        if not saved:
            current = self.db.get_relationship(rel.id)
            msg = (f"{rel.id} {what} (now {current.status if current is not None else 'gone'}); this run's result"
                   f" ({status}) was not saved")
            self.report.errors.append(msg)
            log.warning("relationship %s", msg)
        return saved


def reverification_due(old: Relationship, markets: Mapping[str, Market],
                       events: Mapping[str, Event]) -> str | None:
    """Why an existing relationship that was proposed again - by an LLM proposer or found again
    by the code ladders (``ladders.build_code_ladders``) - must be checked and verified again
    (None: it is a duplicate): its members' rules or the market sets of its negRisk events
    changed since it was checked (``markets`` / ``events``: the current catalog), or
    ``check_rules_changes`` (or a template audit) suspended it - never when it is retired or a
    person suspended / rejected it."""
    if old.status is RelationshipStatus.RETIRED or _human_hold(old):
        return None
    stored = old.verification.get(RULES_FINGERPRINTS)
    if isinstance(stored, dict) and stored:
        if _changed_aliases(old, stored, member_fingerprints(old, markets, events)):
            return "its markets' rules changed"
        sets = old.verification.get(NEGRISK_EVENT_MARKETS)
        current = negrisk_event_markets(old, markets, events)
        if isinstance(sets, dict) and _event_market_changes(sets, current):
            return "the markets of its negRisk event(s) changed"
    if old.status is RelationshipStatus.SUSPENDED:  # by automation (not a person's hold, see above)
        return "it was suspended until checked again"
    return None  # unchanged (or saved before fingerprints existed: nothing to compare with)


@dataclass
class _Prepared:
    """A candidate group ready for its proposer calls (``_Runner._prepare``)."""

    group: CandidateGroup
    markets: list[Market]
    events: dict[str, Event]
    tier: str
    runs: int
    model: str  # the configured proposer model
    members: dict[str, str]  # condition id -> rules hash
    estimate: float  # API-equivalent USD expected
    event_id: int = 0  # proposer_events.id once asked


class _Runner(_Session):
    """One discovery run (``run_discovery``): candidate groups -> proposer runs -> checks ->
    inline verification or PROPOSED (``verify_mode``)."""

    deadline: datetime | None = None  # discovery.stop_at_utc / --until: nothing new is started at or after it

    def deadline_check(self, what: str) -> None:
        """Stop (STOP_DEADLINE) once the run's stop time is reached: ``what`` is not started (it
        stays unseen and a later run takes it up; calls already under way finish)."""
        if self.deadline is not None and _now_ms() >= int(self.deadline.timestamp() * 1000):
            raise self.stop(STOP_DEADLINE, f"stop time {self.deadline.strftime('%Y-%m-%dT%H:%MZ')} reached: "
                                           f"{what} not started; a later run goes on")

    def _reverification_due(self, old: Relationship, markets: Mapping[str, Market],
                            events: Mapping[str, Event]) -> str | None:
        return reverification_due(old, markets, events)

    async def process_proposal(self, proposal: Mapping[str, Any], refs: Mapping[str, Market],
                               events: Mapping[str, Event], group: CandidateGroup, source: str,
                               work: WorkBudget | None = None, proposer: Mapping[str, Any] | None = None,
                               *, on_found: Callable[[str], None] | None = None, level: str = SPLIT_TOP,
                               split: Mapping[str, Any] | None = None) -> list[str]:
        """Check, verify (``verify_mode`` "inline") and save one proposal; under "on_demand" one
        that passes the checks is saved PROPOSED without verifier calls. Returns the relationship
        ids it became - its own (a duplicate's too: the caller records who proposed it,
        ``Database.add_provenance``), or its pieces' when it was split - and calls ``on_found``
        with each as soon as it is processed. Raises _Incomplete / _StopRun, and
        WorkBudgetExhausted when ``work`` (the replies' budget) ran out before it was checked
        (nothing saved). ``proposer``: who proposed it ({PROPOSER_TIER, PROPOSER_MODEL, ...}),
        saved in its verification record.

        A proposal with more feasible worlds than the solver enumerates (``strategy.max_states``:
        a limit of the solver, not of validity - any subset of its constraint lines still holds) is
        not rejected whole but split (``split_proposal``): into its connected components (markets
        joined by a constraint line naming both), and a component still over the limit into one
        relationship per constraint line; each piece then goes through every check on its own (a
        single line over the limit is rejected; a proposal with an unknown market ref
        is never split). The pieces record ``SPLIT_OF`` (the
        whole proposal's id) and ``SPLIT`` ("component" / "constraint"). A proposal within the
        limit is processed whole."""
        rel, problems = proposal_to_relationship(proposal, refs, source)
        markets = {m.condition_id: m for m in refs.values()}
        old = self.db.get_relationship(rel.id)
        enumerated: StateSpace | BaseException | None = None
        # a proposal naming a market ref the group does not have is rejected whole, never split
        # (the benchmark scoring dropped such a proposal whole too: benchmark.parse_claim)
        if level != SPLIT_LINE and not problems and (old is None or _rejected_for_worlds(old)):
            over, enumerated = _world_limit(rel, markets, self.settings, work)
            if over:
                return await self._split(proposal, refs, events, group, source, work, proposer, on_found=on_found,
                                         level=level, split_of=(split or {}).get(SPLIT_OF) or rel.id)
        why = self._reverification_due(old, markets, events) if old is not None else None
        if old is not None and why is None:
            self.report.duplicates += 1
            log.info("proposal %s already in the database; skipped", rel.id)
            self._piece_done(split)
            if on_found is not None:
                on_found(rel.id)
            return [rel.id]
        event_markets = event_markets_for(self.db, rel, markets)
        problems += check_relationship(rel, markets, self.settings, event_markets=event_markets, events=events,
                                       work=work, enumerated=enumerated)
        if str(proposal.get("confidence", "")) == "low":
            problems.append("proposer confidence is low")
        notes = relationship_risk_notes(rel, markets)
        rel.verification = {
            "group_key": group.key,
            "group_reason": group.reason,
            **(proposer or {}),
            **(split or {}),
            "proposal": {"edge_cases": list(proposal.get("edge_cases", [])),
                         "confidence": proposal.get("confidence"),
                         "refs": {ref: m.condition_id for ref, m in refs.items()}},
            "checks": {"problems": _stored_problems(problems), "risk_notes": notes},
            RULES_FINGERPRINTS: member_fingerprints(rel, markets, events),
            NEGRISK_EVENT_MARKETS: negrisk_event_markets(rel, markets, events),
        }
        rel.risks = list(dict.fromkeys([*rel.risks, *notes]))
        if problems:
            if split is not None and hasattr(self.report, "split_pieces_rejected"):
                why_rejected = problem_kind(problems[0])
                self.report.split_pieces_rejected[why_rejected] = self.report.split_pieces_rejected.get(
                    why_rejected, 0) + 1
            self._finish(rel, RelationshipStatus.REJECTED, old, why)
        elif self.settings.discovery.verify_mode == "on_demand":
            self._finish(rel, RelationshipStatus.PROPOSED, old, why)  # `apab discover verify` verifies it
        else:
            decision = await self.decide(rel, markets, events, event_markets)
            if self._finish(rel, decision.status, old, why):
                self.store_template(rel, decision)
        self._piece_done(split)
        if on_found is not None:
            on_found(rel.id)
        return [rel.id]

    async def _split(self, proposal: Mapping[str, Any], refs: Mapping[str, Market], events: Mapping[str, Event],
                     group: CandidateGroup, source: str, work: WorkBudget | None, proposer: Mapping[str, Any] | None,
                     *, on_found: Callable[[str], None] | None, level: str, split_of: str) -> list[str]:
        """Process the pieces of a proposal over the world limit (``process_proposal``)."""
        pieces = split_proposal(proposal, components=level == SPLIT_TOP)
        if level == SPLIT_TOP and hasattr(self.report, "proposals_split"):
            self.report.proposals_split += 1
        log.info("proposal %s: more feasible worlds than strategy.max_states; split into %d piece(s) (%s)", split_of,
                 len(pieces), ", ".join(sorted({k for _, k in pieces})) or "none")
        ids: list[str] = []
        for piece, kind in pieces:
            ids.extend(await self.process_proposal(
                piece, refs, events, group, source, work, proposer, on_found=on_found,
                level=SPLIT_LINE if kind == SPLIT_CONSTRAINT else SPLIT_COMPONENT,
                split={SPLIT_OF: split_of, SPLIT: kind}))
        return ids

    def _piece_done(self, split: Mapping[str, Any] | None) -> None:
        if split is not None and hasattr(self.report, "split_pieces"):
            self.report.split_pieces += 1

    def _finish(self, rel: Relationship, status: RelationshipStatus, old: Relationship | None = None,
                why: str | None = None) -> bool:
        """Save the outcome of one proposal (compare-and-set, see ``_Session.save``) and count it;
        True if saved. An existing relationship (``old``, analysed again because of ``why``) is
        updated in place and keeps its history."""
        if old is not None:  # verified again (``why``): update in place, keep the history
            rel.created_at = old.created_at
            rel.verification["status_notes"] = list(old.verification.get("status_notes") or [])
            if status is RelationshipStatus.PROPOSED:
                text = f"proposed again after {why or 'a change'} (was {old.status}); verified on demand"
            else:
                text = f"verified again after {why or 'a change'} (was {old.status})"
            _status_note(rel, status, text)
        # Compare-and-set against the row this run read before its LLM calls (minutes ago): a change
        # saved since - a person's `apab rel reject` / `approve` / `resume` / `suspend`, the monitor's
        # suspension - wins, and this run's result is dropped instead of overwriting it.
        if status is RelationshipStatus.REJECTED:
            _storable_legs(rel)
        what = "changed while it was being verified again" if old is not None else "was saved elsewhere meanwhile"
        if not self.save(rel, status, expected_updated_at=old.updated_at if old is not None else None, what=what):
            return False
        if old is not None:
            self.report.reverified += 1
        else:
            self.report.new_relationships += 1
        self.report.proposed += 1
        self.report.relationship_ids.append(rel.id)
        if status is RelationshipStatus.REJECTED:
            self.report.rejected += 1
        elif status is RelationshipStatus.PROPOSED:
            self.report.pending += 1
        else:
            self.report.verified += 1
            if status is RelationshipStatus.ACTIVE:
                self.report.activated += 1
        log.info("relationship %s (%s): %s", rel.id, rel.title, status)
        return True

    async def _clarify(self, group: CandidateGroup, markets: list[Market],
                       events: Mapping[str, Event]) -> tuple[CandidateGroup, list[Market]] | None:
        """Refresh the clarifications of the group's markets before the models see them. None -
        the group is neither analysed nor marked seen, so a later run retries it - when one of
        them could not be fetched: its rules are unknown. A changed clarification changes the
        group's key; the group is analysed and marked seen under the new key (the one the next
        ``candidate_groups`` computes)."""
        assert self.gamma is not None
        refresh = await refresh_clarifications(self.db, self.gamma, [m.condition_id for m in markets])
        if refresh.failed:
            self.report.clarifications_failed.update(refresh.failed)
            self.report.errors.append(f"group {group.key[:12]}: not analysed - the clarifications of "
                                      f"{', '.join(sorted(refresh.failed))} could not be fetched")
            return None
        if not refresh.changed:
            return group, markets
        by_cid = self.db.get_markets(m.condition_id for m in markets)
        markets = [by_cid[m.condition_id] for m in markets if m.condition_id in by_cid]
        return replace(group, key=group_key(markets, events)), markets

    async def _propose(self, group: CandidateGroup, markets: list[Market], events: Mapping[str, Event],
                       tier: str, runs: int) -> tuple[list[tuple[int, LLMResult]], int, _StopRun | None]:
        """The tier's proposer ``runs`` times on the group (one prompt; each a normal budgeted,
        recorded call), up to ``discovery.max_parallel_calls`` at once: (the (run index, reply)
        of each run that succeeded, in run order; how many failed; the _StopRun one of them
        raised, else None). A failed run is reported in ``report.errors``. Run indices are the
        order the runs were asked in (0-based), never the order they finished in."""
        d = self.settings.discovery
        model, effort = proposer_for(d, tier)
        notes = proposer_notes(d, group.kind)
        system = proposer_system(notes)
        prompt = build_proposer_prompt(markets, events, now=prompt_time(notes, self.clock()))

        async def one(run: int) -> LLMResult:
            async with self.slots():
                return await self.call(system=system, prompt=prompt, schema=PROPOSAL_SCHEMA, model=model,
                                       effort=effort, purpose=f"{PROPOSE}:{tier}", tier=tier)

        results = await asyncio.gather(*(one(run) for run in range(runs)), return_exceptions=True)
        replies: list[tuple[int, LLMResult]] = []
        failed = 0
        stop: _StopRun | None = None
        for run, res in enumerate(results):
            if isinstance(res, _StopRun):
                stop = stop or res
                failed += 1
            elif isinstance(res, LLMError):
                failed += 1
                self.report.proposer_calls_failed += 1
                which = f" (run {run + 1} of {runs})" if runs > 1 else ""
                self.report.errors.append(f"group {group.key[:12]}: proposer failed{which}: {res}")
            elif isinstance(res, BaseException):
                raise res
            else:
                replies.append((run, res))
        return replies, failed, stop

    @staticmethod
    def _union(replies: Sequence[tuple[int, LLMResult]], refs: Mapping[str, Market], tier: str,
               runs_asked: int | None = None,
               ) -> tuple[list[tuple[Mapping[str, Any], str, dict[str, Any]]], list[int], dict[str, list[tuple[int, str, int | None]]]]:
        """The proposals of all runs (``replies``: (run index, reply)), each relationship once (a
        malformed proposal without an id is kept: its processing reports it). Of the copies of one
        relationship id (``proposal_to_relationship``), the one with the highest proposer
        confidence (high > medium > low > anything else; the earliest run among equals) is
        processed, at the place of the first copy, with the "edge_cases" and "risks" of every
        copy merged in (first seen first, no repeats): a run order never decides whether a
        relationship some run proposed confidently is rejected for "proposer confidence is low".
        Duplicates across runs are counted, not dropped: the proposer info records the runs that
        proposed it (RUNS_PROPOSING, 0-based) and ``runs_asked``. Returns [(proposal, source,
        proposer info)], the number of proposals of each reply, and relationship id -> [(run
        index, served model, call id)] of every run that proposed it."""
        union: list[tuple[Mapping[str, Any], str, dict[str, Any]]] = []
        at: dict[str, int] = {}  # relationship id -> index in union
        merged: dict[str, dict[str, list[Any]]] = {}  # relationship id -> list field -> merged values
        votes: dict[str, list[tuple[int, str, int | None]]] = {}
        per_run: list[int] = []
        asked = runs_asked if runs_asked is not None else len(replies)
        for run, res in replies:
            source = f"{LLM_SOURCE_PREFIX}{res.model}"
            proposals = list(res.data.get("relationships", []))
            per_run.append(len(proposals))
            for proposal in proposals:
                try:
                    rel_id: str | None = proposal_to_relationship(proposal, refs, source)[0].id
                except Exception:  # a malformed proposal has no id; its processing reports it
                    rel_id = None
                entry = (proposal, source, {PROPOSER_TIER: tier, PROPOSER_MODEL: res.model, PROPOSER_RUN: run + 1,
                                            PROPOSER_RUNS: len(replies), RUNS_ASKED: asked})
                if rel_id is None:
                    union.append(entry)
                    continue
                if all(r != run for r, _, _ in votes.get(rel_id, ())):
                    votes.setdefault(rel_id, []).append((run, res.model, res.call_id))
                fields = merged.setdefault(rel_id, {"edge_cases": [], "risks": []})
                for name, values in fields.items():
                    extra = proposal.get(name) if isinstance(proposal, Mapping) else None
                    for v in extra if isinstance(extra, list) else []:
                        if v not in values:
                            values.append(v)
                if rel_id not in at:
                    at[rel_id] = len(union)
                    union.append(entry)
                elif _CONFIDENCE_RANK.get(str(proposal.get("confidence")), 0) > _CONFIDENCE_RANK.get(
                        str(union[at[rel_id]][0].get("confidence")), 0):
                    union[at[rel_id]] = entry
        for rel_id, i in at.items():
            proposal, source, info = union[i]
            fields = merged[rel_id]
            info = {**info, RUNS_PROPOSING: [r for r, _, _ in votes[rel_id]]}
            if any(fields[name] != (proposal.get(name) or []) for name in fields):
                proposal = {**proposal, **{name: list(v) for name, v in fields.items()}}
            union[i] = (proposal, source, info)
        return union, per_run, votes

    def _covering_group(self, group: CandidateGroup, markets: Sequence[Market], events: Mapping[str, Event],
                        model: str, runs: int) -> tuple[str | None, dict[str, str]]:
        """(the key of an analysed group that held every member of ``group`` with unchanged rules -
        so everything among them was asked already - or None; the members' rules hashes). Never
        for a group ``_reopen_suspended_groups`` queued again."""
        members = {m.condition_id: rules_fingerprint(m, ev.description if (ev := events.get(m.event_id)) else "")
                   for m in markets}
        if self.db.get_kv(REOPENED_KV + group.key) is not None:
            return None, members
        return self.db.covering_group(group.kind, members, model=model, runs=runs, exclude=group.key), members

    async def _prepare(self, group: CandidateGroup, reserved: int = 0, reserved_usd: float = 0.0) -> _Prepared | None:
        """Everything before a group's proposer calls: its markets, the call budget, cost and call
        window checks for its runs (``reserved``: calls, ``reserved_usd``: estimated cost of the
        groups prepared before it and not asked yet), the clarifications, the "seen: subset" skip.
        None: nothing to ask (skipped). Raises _StopRun (the stop time included)."""
        self.deadline_check("the next group")
        d = self.settings.discovery
        tier = group.tier or TIER_TOP  # a group without a tier (not from the tiered ranking): the top proposer
        runs = max(1, d.top_proposer_runs if tier == TIER_TOP else d.proposer_runs)
        inline = d.verify_mode == "inline"
        by_cid = self.db.get_markets(group.condition_ids)
        markets = [by_cid[c] for c in group.condition_ids if c in by_cid]
        if len(markets) < 2:
            self.db.mark_seen(group.key, "skipped: fewer than two markets in the catalog")
            self.report.groups_skipped["fewer_markets"] = self.report.groups_skipped.get("fewer_markets", 0) + 1
            return None
        events = {e: ev for e in group.event_ids if (ev := self.db.get_event(e)) is not None}
        # every proposer run, plus (inline) the verifiers of at least one proposal
        needed = runs + (max(1, d.num_verifiers) if inline else 0)
        left = self.budget - self.report.llm_calls - reserved
        if left < needed:
            self.report.budget_exhausted = True
            raise self.stop(STOP_CALL_BUDGET, f"LLM call budget too small for another group ({needed} calls needed, "
                                              f"{left} left)")
        estimate = estimate_group_cost(self.db, self.settings, tier, runs=runs, verify=inline,
                                       model=proposer_for(d, tier)[0])
        passed = self.costs.would_pass(estimate + reserved_usd, f"the next group ({tier} tier, rank {group.rank})")
        if passed is not None:
            self.report.cost_cap = passed[0]
            raise self.stop(STOP_COST_CAP, f"cost cap: {passed[1]}; the remaining groups wait for a later run")
        self.window_check(needed + reserved)
        if self.gamma is not None:
            clarified = await self._clarify(group, markets, events)
            if clarified is None:
                self.report.groups_skipped["clarifications"] = self.report.groups_skipped.get("clarifications", 0) + 1
                return None
            group, markets = clarified
        model, _ = proposer_for(d, tier)
        cover, members = self._covering_group(group, markets, events, model, runs)
        if cover is not None:
            self.db.mark_seen(group.key, json.dumps({"seen": "subset", "of": cover, "markets": len(markets)},
                                                    sort_keys=True))
            self.report.groups_skipped["subset"] = self.report.groups_skipped.get("subset", 0) + 1
            log.info("group %s: seen: subset of %s (every member asked there, rules unchanged)", group.key[:12],
                     cover[:12])
            return None
        return _Prepared(group, markets, events, tier, runs, model, members, estimate)

    async def process_group(self, group: CandidateGroup) -> None:
        """Prepare, ask and ingest one group (``run_discovery`` does the same in waves)."""
        prepared = await self._prepare(group)
        if prepared is None:
            return
        await self._ingest(prepared, *await self._ask(prepared))

    async def _ask(self, p: _Prepared) -> tuple[list[tuple[int, LLMResult]], int, _StopRun | None]:
        """The proposer calls of a prepared group, recorded as one proposer event."""
        self.report.groups_examined += 1
        self.report.groups_by_tier[p.tier] = self.report.groups_by_tier.get(p.tier, 0) + 1
        self.tier = p.tier
        p.event_id = self.db.start_proposer_event(p.group.key, kind=p.group.kind, tier=p.tier, model=p.model,
                                                  runs_asked=p.runs)
        replies, failed, stop = await self._propose(p.group, p.markets, p.events, p.tier, p.runs)
        by_run = {run: res.call_id for run, res in replies}
        self.db.finish_proposer_event(p.event_id, runs_ok=len(replies),
                                      call_ids=[by_run.get(run) for run in range(p.runs)])
        return replies, failed, stop

    async def _ingest(self, p: _Prepared, replies: list[tuple[int, LLMResult]], failed: int,
                      stop: _StopRun | None) -> None:
        """Process the replies of a prepared group (in run order), record who proposed what, and
        mark the group seen when complete. ``stop`` (a run's _StopRun: usage limit, budget, cost
        cap, call window) is raised before anything is processed, as when the runs were asked one
        after the other: the group is asked again, whole, by a later run."""
        group, tier, runs = p.group, p.tier, p.runs
        self.tier = tier
        if stop is not None:
            raise stop
        if not replies:
            return
        refs = market_refs(p.markets)
        self.report.proposer_runs += len(replies)
        union, per_run, votes = self._union(replies, refs, tier, runs)
        incomplete = failed > 0  # seen only when every run succeeded: a later run asks again
        unchecked = 0
        # One budget for the deterministic checks of the group's replies (REPLY_WORK_BOUNDS per
        # reply), on top of each check's own bound.
        work = WorkBudget(REPLY_WORK_BOUNDS * len(replies) * WORK_PER_STATE * max(1, self.settings.strategy.max_states))
        # relationship id (a piece of a split proposal included) -> the runs that proposed it: a
        # piece inherits the runs of the proposal it came from, and the same relationship found
        # by several proposals counts each run once
        found_runs: dict[str, set[int]] = {}
        for i, (proposal, source, proposer) in enumerate(union):
            parent_votes = votes.get(_proposal_id(proposal, refs, source) or "", [])

            def found(rid: str, parent_votes: list[tuple[int, str, int | None]] = parent_votes) -> None:
                for run, model, call_id in parent_votes:
                    self.db.add_provenance(rid, LLM_FINDER, model=model, run_index=run, proposer_event=p.event_id,
                                           group_key=group.key, call_id=call_id)
                    found_runs.setdefault(rid, set()).add(run)

            try:
                await self.process_proposal(proposal, refs, p.events, group, source, work, proposer, on_found=found)
            except _Incomplete as exc:
                incomplete = True
                self.report.errors.append(f"group {group.key[:12]}: {exc}")
                continue
            except WorkBudgetExhausted:
                unchecked = len(union) - i  # not checked is never a pass: left unsaved
                break
            except _StopRun:
                raise
            except Exception as exc:  # one proposal never ends the run: the group is asked again
                incomplete = True
                self.group_failed(group, f"proposal {i + 1} of {len(union)}", exc)
                continue
        for rid_runs in found_runs.values():
            hist = f"{len(rid_runs)}/{runs}"
            self.report.provenance_histogram[hist] = self.report.provenance_histogram.get(hist, 0) + 1
        attempts_key = BUDGET_ATTEMPTS_KV + group.key
        attempts = _budget_attempts(self.db.get_kv(attempts_key)) + (1 if unchecked else 0)
        if unchecked:
            what = (f"group {group.key[:12]}: {unchecked} of {len(union)} proposal(s) not checked: the replies' "
                    f"deterministic checks used up their work budget ({REPLY_WORK_BOUNDS} enumerations' bound per "
                    "reply); not saved, ")
            if attempts < BUDGET_ATTEMPTS:
                # Analysed again by a later run: the proposals saved here are skipped there as duplicates.
                incomplete = True
                self.db.set_kv(attempts_key, str(attempts))
                self.report.errors.append(what + "the group is analysed again by a later run "
                                                 f"(reply {attempts} of at most {BUDGET_ATTEMPTS})")
                log.warning("group %s: %d proposal(s) not checked: work budget of the reply used up (reply %d of "
                            "at most %d)", group.key[:12], unchecked, attempts, BUDGET_ATTEMPTS)
            elif incomplete:  # retried anyway, for the proposals whose processing failed
                self.report.errors.append(what + "the group is analysed again by a later run for its other errors "
                                                 f"(reply {attempts} that used up its budget)")
            else:
                # The replies differ from call to call (or are all this costly): asking again would
                # cost a proposer call per run without end.
                self.report.errors.append(what + f"and after {attempts} such replies the group is marked seen "
                                                 "(analysed again only when its markets or their rules change)")
                log.warning("group %s: marked seen after %d replies that used up their work budget; %d "
                            "proposal(s) of the last one not checked", group.key[:12], attempts, unchecked)
        if not incomplete:
            ids = _proposal_ids([q for q, _, _ in union], refs, union[0][1] if union else "")
            notes = " | ".join(n for _, res in replies if (n := str(res.data.get("notes", ""))))
            model = replies[0][1].model
            summary: dict[str, Any] = {"proposals": len(union), "runs": runs, "run_proposals": per_run,
                                       "notes": notes[:MAX_SUMMARY_NOTES], "proposer_event": p.event_id,
                                       PROPOSER_TIER: tier, PROPOSER_MODEL: model, "ids": ids[:MAX_SUMMARY_IDS]}
            if unchecked:
                summary |= {"not_checked": unchecked, "budget_replies": attempts}
            if attempts:
                self.db.set_kv(attempts_key, "0")  # a later analysis of the group starts afresh
            if tier == TIER_TOP and len(ids) <= MAX_SUMMARY_IDS:  # compare.py diffs the bulk proposer against it
                _, effort = proposer_for(self.settings.discovery, tier)
                self.db.set_kv(TOP_REPLY_KV + group.key, json.dumps(
                    {"model": model, "effort": effort, "ids": ids, "ts": utc_now_iso()}, sort_keys=True))
            self.db.mark_seen(group.key, json.dumps(summary, sort_keys=True))
            self.db.record_group_members(group.key, group.kind, p.members, model=p.model, runs=runs)
            self.db.delete_kv(REOPENED_KV + group.key)
            self.db.delete_kv(FAILED_RUNS_KV + group.key)

    def group_failed(self, group: CandidateGroup, where: str, exc: BaseException) -> None:
        """Record an unexpected exception while ``group`` was processed (``where``: which part):
        logged with the traceback, one line in ``report.errors``, the group in
        ``report.groups_failed`` with the runs in a row it failed. Counted once per run per group."""
        log.error("group %s: %s failed: %s: %s", group.key[:12], where, type(exc).__name__, exc, exc_info=exc)
        if group.key not in self.report.groups_failed:
            try:
                runs = _budget_attempts(self.db.get_kv(FAILED_RUNS_KV + group.key)) + 1
                self.db.set_kv(FAILED_RUNS_KV + group.key, str(runs))
            except Exception:  # the count is a help, never a reason to stop
                runs = 1
            self.report.groups_failed[group.key] = runs
        runs = self.report.groups_failed[group.key]
        self.report.errors.append(f"group {group.key[:12]}: {where} failed ({type(exc).__name__}: {exc}); "
                                  f"not marked seen, asked again by the next run (failed in {runs} run(s) in a row)")


    async def screen(self) -> None:
        """The title-screen step of ``run_discovery`` (``apab.discovery.screen``): every planned
        call that is not finished yet, block by block, each asked ``discovery.screen_runs`` times
        (the calls of a block together, ``discovery.max_parallel_calls`` at once);
        the pairs a reply flags are stored at once (a pair any reply flags counts, at the
        strongest rating it got), a finished call is remembered, and the events of a block whose
        calls all succeeded are recorded as screened. A failed call leaves its block for a later run (reported in
        ``report.errors``); _StopRun (call budget, cost cap, usage limit) propagates."""
        d = self.settings.discovery
        infos = load_events(self.db, self.settings)
        plan = plan_screening(infos, self.db.screened_events(), block_size=d.screen_block_size,
                              min_similarity=d.screen_min_similarity)
        self.report.screen_pending = sum(len(b.events) for b in plan)
        self.tier = SCREEN
        use_possible = d.screen_min_strength == "possible"
        known = {(r["event_a"], r["event_b"]) for r in self.db.screen_pairs()}  # flagged before this call
        fallback = estimate_cost(d.screen_model, *FALLBACK_SCREEN_TOKENS)
        in_flight = 0.0  # the estimates of the calls under way: the cost caps count them too

        async def ask(call: ScreenCall) -> tuple[LLMResult, dict[str, str]]:
            """One screening call under a slot (``discovery.max_parallel_calls`` at once)."""
            nonlocal in_flight
            async with self.slots():
                estimate = estimate_call_cost(self.db, [SCREEN], fallback)
                passed = self.costs.would_pass(in_flight + estimate, "the next title-screen call")
                if passed is not None:
                    self.report.cost_cap = passed[0]
                    raise self.stop(STOP_COST_CAP, f"cost cap: {passed[1]}; the title screen goes on in a later run")
                prompt, refs = build_screen_prompt(call.block, call.others, infos)
                in_flight += estimate
                try:
                    res = await self.call(system=SCREEN_SYSTEM, prompt=prompt, schema=SCREEN_SCHEMA,
                                          model=d.screen_model, effort=d.screen_effort, purpose=SCREEN)
                finally:
                    in_flight -= estimate
                return res, refs

        for block in plan:
            self.deadline_check("the next title-screen block")
            complete = True
            # every call is asked screen_runs times and the flagged pairs are added up: one reply
            # misses an occasional pair another one names (benchmarks/coverage/README.md).
            # The calls of a block are independent (the plan is fixed before the first call), so
            # they are asked together and their replies are stored in the plan's order.
            todo = [(c, key) for c, key in ((c, c.key if n == 1 else f"{c.key}#{n}")
                                            for c in block.calls for n in range(1, d.screen_runs + 1))
                    if not self.db.was_seen(key)]
            replies = await asyncio.gather(*(ask(c) for c, _ in todo), return_exceptions=True)
            stop: _StopRun | None = None
            for (call, key), got in zip(todo, replies, strict=True):
                if isinstance(got, _StopRun):  # the replies that did arrive are kept; then the run stops
                    stop = stop or got
                    continue
                if isinstance(got, LLMError):
                    complete = False
                    self.report.errors.append(f"title screen: a call failed ({got}); its {len(block.events)} "
                                              "events are screened again by a later run")
                    continue
                if isinstance(got, BaseException):
                    raise got
                res, refs = got
                pairs, unusable = parse_screen_reply(res.data, refs, set(call.block))
                for a, b, strength, relation in pairs:
                    new_or_likely_now = self.db.add_screen_pair(a, b, strength, relation, res.model)
                    # a group is new when the pair is, or (only likely pairs used) when it became likely
                    if new_or_likely_now and (strength == LIKELY or (use_possible and (a, b) not in known)):
                        self.report.screen_pairs += 1
                    known.add((a, b))
                if unusable:
                    log.warning("title screen: %d unusable pair entries in a reply of %s", unusable, res.model)
                self.db.mark_seen(key, json.dumps({"pairs": len(pairs), "unusable": unusable}, sort_keys=True))
                self.report.screen_calls += 1
            if stop is not None:
                raise stop
            if complete:
                self.db.mark_events_screened(block.events)
                self.report.screen_events += len(block.events)
                self.report.screen_pending -= len(block.events)


def _code_ladders(db: Database, settings: Settings, report: DiscoveryReport) -> None:
    """The code-ladder step of ``run_discovery`` (no LLM call): ``ladders.build_code_ladders``,
    its counts into ``report``. A failure is reported in ``report.errors`` and never stops the
    run (the LLM proposers still see every candidate group)."""
    from apab.discovery.ladders import build_code_ladders  # ladders imports this module

    try:
        lr = build_code_ladders(db, settings)
    except Exception as exc:  # a code-ladder bug must not stop the LLM discovery
        report.errors.append(f"code ladders failed ({type(exc).__name__}: {exc}); nothing more saved by them")
        log.exception("discovery: code ladders failed")
        return
    report.ladder_families = lr.families
    report.ladders_saved = lr.saved
    report.ladders_reproposed = lr.reproposed
    report.ladder_duplicates = lr.duplicates
    report.ladders_held = lr.held
    report.ladders_check_failed = lr.check_failed
    report.ladders_deferred = sum(lr.deferred.values())
    report.ladders_deferred_by = dict(lr.deferred)
    report.ladder_ids = [*lr.saved_ids, *lr.reproposed_ids]
    report.errors.extend(lr.errors)
    for rel_id, problems in sorted(lr.problems.items()):
        log.warning("code ladder %s not saved: it failed the deterministic checks: %s", rel_id, "; ".join(problems))
    log.info("discovery: code ladders: %d families, %d saved, %d proposed again, %d already stored (%d held), "
             "%d failed the checks, %d families deferred", lr.families, lr.saved, lr.reproposed, lr.duplicates,
             lr.held, lr.check_failed, report.ladders_deferred)


def _price_links(db: Database, settings: Settings, report: DiscoveryReport) -> None:
    """The price-link step of ``run_discovery`` (no LLM call): ``prices.build_price_links``, its
    counts into ``report``. A failure is reported in ``report.errors`` and never stops the run."""
    from apab.discovery.prices import build_price_links  # prices imports this module

    try:
        pr = build_price_links(db, settings)
    except Exception as exc:  # a bug here must not stop the LLM discovery
        report.errors.append(f"price links failed ({type(exc).__name__}: {exc}); nothing more saved by them")
        log.exception("discovery: price links failed")
        return
    report.price_families = pr.families
    report.price_links_saved = pr.saved
    report.price_links_reproposed = pr.reproposed
    report.price_link_duplicates = pr.duplicates
    report.price_links_held = pr.held
    report.price_links_check_failed = pr.check_failed
    report.price_markets_deferred = sum(pr.deferred.values())
    report.price_deferred_by = dict(pr.deferred)
    report.price_link_ids = [*pr.saved_ids, *pr.reproposed_ids]
    report.errors.extend(pr.errors)
    for rel_id, problems in sorted(pr.problems.items()):
        log.warning("price link %s not saved: it failed the deterministic checks: %s", rel_id, "; ".join(problems))
    log.info("discovery: price links: %d series pairs, %d saved, %d proposed again, %d already stored (%d held), "
             "%d failed the checks, %d price markets not read", pr.families, pr.saved, pr.reproposed, pr.duplicates,
             pr.held, pr.check_failed, report.price_markets_deferred)


def proposer_notes(d: Any, kind: str) -> list[str]:
    """The proposer's notes for a group of this kind: ``prompt_notes``, plus ``cross_event_notes``
    for a group that spans events (a screened pair, an old cross-event group)."""
    if kind == KIND_INTRA:
        return list(d.prompt_notes)
    return [*d.prompt_notes, *[n for n in d.cross_event_notes if n not in d.prompt_notes]]


def _number_links(db: Database, settings: Settings, report: DiscoveryReport) -> None:
    """The number-link step of ``run_discovery`` (no LLM call): ``numbers.build_number_links``, its
    counts into ``report``. A failure is reported in ``report.errors`` and never stops the run."""
    from apab.discovery.numbers import build_number_links  # numbers imports this module

    try:
        nr = build_number_links(db, settings)
    except Exception as exc:  # a bug here must not stop the LLM discovery
        report.errors.append(f"number links failed ({type(exc).__name__}: {exc}); nothing more saved by them")
        log.exception("discovery: number links failed")
        return
    report.number_families = nr.families
    report.number_links_saved = nr.saved
    report.number_links_reproposed = nr.reproposed
    report.number_link_duplicates = nr.duplicates
    report.number_links_held = nr.held
    report.number_links_check_failed = nr.check_failed
    report.number_lists_deferred = sum(nr.deferred.values())
    report.number_deferred_by = dict(nr.deferred)
    report.number_link_ids = [*nr.saved_ids, *nr.reproposed_ids]
    report.errors.extend(nr.errors)
    for rel_id, problems in sorted(nr.problems.items()):
        log.warning("number link %s not saved: it failed the deterministic checks: %s", rel_id, "; ".join(problems))
    log.info("discovery: number links: %d list pairs, %d saved, %d proposed again, %d already stored (%d held), "
             "%d failed the checks, %d bracket lists not read", nr.families, nr.saved, nr.reproposed, nr.duplicates,
             nr.held, nr.check_failed, report.number_lists_deferred)


def run_summary(report: DiscoveryReport) -> dict[str, Any]:
    """The machine-readable summary of a run (``apab discover llm --json-summary``)."""
    return {
        "profile": report.profile,
        "stop_reason": report.stop_reason,  # "" = not stopped: every unseen group of the run's queue was done
        "resume_after": report.resume_after,
        "duration_s": report.duration_s,
        "members_refresh": report.members_refresh,  # the clarifications refresh at the start
        "groups": {"built": report.groups_built, "unseen_at_start": report.groups_unseen,
                   "built_by_kind": report.groups_by_kind, "analysed": report.groups_examined,
                   "analysed_by_tier": report.groups_by_tier, "skipped": report.groups_skipped,
                   "reopened": len(report.groups_reopened), "clarifications_failed": len(report.clarifications_failed),
                   # unexpected exceptions: left unseen; key prefix -> runs in a row it failed
                   "failed": len(report.groups_failed),
                   "failed_runs": {k[:12]: n for k, n in sorted(report.groups_failed.items())}},
        "calls": {"made": report.llm_calls, "proposer_ok": report.proposer_runs,
                  "proposer_failed": report.proposer_calls_failed, "screen_ok": report.screen_calls,
                  "usage_limit_reached": report.usage_limit_reached, "budget_exhausted": report.budget_exhausted},
        "relationships": {"proposed": report.proposed, "new": report.new_relationships, "pending": report.pending,
                          "verified": report.verified, "rejected": report.rejected, "duplicates": report.duplicates,
                          "reverified": report.reverified, "rules_changed": len(report.rules_changed)},
        "code_layer": {"ladders_saved": report.ladders_saved, "price_links_saved": report.price_links_saved,
                       "number_links_saved": report.number_links_saved},
        "provenance_histogram": dict(sorted(report.provenance_histogram.items())),
        "split": {"proposals_split": report.proposals_split, "pieces": report.split_pieces,
                  "pieces_rejected": dict(sorted(report.split_pieces_rejected.items()))},
        "screen": {"events_screened": report.screen_events, "events_pending": report.screen_pending,
                   "new_pairs": report.screen_pairs},
        "remaining": {"groups": report.remaining_groups, "proposer_calls": report.remaining_calls,
                      "screen_events": report.screen_pending},
        "cost_usd": round(report.cost_usd, 6), "day_cost_usd": round(report.day_cost_usd, 6),
        "cost_cap": report.cost_cap,
        "errors": len(report.errors), "first_errors": [str(e)[:300] for e in report.errors[:20]],
    }


async def run_discovery(
    db: Database, settings: Settings, backend: LLMBackend, *, max_groups: int | None = None,
    gamma: ClarificationSource | None = None, screen: bool = False, clock: Callable[[], datetime] | None = None,
    report: DiscoveryReport | None = None, only_keys: Iterable[str] | None = None, until: datetime | None = None,
) -> DiscoveryReport:
    """Propose, check and verify relationships for the best unseen candidate groups (at most
    ``max_groups``, default ``candidate_groups_per_run``), best first: a group among the
    ``top_groups`` best of the whole catalog by ``proposer_model``, any other by
    ``bulk_proposer_model`` (``tiered_candidate_groups``). The run stops before a group whose
    estimated cost would pass ``max_cost_usd_per_run`` or ``max_cost_usd_per_day`` (API-equivalent
    USD; ``report.cost_cap`` says which), and makes no call once one is reached.

    Starts with ``check_rules_changes`` (ids in ``report.rules_changed``), so no relationship
    whose rules or negRisk events changed stays tradeable while the run re-examines it, then
    queues the candidate group of every relationship it suspended (now or earlier) for one more
    analysis (``report.groups_reopened``): a proposal of it is verified again in place. Then,
    with ``discovery.code_ladders``, the code ladders (``ladders.build_code_ladders``: no LLM
    call, before any cost-cap check) save new ladder families PROPOSED and put a stored ladder the
    rules check suspended back to PROPOSED when its family still holds (``report.ladder_*``);
    they are verified on demand (``apab discover verify``) in either ``verify_mode``. Never
    raises for LLM problems: usage limits, the call budget and per-group errors (backend failures
    included) are reported in the returned ``DiscoveryReport``.

    A relationship saved by anyone else while the run verified it - a person's ``apab rel
    reject`` / ``approve`` / ``resume`` / ``suspend``, the monitor - keeps that change: the run's
    result for it is not saved (compare-and-set against the row read before the LLM calls) and
    ``report.errors`` says so.

    With ``gamma`` (a ``GammaClient``) the clarifications Polymarket published are refreshed
    (``catalog.refresh_clarifications``) first for every member of a relationship the rules
    check covers - so a clarification posted since the last catalog sync suspends now; not those
    the sync checked within ``discovery.clarifications_fresh_h`` (:func:`_refresh_members`) - and
    then for each group's markets right before the group is analysed: a group with a market
    whose clarifications could not be fetched is not analysed and not marked seen
    (``report.clarifications_failed``). Without it the stored clarifications are used.

    With ``screen`` (``apab discover llm`` passes it) and ``discovery.title_screen``, the title
    screen (``apab.discovery.screen``) runs before the groups: the events not screened yet are
    read by ``screen_model`` and every pair it flags is stored and (at ``screen_min_strength`` or
    above) becomes a candidate group of this and later runs (``report.screen_*``), always analysed
    by the bulk proposer. Its calls count against the same call
    budget and cost caps; when one of those stops it, the run ends and a later run goes on.

    Each group is proposed by ``proposer_runs`` / ``top_proposer_runs`` runs (unioned); the call
    budget and the cost estimate before a group count every run and - inline only - its verifier
    calls. A group is marked seen only when every run succeeded and every proposal was processed.
    With ``verify_mode == "on_demand"`` proposals that pass the checks are saved PROPOSED
    (``report.pending``); a re-proposed relationship whose rules changed goes back to PROPOSED
    (updated in place, compare-and-set) to be verified on demand again.

    ``clock``: the "current time" of the prompts (default the wall clock; the coverage
    benchmark's parity check replays a benchmark's moment).

    ``report``: the report to fill (default a new one) - a caller that must say what was done
    even when the run raises (``daily.step_llm``) passes its own.

    ``only_keys`` (a sample, ``apab discover llm --sample``): only the candidate groups with these
    keys are analysed - no title screen; the counts (built, unseen, remaining) are of them - and
    a later run with the same keys takes up what is left. ``until`` (default
    ``discovery.stop_at_utc``): no group is started at or after it; the run ends with
    STOP_DEADLINE and is resumable like any other stop.
    """
    started = time.monotonic()
    if report is None:
        report = DiscoveryReport(profile=settings.discovery.profile)
    else:
        report.profile = settings.discovery.profile
    try:
        return await _run_discovery(db, settings, backend, report, max_groups=max_groups, gamma=gamma, screen=screen,
                                    clock=clock, only_keys=None if only_keys is None else frozenset(only_keys),
                                    until=until)
    finally:
        report.duration_s = round(time.monotonic() - started, 3)


async def _refresh_members(db: Database, settings: Settings, gamma: ClarificationSource,
                           report: DiscoveryReport, *, wall_ms: Callable[[], float] | None = None) -> None:
    """The clarifications of every relationship member the rules check covers, refreshed before
    it (``catalog.refresh_clarifications``), so a clarification posted since the catalog sync
    suspends now:

    * members whose clarifications were fetched within ``discovery.clarifications_fresh_h`` -
      the catalog sync's own check times (``market_clarification_checks``; the nightly sync runs
      an hour before this step) - are not asked again: said in the log and in
      ``report.members_refresh``, not as an error;
    * the others are asked as the sync asks them: one request per event, waiting out an HTTP 429
      (``rate_limit_wait``: before, three 429s in a row took Gamma for down and every member left
      was listed as failed - the nightly "25,482 members"), within
      ``discovery.clarifications_budget_s``, their check times stored.

    What could not be fetched is reported in markets and events (not members). Fail-closed stays
    where it acts: the groups' own refresh before the models see them (``_Runner._clarify``) and
    the stored rules of what was not fetched (its rules are unknown, not unchanged)."""
    members = rules_checked_members(db)
    fresh_h = float(settings.discovery.clarifications_fresh_h)
    checks_of = getattr(db, "clarification_checks", None)
    checks: dict[str, int] = {}
    if fresh_h > 0 and members and callable(checks_of):
        try:
            checks = dict(checks_of(members))
        except Exception:
            log.exception("discovery: the clarification check times could not be read: every member is asked")
    now = (wall_ms or (lambda: time.time() * 1000.0))()
    fresh_ms = fresh_h * 3_600_000.0
    stale = [cid for cid in members if not (cid in checks and now - checks[cid] <= fresh_ms)]
    out: dict[str, Any] = {"members": len(members), "fresh": len(members) - len(stale), "asked": len(stale),
                           "fresh_h": fresh_h}
    report.members_refresh = out
    if not stale:
        oldest = (now - min(checks.values())) / 3_600_000.0 if checks else 0.0
        log.info("discovery: the clarifications of all %d relationship member(s) were checked within %g h (oldest "
                 "%.1f h ago, the catalog sync's): not refreshed again", len(members), fresh_h, oldest)
        return
    if out["fresh"]:
        log.info("discovery: clarifications of %d relationship member(s) checked within %g h: not asked again; "
                 "%d asked", out["fresh"], fresh_h, len(stale))
    refresh = await refresh_clarifications(db, gamma, stale, by_event=True, rate_limit_wait=True,
                                           budget_s=settings.discovery.clarifications_budget_s, track_checks=True)
    by = refresh.not_fetched()
    failed = sorted(refresh.failed)
    known = db.get_markets(failed) if failed else {}
    events = {m.event_id or cid for cid, m in known.items()} | {cid for cid in failed if cid not in known}
    out.update({"checked": len(refresh.checked), "changed": len(refresh.changed), "not_fetched": len(failed),
                "not_fetched_events": len(events), "not_fetched_by": by, "rate_limited": refresh.rate_limited,
                "stopped": refresh.stopped, "seconds": round(refresh.seconds, 1)})
    if failed:
        shown = "; ".join(f"{cid}: {refresh.failed[cid]}" for cid in failed[:5])
        report.errors.append(
            f"the clarifications of {len(failed)} market(s) in {len(events)} event(s) could not be fetched "
            f"(HTTP 429: {by['429']}, budget: {by['budget']}, other: {by['other']}; {len(refresh.checked)} of "
            f"{len(stale)} asked fetched, {out['fresh']} fresh not asked) - their stored rules are kept, a group "
            f"with one is refreshed again before it is analysed: {shown}")


async def _run_discovery(db: Database, settings: Settings, backend: LLMBackend, report: DiscoveryReport, *,
                         max_groups: int | None, gamma: ClarificationSource | None, screen: bool,
                         clock: Callable[[], datetime] | None, only_keys: frozenset[str] | None = None,
                         until: datetime | None = None) -> DiscoveryReport:
    if gamma is not None and settings.discovery.skip_members_refresh:
        # a fork refreshed from the run's catalog (`apab discover fork-refresh`): the run's sync checked them
        report.members_refresh = {"skipped": "discovery.skip_members_refresh"}
        log.info("discovery: the members' clarification refresh is skipped (discovery.skip_members_refresh)")
    elif gamma is not None:
        await _refresh_members(db, settings, gamma, report)
    try:
        report.rules_changed = check_rules_changes(db, settings.strategy.max_states)
    except RulesCheckNotSaved as exc:  # those rows keep changing: they are not suspended (and not reopened)
        report.rules_changed = exc.suspended
        report.errors.append(str(exc))
        log.error("discovery: %s", exc)
    report.groups_reopened = _reopen_suspended_groups(db)
    if settings.discovery.code_ladders:
        _code_ladders(db, settings, report)
    if settings.discovery.code_price_links:
        _price_links(db, settings, report)
    if settings.discovery.code_number_links:
        _number_links(db, settings, report)
    limit = max_groups if max_groups is not None else settings.discovery.candidate_groups_per_run
    runner = _Runner(db, settings, backend, report, gamma, clock=clock)
    runner.deadline = until if until is not None else stop_time_utc(settings.discovery.stop_at_utc, datetime.now(UTC))
    reached = runner.costs.reached() if limit > 0 else None
    if reached is not None:  # the day's cap is used up: spare the ranking of the whole catalog
        report.cost_cap = reached[0]
        report.stop_reason = STOP_COST_CAP
        report.errors.append(f"cost cap: {reached[1]}; no group analysed")
        report.day_cost_usd = runner.costs.day_usd()
        log.warning("discovery: %s", report.errors[-1])
        return report
    d = settings.discovery
    if screen and d.title_screen and limit > 0 and only_keys is None:
        try:
            await runner.screen()
        except _StopRun as exc:
            report.errors.append(str(exc))
            log.warning("discovery run stopped during the title screen: %s", exc)
            report.day_cost_usd = runner.costs.day_usd()
            return report
        log.info("discovery: title screen: %d calls, %d events screened, %d pending, %d new pairs",
                 report.screen_calls, report.screen_events, report.screen_pending, report.screen_pairs)
    stats: dict[str, Any] = {}
    groups = tiered_candidate_groups(db, settings, limit=limit, stats=stats, only_keys=only_keys)
    report.groups_built = int(stats.get("built", 0))
    report.groups_unseen = int(stats.get("unseen", 0))
    report.groups_by_kind = dict(stats.get("by_kind", {}))
    log.info("discovery: %d candidate groups (%d top tier: %s, %d bulk: %s), backend %s, budget %d calls, "
             "cost caps %.2f USD per run / %.2f USD per UTC day (0 = none; today so far %.4f)",
             len(groups), sum(g.tier == TIER_TOP for g in groups), d.proposer_model,
             sum(g.tier == TIER_BULK for g in groups), d.bulk_proposer_model, getattr(backend, "name", "?"),
             runner.budget, d.max_cost_usd_per_run, d.max_cost_usd_per_day, runner.costs.day_usd())
    stopped = await _run_groups(runner, groups)
    if stopped is not None:
        report.errors.append(str(stopped))
        report.stop_reason = report.stop_reason or stopped.reason
        report.resume_after = report.resume_after or stopped.resume_after
        log.warning("discovery run stopped: %s", stopped)
    done = sum(1 for g in groups if db.was_seen(g.key))
    report.remaining_groups = max(0, report.groups_unseen - done)
    report.remaining_calls = report.remaining_groups * max(1, d.proposer_runs)
    if stopped is None and report.remaining_groups and len(groups) >= limit:
        report.stop_reason = STOP_GROUP_LIMIT
    report.day_cost_usd = runner.costs.day_usd()
    log.info("discovery: %s", report)
    return report


async def _run_groups(runner: _Runner, groups: Sequence[CandidateGroup]) -> _StopRun | None:
    """Ask the groups in waves: as many groups as ``max_parallel_calls`` / proposer runs allow are
    prepared in order (their checks reserve their calls), their calls run together (at most
    ``max_parallel_calls`` at once), and their replies are ingested in group order - so what is
    saved, and which group a relationship is first found in, never depends on which call finishes
    first. With inline verification one group at a time (its verifier calls follow its proposer
    calls, and the next group's cost estimate counts them). Returns the _StopRun that ended the
    run, else None (every group done)."""
    d = runner.settings.discovery
    size = 1 if d.verify_mode == "inline" else max(1, d.max_parallel_calls // max(1, d.proposer_runs))
    stopped: _StopRun | None = None
    i = 0
    while i < len(groups) and stopped is None:
        wave: list[_Prepared] = []
        reserved, reserved_usd = 0, 0.0
        while i < len(groups) and len(wave) < size:
            try:
                prepared = await runner._prepare(groups[i], reserved, reserved_usd)
            except _StopRun as exc:
                stopped = exc
                break
            except Exception as exc:  # one group never ends the run
                runner.group_failed(groups[i], "preparing the group", exc)
                prepared = None
            i += 1
            if prepared is not None:
                wave.append(prepared)
                reserved += prepared.runs
                reserved_usd += prepared.estimate
        asked = await asyncio.gather(*(runner._ask(p) for p in wave), return_exceptions=True)
        for p, got in zip(wave, asked, strict=True):
            if isinstance(got, BaseException):
                if not isinstance(got, Exception):  # cancelled / interrupted: not a group's failure
                    raise got
                if isinstance(got, _StopRun):
                    stopped = stopped or got
                else:
                    runner.group_failed(p.group, "asking the proposer", got)
                continue
            replies, failed, stop = got
            try:
                await runner._ingest(p, replies, failed, stop)
            except _StopRun as exc:  # the rest of the wave is ingested still: its replies came back
                stopped = stopped or exc
            except Exception as exc:  # one group never ends the run
                runner.group_failed(p.group, "processing the replies", exc)
    return stopped
