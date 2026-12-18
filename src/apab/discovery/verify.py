"""Verification on demand (``apab discover verify``): verify the PROPOSED relationships that matter.

With ``discovery.verify_mode = "on_demand"`` a discovery run saves every proposal that passes the
deterministic checks as PROPOSED, without verifier calls; ``apab observe`` observes PROPOSED
relationships provisionally (``observe.statuses``), and nothing is traded or counted by the study
before it is VERIFIED. This module verifies them, the ones the observation saw first:

1. The queue (``verification_queue``): PROPOSED relationships, plus those SUSPENDED because the
   verdict template they inherited was found in disagreement (``pipeline.template_suspended``;
   never one a person suspended or rejected). First every one with windows in ``observe.db``
   (``obs_windows``, opened read-only: ``apab observe`` may be writing it), by their best window
   (max ``peak_profit``) descending, then their total window duration descending; then, with
   ``include_all``, every other one: top-tier proposals first, then by the liquidity of their
   members' events (the most liquid event), then oldest first. Ties by id: deterministic.
2. Each one is read again from the catalog (its markets and events as they are now; with a
   Gamma client their clarifications are refreshed first, as a discovery run does - a market
   whose clarifications cannot be fetched leaves it for a later run), the deterministic checks
   (``pipeline.check_relationship``) run again - rules may have changed; problems -> REJECTED,
   no LLM call - and it is verified exactly as an inline discovery run verifies a proposal
   (``pipeline._Session.decide``): its verdict template is reused when one is usable (with the
   audit sample), else ``num_verifiers`` verifier calls (stopping at the first dissent),
   ``auto_all`` activation rules as for inline verification, and a complete outcome stores the
   template. The record of what it was checked against (``RULES_FINGERPRINTS``,
   ``NEGRISK_EVENT_MARKETS``) is the catalog it was verified on.
3. Saving is a compare-and-set against the row read in step 2: a change saved meanwhile (a
   person's ``apab rel ...``, a discovery run, the monitor) wins and is reported, not
   overwritten.

The limits of a discovery run apply to one invocation: ``max_llm_calls_per_run``, the per-run
cost cap ``max_cost_usd_per_run`` (all passes of a ``--loop`` together), the shared UTC-day cap
``max_cost_usd_per_day`` (all runs and commands), checked before every relationship's verifier
calls with their estimated cost; a usage limit stops the invocation gracefully. LLM calls are
recorded with purpose "verify". Near misses (relationships whose basket came close to profit
without a window) are not used: ``obs_landscape`` has gaps for negRisk partitions only.
"""

from __future__ import annotations

import asyncio
import logging
import math
import sqlite3
import time
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from apab.config import PROMPT_NOTES, Settings
from apab.discovery.candidates import TIER_TOP
from apab.discovery.catalog import ClarificationSource, refresh_clarifications
from apab.discovery.llm import LLMBackend, LLMResult
from apab.discovery.pipeline import (
    ACCEPTED_PROBLEMS,
    NEGRISK_EVENT_MARKETS,
    PROPOSER_TIER,
    RULES_CHANGE,
    RULES_FINGERPRINTS,
    TEMPLATE_AUDIT,
    TEMPLATE_KEY,
    TEMPLATE_OF,
    TEMPLATE_SUSPENDED,
    _accepts,
    _Decision,
    _events_of,
    _Incomplete,
    _Session,
    _status_note,
    _StopRun,
    _stored_problems,
    _template_usable,
    call_cost,
    check_relationship,
    event_markets_for,
    member_fingerprints,
    negrisk_event_markets,
    relationship_risk_notes,
    template_suspended,
)
from apab.discovery.prompts import ARROW_TEST, CASES, implications, recheck_block, verdict_failure_category
from apab.discovery.runlock import DiscoveryBusy, DiscoveryLock, discovery_lock_path
from apab.discovery.templates import audit_selected, template_key
from apab.logic.dsl import DSLError, Implies, Node, Not, Var, parse_constraint, strip_comment, to_text
from apab.models import Event, Market, Relationship, RelationshipKind, RelationshipStatus
from apab.observe.verify_requests import NEAR, OPEN, SAMPLE, TRIGGERS, UID_KEY, definition_hash
from apab.storage.db import Database, utc_now_iso

log = logging.getLogger(__name__)

OBSERVED = "observed"  # QueueItem.reason: has windows in observe.db
PROPOSED = "proposed"  # QueueItem.reason: no window (queued by include_all)
VERIFIED_ON_DEMAND = "verified_on_demand"  # in Relationship.verification: {"at", "queue", "windows", ...}
# Relationship.verification entries a new verification replaces (they described the previous one)
_REPLACED = ("verdicts", "verifiers_required", "auto_activation_blocked", TEMPLATE_OF, TEMPLATE_AUDIT, TEMPLATE_KEY,
             TEMPLATE_SUSPENDED, RULES_CHANGE, ACCEPTED_PROBLEMS)


@dataclass(frozen=True)
class QueueItem:
    """One relationship to verify, with why it is where it is in the queue."""

    rel_id: str
    reason: str  # OBSERVED | PROPOSED
    status: str  # its status when queued ("proposed", or "suspended" by a template audit)
    title: str = ""
    windows: int = 0  # its windows in observe.db
    peak_profit: float | None = None  # the best window's peak profit (USD)
    duration_ms: int = 0  # total duration of its windows
    tier: str = ""  # PROPOSER_TIER of its proposal ("" for code ladders and older rows)
    liquidity: float = 0.0  # the most liquid member event's liquidity

    def as_dict(self) -> dict[str, Any]:
        return {"id": self.rel_id, "reason": self.reason, "status": self.status, "title": self.title,
                "windows": self.windows, "peak_profit": self.peak_profit, "duration_s": self.duration_ms / 1000.0,
                "tier": self.tier, "liquidity": self.liquidity}


@dataclass
class VerifyReport:
    """Summary of one ``apab discover verify`` invocation (all passes of a ``--loop``)."""

    queued: int = 0  # relationships in the queue (the last pass)
    from_observe: int = 0  # of them, with windows in observe.db
    examined: int = 0  # relationships worked on (all passes)
    verified: int = 0  # saved VERIFIED or ACTIVE (template reuse included)
    activated: int = 0  # of them, ACTIVE (auto_all)
    rejected: int = 0  # saved REJECTED (checks, verifier dissent or an "invalid" template)
    rejected_by_checks: int = 0  # of them, by the deterministic checks (no LLM call)
    template_reused: int = 0  # verdicts taken from a verdict template (no verifier call)
    template_audited: int = 0  # reuses picked for an audit and verified for real
    template_disagreed: int = 0  # real verifications that disagreed with a template
    suspended_by_audit: list[str] = field(default_factory=list)  # inheritors suspended after a disagreement
    # queued but left as they were: no longer verifiable (status changed), changed while being
    # verified, clarifications not fetched, or a verifier call failed (retried by a later run)
    skipped: int = 0
    llm_calls: int = 0
    errors: list[str] = field(default_factory=list)
    usage_limit_reached: bool = False
    budget_exhausted: bool = False
    cost_usd: float = 0.0  # API-equivalent USD of this invocation's LLM calls
    cost_by_tier: dict[str, float] = field(default_factory=dict)
    day_cost_usd: float = 0.0  # the UTC day's API-equivalent USD (all runs) when it ended
    cost_cap: str = ""  # pipeline.RUN_CAP / DAY_CAP when that cap stopped it
    stopped: str = ""  # why it stopped early ("" = the queue was worked through)
    stop_reason: str = ""  # pipeline.STOP_* of that stop ("" = not stopped)
    resume_after: str | None = None  # window_budget / usage_limit: when it may go on (UTC ISO; None: unknown)
    relationship_ids: list[str] = field(default_factory=list)  # saved, in order
    clarifications_failed: dict[str, str] = field(default_factory=dict)
    observe_db: str | None = None
    observe_error: str = ""  # why observe.db could not be read ("" = read, or none given)
    passes: int = 0
    dry_run: bool = False
    items: list[dict[str, Any]] = field(default_factory=list)  # the queue as worked on / (dry run) as it is


# --------------------------------------------------------------------------------------
# Queue
# --------------------------------------------------------------------------------------


def _open_observe_readonly(path: str | Path) -> sqlite3.Connection:
    p = Path(path).expanduser()
    if not p.is_file():
        raise FileNotFoundError(f"no observation database at {p}")
    conn = sqlite3.connect(p.resolve().as_uri() + "?mode=ro", uri=True, timeout=5.0, isolation_level=None)
    conn.execute("PRAGMA busy_timeout = 5000")
    conn.execute("PRAGMA query_only = 1")
    return conn


def observed_windows(path: str | Path) -> dict[str, tuple[float | None, int, int]]:
    """relationship id -> (max peak_profit or None, total window duration in ms, windows) from
    ``obs_windows`` of the observation database at ``path``, opened read-only (never created or
    written; ``apab observe`` may be writing it - one read transaction). A file without
    ``obs_windows`` gives {}. Raises OSError / sqlite3.Error when it cannot be read."""
    conn = _open_observe_readonly(path)
    try:
        conn.execute("BEGIN")
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
        if "obs_windows" not in tables:
            return {}
        rows = conn.execute(
            "SELECT relationship_id, MAX(peak_profit), "
            "SUM(MAX(0, COALESCE(closed_ms, last_seen_ms) - opened_ms)), COUNT(*) "
            "FROM obs_windows GROUP BY relationship_id").fetchall()
        conn.execute("COMMIT")
    finally:
        conn.close()
    return {str(rid): (None if peak is None else float(peak), int(dur or 0), int(n)) for rid, peak, dur, n in rows}


# --------------------------------------------------------------------------------------
# Judging a past window: the deterministic checks of the markets' state of today do not decide
# --------------------------------------------------------------------------------------
# A request is about the relationship as it was when it was requested (its window opened, the
# sample was drawn): its markets were open then. A judge that runs later (the nightly judge,
# ``apab discover judge``, ``--from-requests`` without status changes) finds many of them closed,
# resolved or no longer tradeable; those checks of ``check_relationship`` ("market X is closed",
# "only N tradeable market(s)") describe today, not the relationship, so they are run on the
# markets as if open (``as_open``) and only named in the verdict's issues (``STATE_OF_TODAY``).
# Every other check (constraints, aliases, worlds, negRisk exhaustiveness, date ladders: the
# relationship's logic on its stored rules) decides as always. A member whose rules are gone
# from the catalog (no row, or no rules text) cannot be judged: an error, the request stays
# pending. The model is shown the stored rules without the markets' state of today
# (``_Session.market_state``) and, with the "live_now" note, the time of the request.

STATE_OF_TODAY = "skipped at judging (state of today)"


def as_open(m: Market) -> Market:
    """``m`` as an open, tradeable market (its state of today removed; placeholder kept: an
    unnamed outcome is part of the relationship's definition, not of its state)."""
    return replace(m, active=True, closed=False, accepting_orders=True, enable_order_book=True,
                   resolution_status="", v2_resolution_status="")


def rules_gone(rel: Relationship, markets: Mapping[str, Market]) -> list[str]:
    """The aliases of members whose rules cannot be shown: not in the catalog, or no rules text."""
    out = []
    for rm in rel.markets:
        m = markets.get(rm.condition_id) if rm.condition_id else None
        if m is None or not str(m.description or "").strip():
            out.append(rm.alias)
    return out


def as_of_clock(ms: int | None, clock: Callable[[], datetime] | None = None) -> Callable[[], datetime] | None:
    """The clock of a judge's prompt (the "live_now" note's current time): the time of the
    request (``ms``), when the markets were open; ``clock`` when there is none."""
    if ms is None:
        return clock
    at = datetime.fromtimestamp(ms / 1000.0, tz=UTC)
    return lambda: at


def _verifiable(rel: Relationship) -> bool:
    return rel.status is RelationshipStatus.PROPOSED or template_suspended(rel)


def judgeable(rel: Relationship) -> bool:
    """The nightly judge (``discovery.verify_judge_any_status``) gives a decide-only verdict on
    any relationship but a RETIRED one or a negRisk partition (never requested anyway)."""
    return rel.status is not RelationshipStatus.RETIRED and rel.kind is not RelationshipKind.NEGRISK_PARTITION


def _liquidity(rel: Relationship, markets: Mapping[str, Any], cache: dict[str, Event | None], db: Database) -> float:
    members = [markets[rm.condition_id] for rm in rel.markets if rm.condition_id in markets]
    events = _events_of(db, members, cache)
    return max((ev.liquidity for ev in events.values()), default=0.0)


def verification_queue(db: Database, *, observed: Mapping[str, tuple[float | None, int, int]] | None = None,
                       include_all: bool = False) -> list[QueueItem]:
    """The relationships to verify, in order (see the module docstring): those with windows in
    ``observed`` (``observed_windows``) first, then - with ``include_all`` - the rest. Reads only."""
    observed = observed or {}
    rels = [r for r in db.list_relationships(status=(RelationshipStatus.PROPOSED, RelationshipStatus.SUSPENDED))
            if _verifiable(r)]
    seen: list[QueueItem] = []
    rest: list[tuple[Relationship, float]] = []
    markets = db.get_markets(rm.condition_id for r in rels for rm in r.markets if rm.condition_id) if include_all else {}
    cache: dict[str, Event | None] = {}
    for rel in rels:
        tier = str(rel.verification.get(PROPOSER_TIER) or "")
        if rel.id in observed:
            peak, duration, n = observed[rel.id]
            seen.append(QueueItem(rel.id, OBSERVED, str(rel.status), rel.title, n, peak, duration, tier))
        elif include_all:
            rest.append((rel, _liquidity(rel, markets, cache, db)))
    seen.sort(key=lambda i: (i.peak_profit is None, -(i.peak_profit or 0.0), -i.duration_ms, i.rel_id))
    rest.sort(key=lambda p: (str(p[0].verification.get(PROPOSER_TIER) or "") != TIER_TOP, -p[1], p[0].created_at,
                             p[0].id))
    return seen + [QueueItem(r.id, PROPOSED, str(r.status), r.title, tier=str(r.verification.get(PROPOSER_TIER) or ""),
                             liquidity=liq) for r, liq in rest]


# --------------------------------------------------------------------------------------
# Verification
# --------------------------------------------------------------------------------------


class OnDemandVerifier:
    """Verifies queued relationships with one ``pipeline._Session`` - one call budget and one
    per-run cost cap for every pass (``run_pass``) of an invocation."""

    def __init__(self, db: Database, settings: Settings, backend: LLMBackend | None, report: VerifyReport, *,
                 gamma: ClarificationSource | None = None, clock: Callable[[], datetime] | None = None):
        self.db = db
        self.settings = settings
        self.report = report
        self.session = _Session(db, settings, backend, report, gamma, clock=clock)  # type: ignore[arg-type]
        self.gamma = gamma
        self.last: tuple[Relationship, _Decision] | None = None  # the latest relationship decided
        # False (verification from the observer's requests without discovery.verify_requests_change_status,
        # the nightly judge, `apab discover judge`): decide only - neither the relationship nor a verdict
        # template is saved, no template counter, conflict mark or suspension (``_Session.decide(writes=False)``);
        # the caller records the verdict
        self.save_status = True
        # which relationships may be verified (``_verifiable``: PROPOSED or template-suspended; the
        # nightly judge: ``judgeable``; ``apab discover judge``: any)
        self.may_verify: Callable[[Relationship], bool] = _verifiable
        # True (decide-only judges of a past request: the nightly judge, ``apab discover judge``,
        # ``--from-requests`` without status changes): the checks of the markets' state of today do
        # not decide (see "Judging a past window" above); ``state_of_today`` names those skipped
        self.judging = False
        self.state_of_today: list[str] = []
        # where a decide-only verdict goes (for the log line): "" = nowhere (``apab discover judge``)
        self.recorded_in = "verification_results"

    def _queue(self, observe_db: str | Path | None, include_all: bool) -> list[QueueItem]:
        observed: dict[str, tuple[float | None, int, int]] = {}
        self.report.observe_db = str(observe_db) if observe_db is not None else None
        self.report.observe_error = ""
        if observe_db is not None:
            try:
                observed = observed_windows(observe_db)
            except (OSError, sqlite3.Error) as exc:
                self.report.observe_error = f"{type(exc).__name__}: {exc}"
                log.warning("verify: observation database %s not read: %s", observe_db, exc)
        queue = verification_queue(self.db, observed=observed, include_all=include_all)
        self.report.queued = len(queue)
        self.report.from_observe = sum(1 for i in queue if i.reason == OBSERVED)
        return queue

    async def run_pass(self, *, observe_db: str | Path | None = None, include_all: bool = False,
                       max_relationships: int | None = None, dry_run: bool = False) -> bool:
        """One pass over the queue as it is now (at most ``max_relationships``). False when the
        invocation must stop (call budget, cost cap, usage limit: ``report.stopped``)."""
        self.report.passes += 1
        queue = self._queue(observe_db, include_all)
        if max_relationships is not None:
            queue = queue[:max(0, max_relationships)]
        if dry_run:
            self.report.dry_run = True
            self.report.items = [{**i.as_dict(), "template": self._template_outlook(i)} for i in queue]
            return True
        reached = self.session.costs.reached() if queue else None
        if reached is not None:
            self.report.cost_cap = reached[0]
            self.report.stopped = f"cost cap: {reached[1]}"
            self.report.errors.append(f"{self.report.stopped}; nothing verified")
            return False
        for item in queue:
            try:
                outcome = await self._verify_one(item)
            except _StopRun as exc:
                self.report.stopped = str(exc)
                self.report.errors.append(str(exc))
                log.warning("verify stopped: %s", exc)
                return False
            self.report.items.append({**item.as_dict(), "outcome": outcome})
        return True

    def _template_outlook(self, item: QueueItem) -> str:
        """Dry run: what template reuse would do for ``item`` now (reads only)."""
        d = self.settings.discovery
        rel = self.db.get_relationship(item.rel_id)
        if not d.template_reuse or rel is None:
            return "off" if not d.template_reuse else "gone"
        markets = self.db.get_markets(rm.condition_id for rm in rel.markets if rm.condition_id)
        if any(rm.condition_id not in markets for rm in rel.markets):
            return "member missing"
        events = _events_of(self.db, markets.values(), {})
        key = template_key(rel, markets, events, event_markets=event_markets_for(self.db, rel, markets))
        tpl = self.db.get_verdict_template(key)
        if tpl is None:
            return "none"
        if not _template_usable(tpl, max(1, d.num_verifiers)):
            return "conflict" if tpl.get("conflict") else f"not usable ({tpl.get('verdict')}, {tpl.get('verifiers')})"
        if audit_selected(rel.id, key, d.template_audit_share):
            return f"audit ({tpl.get('verdict')})"
        return f"reuse {tpl.get('verdict')}"

    async def _verify_one(self, item: QueueItem) -> str:
        """Check and verify one queued relationship and save it; returns what happened (the saved
        status, or "skipped: ..."). Raises _StopRun."""
        db, report = self.db, self.report
        rel = db.get_relationship(item.rel_id)
        if rel is None or not self.may_verify(rel):
            report.skipped += 1
            return f"skipped: now {rel.status if rel is not None else 'gone'}"
        report.examined += 1
        cids = [rm.condition_id for rm in rel.markets if rm.condition_id]
        if self.gamma is not None:
            refresh = await refresh_clarifications(db, self.gamma, cids)
            if refresh.failed:
                report.clarifications_failed.update(refresh.failed)
                report.errors.append(f"{rel.id}: not verified - the clarifications of "
                                     f"{', '.join(sorted(refresh.failed))} could not be fetched")
                report.skipped += 1
                return "skipped: clarifications not fetched"
            if refresh.changed:
                fresh = db.get_relationship(item.rel_id)
                if fresh is None or not self.may_verify(fresh):
                    report.skipped += 1
                    return "skipped: changed meanwhile"
                rel = fresh
        read, was = rel.updated_at, rel.status
        markets = db.get_markets(cids)
        events = _events_of(db, markets.values(), {})
        event_markets = event_markets_for(db, rel, markets)
        if self.judging:
            problems = self._judging_checks(rel, markets, events, event_markets)
            if problems is None:
                report.skipped += 1
                return "skipped: rules gone from the catalog"
        else:
            problems = check_relationship(rel, markets, self.settings, event_markets=event_markets, events=events)
        notes = relationship_risk_notes(rel, markets)
        verification = {k: v for k, v in rel.verification.items() if k not in _REPLACED}
        verification |= {
            "checks": {"problems": _stored_problems(problems), "risk_notes": notes},
            RULES_FINGERPRINTS: member_fingerprints(rel, markets, events),
            NEGRISK_EVENT_MARKETS: negrisk_event_markets(rel, markets, events),
            VERIFIED_ON_DEMAND: {"at": utc_now_iso(), "queue": item.reason, "windows": item.windows,
                                 "peak_profit": item.peak_profit, "duration_s": item.duration_ms / 1000.0,
                                 "was": str(was)},
        }
        rel.verification = verification
        rel.risks = list(dict.fromkeys([*rel.risks, *notes]))
        rel.approved_by = rel.approved_at = None  # a new verification: any approval is granted anew
        if self.state_of_today:
            verification["checks"]["state_of_today"] = list(self.state_of_today)
        self.session.tier = str(verification.get(PROPOSER_TIER) or "")
        self.session.market_state = not self.judging
        decision = _Decision(RelationshipStatus.REJECTED)
        if problems:
            text = "rejected on demand: the deterministic checks found problems"
        else:
            try:
                decision = await self.session.decide(rel, markets, events, event_markets, precheck=True,
                                                     writes=self.save_status)
            except _Incomplete as exc:
                report.errors.append(str(exc))
                report.skipped += 1
                return "skipped: a verifier call failed"
            inherited = rel.verification.get(TEMPLATE_OF)
            if isinstance(inherited, dict):
                text = (f"verdict {inherited.get('verdict')} reused on demand from template {inherited.get('key')} "
                        f"(relationship {inherited.get('relationship_id')})")
            else:
                text = "verified on demand"
        _status_note(rel, decision.status, f"{text} (was {was})")
        self.last = (rel, decision)  # what was decided, saved or not (verify_from_requests records it)
        if not self.save_status:
            where = f"recorded in {self.recorded_in} only" if self.recorded_in else "nothing recorded"
            log.info("relationship %s (%s): judged %s (decide only: %s; status unchanged)", rel.id, rel.title,
                     "valid" if decision.status is not RelationshipStatus.REJECTED else "not valid", where)
            return f"{decision.status} (status not changed)"
        if not self.session.save(rel, decision.status, expected_updated_at=read, what="changed while it was being verified"):
            report.skipped += 1
            return "skipped: changed meanwhile"
        self.session.store_template(rel, decision)
        report.relationship_ids.append(rel.id)
        if decision.status is RelationshipStatus.REJECTED:
            report.rejected += 1
            report.rejected_by_checks += bool(problems)
        else:
            report.verified += 1
            report.activated += decision.status is RelationshipStatus.ACTIVE
        log.info("relationship %s (%s): %s on demand", rel.id, rel.title, decision.status)
        return str(decision.status)

    def _judging_checks(self, rel: Relationship, markets: Mapping[str, Market], events: Mapping[str, Event],
                        event_markets: Mapping[str, Sequence[Market]]) -> list[str] | None:
        """``check_relationship`` for a judge (``judging``): run on the markets as if open, so only
        the logic decides; the problems the markets' state of today adds go to
        ``state_of_today``. None (an error, ``report.errors``) when a member's rules are gone and
        no logic problem decides anyway."""
        s = self.settings
        opened = {cid: as_open(m) for cid, m in markets.items()}
        opened_events = {eid: [as_open(m) for m in ms] for eid, ms in event_markets.items()}
        problems = check_relationship(rel, opened, s, event_markets=opened_events, events=events)
        gone = rules_gone(rel, markets)
        missing = tuple(f"alias {a} does not map to a catalog market" for a in gone)
        logic = [p for p in problems if not p.startswith(missing)] if missing else problems
        if not logic and gone:
            self.report.errors.append(f"{rel.id}: not judged - the rules of {', '.join(gone)} are gone from the "
                                      "catalog (no market row or no rules text)")
            return None
        if any(not m.tradeable for m in markets.values()):
            real = check_relationship(rel, markets, s, event_markets=event_markets, events=events)
            self.state_of_today = [f"{STATE_OF_TODAY}: {p}" for p in real if p not in problems]
        return logic

    def finish(self) -> VerifyReport:
        self.report.day_cost_usd = self.session.costs.day_usd()
        return self.report


async def verify_relationships(
    db: Database, settings: Settings, backend: LLMBackend | None, *, observe_db: str | Path | None = None,
    include_all: bool = False, max_relationships: int | None = None, gamma: ClarificationSource | None = None,
    dry_run: bool = False, loop_seconds: float | None = None, max_passes: int | None = None,
    report: VerifyReport | None = None, clock: Callable[[], datetime] | None = None,
    sleep: Callable[[float], Awaitable[Any]] = asyncio.sleep,
) -> VerifyReport:
    """Verify the queued relationships (see the module docstring); never raises for LLM problems
    (they are in the report). ``max_relationships``: at most that many per pass. ``dry_run``:
    only the queue (``report.items``, with what template reuse would do) - no LLM call, no write;
    ``backend`` may be None then. ``loop_seconds``: after a pass, wait that long and read the
    queue again, until interrupted (or ``max_passes`` passes, for tests) or until a limit stops
    it. Pass ``report`` to keep the counts when the caller interrupts a loop."""
    report = report if report is not None else VerifyReport()
    if backend is None and not dry_run:
        raise ValueError("verify_relationships needs an LLM backend unless dry_run")
    verifier = OnDemandVerifier(db, settings, backend, report, gamma=gamma, clock=clock)
    try:
        while True:
            go_on = await verifier.run_pass(observe_db=observe_db, include_all=include_all,
                                            max_relationships=max_relationships, dry_run=dry_run)
            if not go_on or dry_run or loop_seconds is None:
                break
            if max_passes is not None and report.passes >= max_passes:
                break
            await sleep(max(0.0, loop_seconds))
    finally:
        verifier.finish()
    log.info("verify: %s", {k: v for k, v in vars(report).items() if k != "items"})
    return report


# --------------------------------------------------------------------------------------
# Verification from the observer's requests (``apab discover verify --from-requests``)
# --------------------------------------------------------------------------------------
# The observer writes ``obs_verify_requests`` (apab.observe.verify_requests); this loop reads them
# read-only and answers each with one apab.db ``verification_results`` row (keyed by the
# observe.db's ``verify_uid`` and the request id, so a request is answered once):
#
# * order: ``open`` > ``near`` > ``sample``, then by profit x size where known (an open request: its
#   window's peak profit; a near one: -gap x size), then the oldest first;
# * a relationship's pending requests are answered together: the first with the verification,
#   the others with the same verdict marked ``reused``; a relationship that already has a verdict
#   for its current definition (``definition_hash``) - in this table, or from an earlier automated
#   verification stored on it - is answered from it (``reused``, no call); a request made for an
#   older definition is answered with an error (the observer asks again for the new one);
# * a real verification is exactly ``apab discover verify``'s (``OnDemandVerifier._verify_one``:
#   checks again, template reuse with audits, ``num_verifiers`` verifier calls), but its verdict is
#   recorded in ``verification_results`` only: the relationship's status (and a verdict template)
#   is saved, by the usual compare-and-set, only with ``discovery.verify_requests_change_status``
#   (a verdict must not change what the observer follows). It is only started while fewer than
#   ``discovery.verify_max_per_day`` relationships (UTC day) and ``verify_max_per_window`` (rolling
#   ``window_hours``) were verified with calls. Each trigger has its own share of EVERY cap
#   (``verify_share_sample`` / ``_open`` / ``_near``, :func:`share_allocation`): near requests
#   arrive by the hundred an hour and would otherwise take every cap, and ``sample`` is the only
#   trigger that supports a validity estimate. A share a trigger cannot use (nothing waiting)
#   flows to the others in the order sample, open, near. A pass serves sample first (groups
#   round-robin, each in increasing ``u``: the estimator's ``q_eff`` needs every request of a
#   group below a ``u`` answered; round-robin keeps a big group from starving a small one), then
#   open (best window first), then near. A sample request is answered by its own verification
#   unless a verdict for the definition exists already (then reused, ``source_trigger`` saying
#   which trigger's verification produced it); a relationship's other requests ride on the
#   verification of its first request that has a share left (counted for that trigger). The
#   rolling call window, the cost caps and the usage limit of discovery apply, and
#   the data directory's discovery lock is taken for each one (not between them: a discovery pass
#   holding it makes the request wait for a later poll, or ``wait_lock_s`` seconds);
# * latency: ``picked_ms`` is taken once the lock is held, right before the work starts, and
#   ``done_ms`` once the verdict is saved (both wall-clock ms): queue wait = picked - requested,
#   model time = done - picked. A reused answer has picked = done = the moment it was answered.
# * a verifier call that fails, clarifications that cannot be fetched, or a relationship gone
#   meanwhile leave the request pending (retried after RETRY_AFTER_MS, at most TRANSIENT_ATTEMPTS
#   times per process, then answered with the error).

REQUESTED = "requested"  # QueueItem.reason of a request's verification
TRIGGER_RANK = {t: i for i, t in enumerate(TRIGGERS)}
SHARE_ORDER = (SAMPLE, OPEN, NEAR)  # serving order, and the order an unused share flows in
TRANSIENT_ATTEMPTS = 3
RETRY_AFTER_MS = 30 * 60_000
PAUSE_MS = 5 * 60_000  # after a usage limit / call window stop without a resume time
_DAY_MS = 86_400_000
_CONFIDENCE = {"low": 0, "medium": 1, "high": 2}


@dataclass(frozen=True)
class VerifyRequest:
    """One row of ``obs_verify_requests``, with the profit it is ordered by."""

    req_id: int
    rid: str
    trigger: str
    requested_ms: int
    def_hash: str
    window_id: int | None = None
    gap: float | None = None
    size: float | None = None
    profit: float | None = None
    u: float | None = None  # sample: the draw hash (served in this order)
    group: str = ""  # sample: its provenance group (sample_group; "" in an older observe.db)

    def order_key(self) -> tuple[Any, ...]:
        return (TRIGGER_RANK.get(self.trigger, len(TRIGGER_RANK)), self.profit is None, -(self.profit or 0.0),
                self.u if self.u is not None else 0.0, self.requested_ms, self.req_id)


@dataclass
class RequestReport:
    """Summary of ``apab discover verify --from-requests`` (all passes)."""

    passes: int = 0
    requests: int = 0  # in observe.db (the last pass)
    pending: int = 0  # not answered yet (the last pass, before it worked)
    answered: int = 0  # rows written (all passes)
    verified: int = 0  # relationships verified with model calls
    reused: int = 0  # requests answered from an earlier verdict
    error_rows: int = 0  # requests answered with an error
    llm_calls: int = 0
    capped: str = ""  # the cap that held the last real verification back ("" = none)
    lock_busy: int = 0  # real verifications put off because a discovery run held the lock
    stopped: str = ""  # the last usage-limit / budget stop
    paused_until_ms: int | None = None
    # the last pass, per trigger: answered (rows), verified (with model calls), waiting (requests
    # left pending), allowed (verifications its share of the caps allowed at the pass's start)
    by_trigger: dict[str, dict[str, int | None]] = field(default_factory=dict)
    observe_error: str = ""
    obs_uid: str | None = None
    errors: list[str] = field(default_factory=list)
    items: list[dict[str, Any]] = field(default_factory=list)  # dry run: the pending queue in order


def _columns(conn: sqlite3.Connection, table: str) -> set[str]:
    return {r[1] for r in conn.execute(f"PRAGMA table_info({table})")}


def share_allocation(cap: int, used: Mapping[str, int], waiting: Mapping[str, int],
                     shares: Mapping[str, float], order: Sequence[str] = SHARE_ORDER) -> dict[str, int]:
    """New verifications each trigger may start under one cap: its share of ``cap`` (largest
    remainder, ties in ``order``) as far as it has requests waiting, the share it cannot use
    flowing to the others in ``order`` (default SHARE_ORDER; the nightly judge: its triggers);
    never more than ``cap`` minus everything ``used`` (relationships already verified in the
    cap's period, per trigger). A trigger that used more
    than its share before (when the others had nothing waiting) keeps it, but gets nothing new
    until the period frees it."""
    total = sum(max(0.0, shares.get(t, 0.0)) for t in order) or 1.0
    exact = {t: cap * max(0.0, shares.get(t, 0.0)) / total for t in order}
    quota = {t: int(exact[t]) for t in order}
    for t in sorted(order, key=lambda t: (-(exact[t] - quota[t]), order.index(t)))[:cap - sum(quota.values())]:
        quota[t] += 1
    demand = {t: max(0, used.get(t, 0)) + max(0, waiting.get(t, 0)) for t in order}
    alloc = {t: max(used.get(t, 0), min(quota[t], demand[t])) for t in order}
    spare = cap - sum(alloc.values())
    for t in order:
        extra = min(spare, demand[t] - alloc[t])
        if extra > 0:
            alloc[t] += extra
            spare -= extra
    room = max(0, cap - sum(max(0, used.get(t, 0)) for t in order))
    out = {}
    for t in order:
        out[t] = min(max(0, alloc[t] - used.get(t, 0)), room)
        room -= out[t]
    return out


def sample_order(requests: list[VerifyRequest]) -> list[VerifyRequest]:
    """Sample requests in serving order: each provenance group in increasing ``u``, the groups
    round-robin (the group with the lowest pending ``u`` first in each round)."""
    groups: dict[str, list[VerifyRequest]] = {}
    for r in requests:
        groups.setdefault(r.group, []).append(r)
    queues = [sorted(g, key=lambda r: (r.u if r.u is not None else 1.0, r.req_id)) for g in groups.values()]
    queues.sort(key=lambda q: (q[0].u if q[0].u is not None else 1.0, q[0].req_id))
    out: list[VerifyRequest] = []
    depth = 0
    while any(depth < len(q) for q in queues):
        out.extend(q[depth] for q in queues if depth < len(q))
        depth += 1
    return out


def read_requests(path: str | Path) -> tuple[str | None, list[VerifyRequest]]:
    """(observe.db's verify_uid, every request) read-only, in one read transaction. A file
    without requests gives (uid or None, [])."""
    conn = _open_observe_readonly(path)
    try:
        conn.execute("BEGIN")
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
        if "obs_verify_requests" not in tables:
            return None, []
        meta = conn.execute("SELECT value FROM obs_meta WHERE key = ?", (UID_KEY,)).fetchone()
        windows = "obs_windows" in tables
        rows = conn.execute(
            "SELECT r.req_id, r.rid, r.trigger, r.requested_ms, r.def_hash, r.window_id, r.gap_at_request, "
            "r.size_at_request, r.u, " + ("w.peak_profit, " if windows else "NULL, ") +
        ("r.sample_group " if "sample_group" in _columns(conn, "obs_verify_requests") else "NULL ") +
            "FROM obs_verify_requests r " + ("LEFT JOIN obs_windows w ON w.id = r.window_id " if windows else "")
        ).fetchall()
        conn.execute("COMMIT")
    finally:
        conn.close()
    out = []
    for req_id, rid, trigger, requested, def_hash, wid, gap, size, u, peak, group in rows:
        profit = peak if peak is not None else (-gap * size if gap is not None and size is not None else None)
        out.append(VerifyRequest(int(req_id), str(rid), str(trigger), int(requested), str(def_hash),
                                 None if wid is None else int(wid), gap, size,
                                 None if profit is None else float(profit), None if u is None else float(u),
                                 str(group or "")))
    return (str(meta[0]) if meta and meta[0] else None), out


def verdict_of(rel: Relationship) -> dict[str, Any] | None:
    """The automated verdict stored on ``rel`` (its verifiers' verdicts, else the verdict template
    it inherited, else the deterministic checks' rejection), as a ``verification_results`` row
    part; None when it has none (or an incomplete one). A "valid" that the pipeline does not
    accept (low confidence, or a counterexample) is "uncertain". The checks a judge skipped as the
    markets' state of today (``STATE_OF_TODAY``) are added to the issues; they never change the
    verdict."""
    answer = _verdict_of(rel)
    checks = rel.verification.get("checks")
    skipped = checks.get("state_of_today") if isinstance(checks, dict) else None
    if answer is not None and skipped:
        answer["issues"] = [*answer.get("issues", []), *(str(x) for x in skipped)]
    return answer


def _verdict_of(rel: Relationship) -> dict[str, Any] | None:
    ver = rel.verification
    verdicts = [v for v in ver.get("verdicts") or [] if isinstance(v, dict)]
    if verdicts:
        models = ",".join(sorted({str(v.get("model")) for v in verdicts if v.get("model")}))
        dissent = next((v for v in verdicts if not _accepts(v)), None)
        if dissent is None:
            if len(verdicts) < int(ver.get("verifiers_required") or len(verdicts)):
                return None
            confidence = min((str(v.get("confidence") or "") for v in verdicts), key=lambda c: _CONFIDENCE.get(c, -1))
            return {"verdict": "valid", "failure_category": "none", "confidence": confidence or None,
                    "issues": [str(i) for v in verdicts for i in v.get("issues") or []], "model": models}
        verdict = str(dissent.get("verdict") or "")
        issues = [str(i) for i in dissent.get("issues") or []]
        if verdict not in ("invalid", "uncertain"):
            verdict = "uncertain"
            issues.append("answered valid, but with low confidence or a counterexample")
        if str(dissent.get("counterexample") or "").strip():
            issues.append(f"counterexample: {dissent['counterexample']}")
        category = verdict_failure_category(dissent)
        return {"verdict": verdict, "failure_category": category if category not in (None, "none") else "other",
                "confidence": dissent.get("confidence"), "issues": issues, "model": models}
    tpl = ver.get(TEMPLATE_OF)
    if isinstance(tpl, dict) and tpl.get("verdict") in ("valid", "invalid"):
        valid = tpl["verdict"] == "valid"
        return {"verdict": tpl["verdict"], "failure_category": "none" if valid else "other", "confidence": None,
                "issues": [f"verdict template {tpl.get('key')} (relationship {tpl.get('relationship_id')})"],
                "model": "template", "template": True}
    checks = ver.get("checks") if isinstance(ver.get("checks"), dict) else {}
    problems = checks.get("problems") or []
    if problems and rel.status is RelationshipStatus.REJECTED:
        return {"verdict": "invalid", "failure_category": "other", "confidence": None,
                "issues": [str(p) for p in problems], "model": "checks"}
    return None


class RequestVerifier:
    """Answers the observer's verification requests (see the comment above); one instance per
    invocation (its retry and pause state lives here)."""

    def __init__(self, db: Database, settings: Settings, backend: LLMBackend | None, report: RequestReport, *,
                 observe_db: str | Path, gamma: ClarificationSource | None = None, lock: Any = None,
                 wait_lock_s: float = 0.0, wall_ms: Callable[[], int] | None = None,
                 clock: Callable[[], datetime] | None = None):
        self.db = db
        self.settings = settings
        self.backend = backend
        self.report = report
        self.observe_db = observe_db
        self.gamma = gamma
        self.lock = lock if lock is not None else DiscoveryLock(discovery_lock_path(settings.general.data_dir))
        self.wait_lock_s = max(0.0, float(wait_lock_s))
        self.wall_ms = wall_ms or (lambda: int(time.time() * 1000))
        self.clock = clock
        self._attempts: dict[str, int] = {}
        self._retry_at: dict[str, int] = {}
        self._done_now: set[int] = set()  # requests answered in this pass
        self._blocked: set[str] = set()  # this pass: no more real verifications of these triggers (lock, pause)
        self._allowed: dict[str, int | None] = {}  # this pass: verifications each trigger may still start
        self._verified_by: dict[str, int] = {}

    def allowance(self, now_ms: int, waiting: Mapping[str, int]) -> dict[str, int | None]:
        """Verifications each trigger may start now (None: no cap), each cap shared by
        :func:`share_allocation` (the day's first, then the window's on what the day allows);
        ``report.capped`` names the cap that holds a waiting trigger back."""
        d = self.settings.discovery
        shares = {SAMPLE: d.verify_share_sample, OPEN: d.verify_share_open, NEAR: d.verify_share_near}
        allowed: dict[str, int | None] = dict.fromkeys(SHARE_ORDER)
        self.report.capped = ""
        self._cap = None
        caps = []
        if d.verify_max_per_day > 0:
            caps.append((d.verify_max_per_day, now_ms - now_ms % _DAY_MS, "verify_max_per_day",
                         "relationships verified today (UTC)"))
        if d.verify_max_per_window > 0:
            caps.append((d.verify_max_per_window, now_ms - int(d.window_hours * 3_600_000), "verify_max_per_window",
                         f"relationships verified in the last {d.window_hours:g} h"))
        for cap, since, name, what in caps:
            used = {t: self.db.verified_relationships_since(since, triggers=(t,)) for t in SHARE_ORDER}
            want = {t: waiting.get(t, 0) if allowed[t] is None else min(waiting.get(t, 0), allowed[t] or 0)
                    for t in SHARE_ORDER}
            got = share_allocation(cap, used, want, shares)
            for t in SHARE_ORDER:
                allowed[t] = got[t]
                if got[t] < waiting.get(t, 0) and not self.report.capped:
                    self._cap = (cap, since, name, what, t)
                    self.report.capped = self._capped_text()
        return allowed

    _cap: tuple[int, int, str, str, str] | None = None

    def _capped_text(self) -> str:
        """The cap that holds a trigger back, with the counts as they stand now (also after the
        pass's own verifications: the text is written again at the end of the pass)."""
        if self._cap is None:
            return ""
        cap, since, name, what, t = self._cap
        used = {k: self.db.verified_relationships_since(since, triggers=(k,)) for k in SHARE_ORDER}
        return f"{name} ({cap}): {sum(used.values())} {what} ({', '.join(f'{k} {v}' for k, v in used.items())}); {t} waits"

    def pending(self) -> tuple[str | None, list[VerifyRequest]]:
        rep = self.report
        try:
            uid, requests = read_requests(self.observe_db)
        except (OSError, sqlite3.Error) as exc:
            rep.observe_error = f"{type(exc).__name__}: {exc}"
            log.warning("verify: observation database %s not read: %s", self.observe_db, exc)
            return None, []
        rep.observe_error = ""
        rep.obs_uid = uid
        rep.requests = len(requests)
        if uid is None:
            return None, []
        answered = self.db.verification_answered(uid)
        pending = sorted((r for r in requests if r.req_id not in answered), key=VerifyRequest.order_key)
        rep.pending = len(pending)
        return uid, pending

    async def run_pass(self, *, dry_run: bool = False) -> None:
        """Answer what can be answered now, in order (sample, open, near; see the comment above)."""
        self.report.passes += 1
        uid, pending = self.pending()
        if dry_run:
            self.report.items = [{"req_id": r.req_id, "rid": r.rid, "trigger": r.trigger,
                                  "requested_ms": r.requested_ms, "profit": r.profit} for r in pending]
            return
        if uid is None:
            return
        groups: dict[str, list[VerifyRequest]] = {}
        for r in pending:
            groups.setdefault(r.rid, []).append(r)
        waiting = {t: len({r.rid for r in pending if r.trigger == t}) for t in SHARE_ORDER}
        self._allowed = self.allowance(self.wall_ms(), waiting)
        allowed = dict(self._allowed)
        self._blocked = set()
        self._done_now = set()
        self._verified_by = dict.fromkeys(SHARE_ORDER, 0)
        order = [r.rid for r in sample_order([r for r in pending if r.trigger == SAMPLE])]
        order += [r.rid for t in (OPEN, NEAR) for r in pending if r.trigger == t]  # pending is in order_key order
        seen: set[str] = set()
        for rid in order:
            if rid in seen:
                continue
            seen.add(rid)
            if self._retry_at.get(rid, 0) > self.wall_ms():
                continue
            await self._answer(uid, rid, [r for r in groups[rid] if r.req_id not in self._done_now])
        by = {}
        for t in SHARE_ORDER:
            mine = [r for r in pending if r.trigger == t]
            by[t] = {"answered": sum(1 for r in mine if r.req_id in self._done_now), "verified": self._verified_by[t],
                     "waiting": sum(1 for r in mine if r.req_id not in self._done_now), "allowed": allowed[t]}
        self.report.by_trigger = by
        if self.report.capped:
            self.report.capped = self._capped_text()  # the counts after this pass's verifications
        log.info("verify --from-requests pass: %s", by)

    async def _answer(self, uid: str, rid: str, group: list[VerifyRequest]) -> None:
        settled = self._settle(uid, rid, group)
        if settled is not None:
            await self._verify(uid, *settled)

    def _settle(self, uid: str, rid: str, group: list[VerifyRequest], *,
                may_verify: Callable[[Relationship], bool] = _verifiable,
                ) -> tuple[Relationship, list[VerifyRequest]] | None:
        """Answer what needs no verification (gone, an older definition, an earlier verdict, not
        verifiable: ``may_verify``); the relationship and the requests left to verify, else None."""
        if not group:
            return None
        db = self.db
        now = self.wall_ms()
        rel = db.get_relationship(rid)
        if rel is None:
            self._write(uid, group, now, now, error="relationship gone from the catalog")
            return None
        current = definition_hash(rel)
        stale = [r for r in group if r.def_hash != current]
        if stale:
            self._write(uid, stale, now, now, error="its definition changed since the request", status=rel.status)
        group = [r for r in group if r.def_hash == current]
        if not group:
            return None
        prior = db.verification_verdict(rid, current)
        if prior is not None:
            answer = {k: prior[k] for k in ("verdict", "failure_category", "confidence", "model")}
            answer["issues"] = _issues(prior.get("issues"))
            source = prior.get("source_trigger") or (None if prior.get("reused") else prior.get("trigger"))
            self._write(uid, group, now, now, answer=answer, reused_from=0, status=rel.status, source=source)
            return None
        if not may_verify(rel):
            stored = verdict_of(rel)
            if stored is not None:
                source = "template" if stored.pop("template", False) else "catalog"
                self._write(uid, group, now, now, answer=stored, reused_from=0, status=rel.status, source=source)
            else:
                self._write(uid, group, now, now, status=rel.status,
                            error=f"no automated verdict stored and not verifiable now (status {rel.status})")
            return None
        return rel, group

    def _lead(self, group: list[VerifyRequest]) -> list[VerifyRequest] | None:
        """The group in the order it is answered (the first request's verification is the one
        counted): its first trigger in SHARE_ORDER with a share left, or None when every one of
        its triggers has used its share of the caps."""
        for kind in SHARE_ORDER:
            mine = [r for r in group if r.trigger == kind]
            if not mine or kind in self._blocked:
                continue
            left = self._allowed.get(kind)
            if left is not None and left <= 0:
                continue
            return mine + [r for r in group if r not in mine]
        return None

    async def _verify(self, uid: str, rel: Relationship, group: list[VerifyRequest]) -> None:
        rep = self.report
        if self._blocked >= set(SHARE_ORDER) or self.backend is None:
            return
        now = self.wall_ms()
        if rep.paused_until_ms is not None and now < rep.paused_until_ms:
            self._blocked |= set(SHARE_ORDER)
            return
        led = self._lead(group)
        if led is None:
            return
        group = led
        try:
            self.lock.acquire(self.wait_lock_s)
        except DiscoveryBusy as exc:
            rep.lock_busy += 1
            self._blocked |= set(SHARE_ORDER)
            log.info("verify: %s; the request waits for a later poll", exc)
            return
        except OSError as exc:
            rep.errors.append(f"discovery lock: {exc}")
            self._blocked |= set(SHARE_ORDER)
            return
        vreport = VerifyReport()
        save = bool(self.settings.discovery.verify_requests_change_status)
        verifier = OnDemandVerifier(self.db, request_settings(self.settings), self.backend, vreport, gamma=self.gamma,
                                    clock=self.clock if save else as_of_clock(group[0].requested_ms, self.clock))
        verifier.save_status = save
        verifier.judging = not save  # decide only: judged as of the request (see "Judging a past window")
        picked = self.wall_ms()
        try:
            outcome = await verifier._verify_one(QueueItem(rel.id, REQUESTED, str(rel.status), rel.title))
        except _StopRun as exc:
            rep.stopped = str(exc)
            rep.errors.append(str(exc))
            resume = _iso_ms(exc.resume_after)
            rep.paused_until_ms = resume if resume is not None else self.wall_ms() + PAUSE_MS
            self._blocked |= set(SHARE_ORDER)
            log.warning("verify --from-requests paused: %s", exc)
            return
        finally:
            self.lock.release()
            rep.llm_calls += vreport.llm_calls
            rep.errors.extend(vreport.errors)
        done = self.wall_ms()
        answer = verdict_of(verifier.last[0]) if verifier.last is not None else None
        if answer is None:  # nothing decided: a failure that may pass
            n = self._attempts[rel.id] = self._attempts.get(rel.id, 0) + 1
            if n >= TRANSIENT_ATTEMPTS:
                self._write(uid, group, picked, done, error=f"not verified after {n} attempts: {outcome}",
                            calls=vreport.llm_calls)
            else:
                self._retry_at[rel.id] = done + RETRY_AFTER_MS
            return
        saved = not outcome.startswith("skipped")
        after = self.db.get_relationship(rel.id)
        template = bool(answer.pop("template", False))
        self._write(uid, group, picked, done, answer=answer, calls=vreport.llm_calls,
                    reused_from=0 if template else 1, status=after.status if after is not None else None,
                    error=None if saved else f"verdict not saved on the relationship: {outcome}",
                    source="template" if template else group[0].trigger)
        if vreport.llm_calls > 0:
            rep.verified += 1
            lead = group[0].trigger
            if self._allowed.get(lead) is not None:
                self._allowed[lead] = (self._allowed[lead] or 0) - 1
            self._verified_by[lead] = self._verified_by.get(lead, 0) + 1

    def _write(self, uid: str, group: list[VerifyRequest], picked: int, done: int, *,
               answer: Mapping[str, Any] | None = None, error: str | None = None, calls: int = 0,
               reused_from: int = 1, status: Any = None, source: str | None = None) -> None:
        """One row per request; the requests from index ``reused_from`` on are marked reused
        (answered at ``done``). ``source``: what produced the verdict's model calls
        (``source_trigger``; default the first request's trigger)."""
        rows = []
        for i, r in enumerate(group):
            reused = answer is not None and i >= reused_from
            row: dict[str, Any] = {
                "obs_uid": uid, "req_id": r.req_id, "rid": r.rid, "trigger": r.trigger, "def_hash": r.def_hash,
                "requested_ms": r.requested_ms, "picked_ms": done if reused else picked, "done_ms": done,
                "reused": int(reused), "calls": 0 if reused or i else calls, "error": error,
                "status_after": None if status is None else str(status),
                "source_trigger": (source or group[0].trigger) if answer is not None else None,
            }
            if answer is not None:
                row.update({k: answer.get(k) for k in ("verdict", "failure_category", "confidence", "model")})
                row["issues"] = list(answer.get("issues") or [])
            rows.append(row)
        n = self.db.save_verification_results(rows)
        self._tally(rows)
        self._done_now.update(r.req_id for r in group)
        rep = self.report
        rep.answered += n
        rep.reused += sum(r["reused"] for r in rows)
        rep.error_rows += sum(1 for r in rows if r.get("verdict") is None)


    def _tally(self, rows: list[dict[str, Any]]) -> None:
        """Rows just written (the nightly judge counts them)."""


def request_settings(settings: Settings, *, judge: bool = False) -> Settings:
    """The settings of a request verification: ``verify_requests_num_verifiers`` verifier calls in
    place of ``num_verifiers``; ``judge`` (the nightly step, ``apab discover judge``): template
    reuse off as well (every verdict is the judge's own)."""
    d = settings.discovery
    update: dict[str, Any] = {"num_verifiers": max(1, d.verify_requests_num_verifiers)}
    if judge:
        update["template_reuse"] = False
    return settings.model_copy(update={"discovery": d.model_copy(update=update)})


def _issues(value: Any) -> list[str]:
    if isinstance(value, list):
        return [str(v) for v in value]
    return []


def _iso_ms(text: str | None) -> int | None:
    if not text:
        return None
    try:
        return int(datetime.fromisoformat(text.replace("Z", "+00:00")).timestamp() * 1000)
    except ValueError:
        return None


async def verify_from_requests(
    db: Database, settings: Settings, backend: LLMBackend | None, *, observe_db: str | Path,
    gamma: ClarificationSource | None = None, poll_s: float = 5.0, once: bool = False, max_passes: int | None = None,
    dry_run: bool = False, lock: Any = None, wait_lock_s: float = 0.0, wall_ms: Callable[[], int] | None = None,
    clock: Callable[[], datetime] | None = None, sleep: Callable[[float], Awaitable[Any]] = asyncio.sleep,
    report: RequestReport | None = None,
) -> RequestReport:
    """Answer the observer's requests (see above), polling every ``poll_s`` seconds until
    interrupted (``once``: one pass; ``max_passes``: for tests). ``dry_run``: the pending queue in
    ``report.items``, nothing called or written (``backend`` may be None)."""
    report = report if report is not None else RequestReport()
    if backend is None and not dry_run:
        raise ValueError("verify_from_requests needs an LLM backend unless dry_run")
    worker = RequestVerifier(db, settings, backend, report, observe_db=observe_db, gamma=gamma, lock=lock,
                             wait_lock_s=wait_lock_s, wall_ms=wall_ms, clock=clock)
    while True:
        await worker.run_pass(dry_run=dry_run)
        if once or dry_run or (max_passes is not None and report.passes >= max_passes):
            break
        await sleep(max(0.1, float(poll_s)))
    log.info("verify --from-requests: %s", {k: v for k, v in vars(report).items() if k not in ("items", "errors")})
    return report


# --------------------------------------------------------------------------------------
# The nightly judge (``apab daily`` step ``verify``) and ``apab discover judge``
# --------------------------------------------------------------------------------------
# A decide-only verdict on the pending requests of ``discovery.verify_request_triggers`` (default
# open, then sample; never near), recorded in ``verification_results`` exactly as --from-requests
# records one. What it forces, whatever the config says: no status change (it refuses to run when
# ``verify_requests_change_status`` is true), no template reuse and no template write
# (``request_settings(judge=True)``, ``_Session.decide(writes=False)``), no clarification fetch
# (no Gamma client: the catalog's markets are not written), ``verify_requests_num_verifiers``
# judges (default 1). Relationships of any status but RETIRED are judged
# (``verify_judge_any_status``). Order: open requests by their window's peak profit (best first),
# then the oldest; then the sample round-robin by ``u`` (``sample_order``). Cap:
# ``verify_max_per_night`` relationships judged with model calls per UTC day, shared by
# ``verify_night_share_open`` / ``_sample`` (an unused share flows on; the share is reserved before
# a judgement starts, given back when it made no call). ``verify_parallel`` relationships at once
# under ONE hold of the discovery lock; no new judgement after ``verify_max_minutes``; a usage
# limit, a cost cap or the call window stops it (nothing retried that night, the rest stays
# pending). ``picked_ms`` / ``done_ms`` are taken per relationship around its own judgement.

NIGHT_DONE, NIGHT_CAP, NIGHT_TIME = "done", "cap", "time"  # NightReport.stopped (else a pipeline STOP_*)
VERDICTS = ("valid", "invalid", "uncertain")


class NightRefused(RuntimeError):
    """The nightly judge does not run (``verify_requests_change_status`` is true)."""


def window_peaks(path: str | Path) -> dict[str, tuple[int, float]]:
    """relationship id -> (windows, sum of their peak profit) from ``obs_windows`` (read-only)."""
    conn = _open_observe_readonly(path)
    try:
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
        if "obs_windows" not in tables:
            return {}
        rows = conn.execute("SELECT relationship_id, COUNT(*), COALESCE(SUM(peak_profit), 0) FROM obs_windows "
                            "GROUP BY relationship_id").fetchall()
    finally:
        conn.close()
    return {str(rid): (int(n), float(peak)) for rid, n, peak in rows}


def _quantile(values: Sequence[float], q: float) -> float | None:
    """Nearest-rank quantile (None for no values)."""
    if not values:
        return None
    ordered = sorted(values)
    return ordered[max(0, min(len(ordered) - 1, math.ceil(q * len(ordered)) - 1))]


@dataclass
class NightReport:
    """Summary of one nightly judge run (the ``verify`` step's summary)."""

    triggers: list[str] = field(default_factory=list)
    cap: int = 0  # verify_max_per_night
    allowed: dict[str, int] = field(default_factory=dict)  # judgements each trigger may start (at the start)
    used_today: dict[str, int] = field(default_factory=dict)  # judged with calls earlier this UTC day
    pending_before: dict[str, int] = field(default_factory=dict)  # requests not answered, by trigger
    pending_after: dict[str, int] = field(default_factory=dict)
    waiting: dict[str, int] = field(default_factory=dict)  # relationships to judge, by their lead trigger
    judged: int = 0  # relationships judged with model calls
    calls: int = 0
    answered: int = 0  # verification_results rows written
    reused: int = 0  # of them, answered from an earlier verdict
    error_rows: int = 0  # answered with an error (gone, an older definition, not judgeable)
    errors: int = 0  # judgements that failed (left pending)
    messages: list[str] = field(default_factory=list)
    verdicts: dict[str, dict[str, int]] = field(default_factory=dict)  # trigger -> verdict -> rows
    wrong_direction: int = 0  # relationships judged invalid with failure_category wrong_direction
    judge_ms: list[int] = field(default_factory=list)  # done - picked of each judged relationship
    delay_ms: list[int] = field(default_factory=list)  # done - requested of each one's lead request
    invalid: list[str] = field(default_factory=list)  # relationships judged invalid
    invalid_windows: dict[str, tuple[int, float]] = field(default_factory=dict)  # of them, with windows
    stopped: str = NIGHT_DONE
    stop_detail: str = ""
    resume_after: str | None = None
    obs_uid: str | None = None
    observe_error: str = ""
    dry_run: bool = False
    items: list[dict[str, Any]] = field(default_factory=list)  # dry run: the queue in order (first 200)
    # the consistency pass over the stored verdicts after the night (``Conflict.as_dict``) and, with
    # verify_conflict_recheck, what the recheck did (``RecheckReport.summary``; {} = none ran)
    conflicts: list[dict[str, Any]] = field(default_factory=list)
    recheck: dict[str, Any] = field(default_factory=dict)

    def left(self) -> int:
        return sum(self.pending_after.get(t, 0) for t in self.triggers)

    def summary(self) -> dict[str, Any]:
        def secs(ms: float | None) -> float | None:
            return None if ms is None else round(ms / 1000.0, 3)

        out: dict[str, Any] = {
            "triggers": self.triggers, "cap": self.cap, "allowed": self.allowed, "used_today": self.used_today,
            "pending_before": self.pending_before, "waiting": self.waiting,
        }
        if self.dry_run:
            return out | {"dry_run": True, "queue": self.items[:50], "observe_error": self.observe_error}
        peak = sum(p for _, p in self.invalid_windows.values())
        return out | {
            "judged": self.judged, "calls": self.calls, "answered": self.answered, "reused": self.reused,
            "error_rows": self.error_rows, "errors": self.errors, "messages": self.messages[:10],
            "verdicts": self.verdicts, "wrong_direction": self.wrong_direction,
            "pending_left": self.pending_after,
            "judge_s": {"median": secs(_quantile(self.judge_ms, 0.5)), "p90": secs(_quantile(self.judge_ms, 0.9))},
            "delay_s": {"median": secs(_quantile(self.delay_ms, 0.5))},
            "invalid": len(self.invalid),
            "invalid_with_windows": {"relationships": len(self.invalid_windows), "peak_profit_sum": round(peak, 6),
                                     "ids": sorted(self.invalid_windows)[:50]},
            "stopped": self.stopped, "stop_detail": self.stop_detail, "resume_after": self.resume_after,
            "obs_uid": self.obs_uid, "observe_error": self.observe_error,
            "conflicts": {"count": len(self.conflicts),
                          "by_kind": {k: sum(1 for c in self.conflicts if c["kind"] == k)
                                      for k in (SAME_ARROW, REVERSED_ARROW)},
                          "ids": [c["id"] for c in self.conflicts][:50]},
            "recheck": self.recheck,
        }

    def line(self) -> str:
        """One line for ``apab daily``'s output."""
        if self.dry_run:
            return (f"dry run: pending {_counts(self.pending_before)}; {sum(self.waiting.values())} relationship(s) "
                    f"to judge ({_counts(self.waiting)}); tonight's allowance {_counts(self.allowed)} of {self.cap}")
        by = "; ".join(f"{t} " + "/".join(str(self.verdicts.get(t, {}).get(v, 0)) for v in VERDICTS)
                       for t in self.triggers)
        med, p90 = _quantile(self.judge_ms, 0.5), _quantile(self.judge_ms, 0.9)
        delay = _quantile(self.delay_ms, 0.5)
        peak = sum(p for _, p in self.invalid_windows.values())
        stop = {NIGHT_DONE: "done", NIGHT_CAP: "cap", NIGHT_TIME: "time limit"}.get(self.stopped, self.stopped)
        return (f"{self.judged} judged ({self.calls} call(s)), {self.reused} reused, {self.errors} error(s); "
                f"valid/invalid/uncertain {by}; wrong_direction {self.wrong_direction}; "
                f"pending left {_counts(self.pending_after)}; judge time median "
                f"{'-' if med is None else f'{med / 1000:.0f}'} s, p90 {'-' if p90 is None else f'{p90 / 1000:.0f}'} s; "
                f"delay median {'-' if delay is None else f'{delay / 3_600_000:.1f}'} h; "
                f"{len(self.invalid_windows)} invalid with windows (peak profit {peak:.2f}); "
                f"conflicts {len(self.conflicts)}{self._recheck_text()}; stopped: {stop}")

    def _recheck_text(self) -> str:
        if not self.recheck:
            return ""
        r = self.recheck
        return f" (rechecked {r.get('rechecked', 0)}, no longer valid {r.get('changed', 0)}, {r.get('calls', 0)} call(s))"


def _counts(d: Mapping[str, int]) -> str:
    return ", ".join(f"{k} {v}" for k, v in d.items()) or "none"


class NightJudge(RequestVerifier):
    """The nightly judge (see the comment above): one instance per run."""

    def __init__(self, db: Database, settings: Settings, backend: LLMBackend | None, night: NightReport, *,
                 observe_db: str | Path, lock: Any = None, wait_lock_s: float = 0.0,
                 wall_ms: Callable[[], int] | None = None, monotonic: Callable[[], float] = time.monotonic,
                 clock: Callable[[], datetime] | None = None):
        super().__init__(db, settings, backend, RequestReport(), observe_db=observe_db, gamma=None, lock=lock,
                         wait_lock_s=wait_lock_s, wall_ms=wall_ms, clock=clock)
        self.night = night
        self.judge_settings = request_settings(settings, judge=True)
        self.monotonic = monotonic
        self._halt = False

    # ``source_trigger`` of the rows this judge's calls produce (None: the lead request's trigger,
    # "open" / "sample" at night; the day judge: "open_day")
    source: str | None = None

    def _may_start(self) -> bool:
        """Checked before each new judgement (and before settling the next relationship): False
        starts nothing more (the judgements in flight end). The night: always True; the day judge
        (``judge_open_tick.DayJudge``): pause, the night judge, budgets, memory, its deadline."""
        return True

    def _tally(self, rows: list[dict[str, Any]]) -> None:
        n = self.night
        for r in rows:
            n.answered += 1
            n.reused += int(r["reused"])
            if r.get("verdict") is None:
                n.error_rows += 1
                continue
            by = n.verdicts.setdefault(str(r["trigger"]), dict.fromkeys(VERDICTS, 0))
            by[str(r["verdict"])] = by.get(str(r["verdict"]), 0) + 1

    def _plan(self) -> tuple[str | None, list[str], dict[str, list[VerifyRequest]], dict[str, str]]:
        """(uid, relationship ids in judging order, their requests (lead trigger's first), lead trigger)."""
        night = self.night
        uid, pending = self.pending()
        night.obs_uid, night.observe_error = uid, self.report.observe_error
        night.pending_before = _by_trigger(pending)
        triggers = night.triggers
        mine = [r for r in pending if r.trigger in triggers]
        order: list[str] = []
        lead: dict[str, str] = {}
        for t in triggers:
            reqs = [r for r in mine if r.trigger == t]
            if t == SAMPLE:
                reqs = sample_order(reqs)
            else:
                reqs.sort(key=lambda r: (r.profit is None, -(r.profit or 0.0), r.requested_ms, r.req_id))
            for r in reqs:
                if r.rid not in lead:
                    lead[r.rid] = t
                    order.append(r.rid)
        groups: dict[str, list[VerifyRequest]] = {}
        for r in mine:
            groups.setdefault(r.rid, []).append(r)
        for rid, g in groups.items():
            g.sort(key=lambda r: (triggers.index(r.trigger), r.requested_ms, r.req_id))
            groups[rid] = g
        night.waiting = {t: sum(1 for v in lead.values() if v == t) for t in triggers}
        return uid, order, groups, lead

    def night_allowance(self, now_ms: int) -> dict[str, int]:
        d, night = self.settings.discovery, self.night
        since = now_ms - now_ms % _DAY_MS
        night.used_today = {t: self.db.verified_relationships_since(since, triggers=(t,)) for t in night.triggers}
        shares = {OPEN: d.verify_night_share_open, SAMPLE: d.verify_night_share_sample}
        night.allowed = share_allocation(max(0, d.verify_max_per_night), night.used_today, night.waiting, shares,
                                         order=night.triggers)
        return dict(night.allowed)

    async def run_night(self, *, dry_run: bool = False) -> NightReport:
        d = self.settings.discovery
        if d.verify_requests_change_status:
            raise NightRefused("discovery.verify_requests_change_status is true: the nightly judge never changes a "
                               "status, so it does not run (set it to false)")
        if not d.judge_open or dry_run:
            return await self._run_night(dry_run=dry_run)
        # The judge on the first window is on: one request judgement at a time across processes.
        # The night announces itself (the day judge then starts nothing) and takes judging.lock for
        # its whole run, waiting for a day judgement in flight to end (DiscoveryBusy after that).
        from apab.discovery.judge_open import NightTurn  # noqa: PLC0415 - light; only with judge_open

        with NightTurn(self.settings):
            return await self._run_night(dry_run=dry_run)

    async def _run_night(self, *, dry_run: bool) -> NightReport:
        d, night = self.settings.discovery, self.night
        night.triggers = [t for t in dict.fromkeys(d.verify_request_triggers) if t in (OPEN, SAMPLE)]
        night.cap = d.verify_max_per_night
        night.dry_run = dry_run
        uid, order, groups, lead = self._plan()
        self._allowed = self.night_allowance(self.wall_ms())  # type: ignore[assignment]
        if dry_run:
            night.items = [{"rid": rid, "trigger": lead[rid], "requests": len(groups[rid]),
                            "profit": groups[rid][0].profit, "u": groups[rid][0].u} for rid in order[:200]]
            return night
        if uid is None:
            night.pending_after = dict(night.pending_before)
            return night
        recheck = bool(d.verify_conflict_recheck) and self.backend is not None
        if not order:
            night.pending_after = dict(night.pending_before)
            if not recheck:
                self._conflict_pass()
                return night
        if self.backend is None:
            raise ValueError("the nightly judge needs an LLM backend unless dry_run")
        self._deadline = self.monotonic() + float(d.verify_max_minutes) * 60.0
        self.lock.acquire(self.wait_lock_s)  # once for the whole run (DiscoveryBusy / OSError: the caller's)
        try:
            if order:
                await self._judge_all(uid, order, groups)
            conflicts = self._conflict_pass()
            if recheck and conflicts and not self._halt:
                await self._recheck(conflicts)
        finally:
            self.lock.release()
        if not order:
            log.info("nightly judge: %s", night.line())
            return night
        _, after = self.pending()
        night.pending_after = _by_trigger(after)
        if night.invalid:
            try:
                peaks = window_peaks(self.observe_db)
            except (OSError, sqlite3.Error) as exc:
                night.observe_error = f"{type(exc).__name__}: {exc}"
                peaks = {}
            night.invalid_windows = {rid: peaks[rid] for rid in night.invalid if rid in peaks}
        log.info("nightly judge: %s", night.line())
        return night

    def _conflict_pass(self) -> list[Conflict]:
        """The consistency pass over the stored verdicts (no model call): ``night.conflicts``."""
        verdicts, rels = stored_verdicts(self.db)
        conflicts = find_conflicts(verdicts, rels)
        self._verdicts = verdicts
        self.night.conflicts = [c.as_dict() for c in conflicts]
        if conflicts:
            log.warning("nightly judge: %d conflict(s) among the verdicts: %s", len(conflicts),
                        ", ".join(c.id for c in conflicts[:20]))
        return conflicts

    async def _recheck(self, conflicts: Sequence[Conflict]) -> None:
        """``verify_conflict_recheck``: each valid side judged once more (``recheck_conflicts``)."""
        night = self.night
        assert self.backend is not None
        deadline = self._deadline
        rep = await recheck_conflicts(self.db, self.settings, self.backend, conflicts, self._verdicts,
                                      clock=self.clock, may_start=lambda: self.monotonic() < deadline,
                                      wall_ms=self.wall_ms)
        night.recheck = rep.summary()
        if rep.stopped and night.stopped == NIGHT_DONE:
            night.stop_detail = f"recheck: {rep.stopped}"

    _deadline: float = math.inf
    _verdicts: Mapping[str, Mapping[str, Any]] = {}

    async def _judge_all(self, uid: str, order: list[str], groups: dict[str, list[VerifyRequest]]) -> None:
        d, night = self.settings.discovery, self.night
        deadline = self._deadline
        may = judgeable if d.verify_judge_any_status else _verifiable
        slots = asyncio.Semaphore(max(1, d.verify_parallel))
        tasks: list[asyncio.Task[None]] = []
        capped = False
        try:
            for rid in order:
                if self._halt:
                    break
                if self.monotonic() >= deadline:
                    night.stopped = NIGHT_TIME
                    break
                if not self._may_start():
                    break
                settled = self._settle(uid, rid, groups[rid], may_verify=may)
                if settled is None:
                    continue
                rel, group = settled
                kind = next((r.trigger for r in group if (self._allowed.get(r.trigger) or 0) > 0), None)
                if kind is None:
                    capped = True
                    continue
                await slots.acquire()
                if self._halt or self.monotonic() >= deadline:
                    slots.release()
                    if not self._halt:
                        night.stopped = NIGHT_TIME
                    break
                if not self._may_start():
                    slots.release()
                    break
                if (self._allowed.get(kind) or 0) <= 0:  # (a judgement that ended meanwhile gave nothing back)
                    slots.release()
                    capped = True
                    continue
                self._allowed[kind] = (self._allowed[kind] or 0) - 1  # reserved before it starts
                led = [r for r in group if r.trigger == kind] + [r for r in group if r.trigger != kind]
                task = asyncio.ensure_future(self._judge(uid, rel, led, kind))
                task.add_done_callback(lambda _t: slots.release())
                tasks.append(task)
        except BaseException:  # a stop signal (cancelled): the judgements in flight end too
            for t in tasks:
                t.cancel()
            raise
        finally:
            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)
        if capped and night.stopped == NIGHT_DONE:
            night.stopped = NIGHT_CAP

    def _give_back(self, kind: str) -> None:
        self._allowed[kind] = (self._allowed.get(kind) or 0) + 1

    async def _judge(self, uid: str, rel: Relationship, group: list[VerifyRequest], kind: str) -> None:
        night = self.night
        vreport = VerifyReport()
        verifier = OnDemandVerifier(self.db, self.judge_settings, self.backend, vreport, gamma=None,
                                    clock=as_of_clock(group[0].requested_ms, self.clock))
        verifier.save_status = False
        verifier.judging = True
        verifier.may_verify = judgeable if self.settings.discovery.verify_judge_any_status else _verifiable
        picked = self.wall_ms()
        try:
            outcome = await verifier._verify_one(QueueItem(rel.id, REQUESTED, str(rel.status), rel.title))
        except _StopRun as exc:
            self._give_back(kind)
            if not self._halt:
                self._halt = True
                night.stopped = exc.reason or "stopped"
                night.stop_detail = str(exc)
                night.resume_after = exc.resume_after
                log.warning("nightly judge stopped: %s", exc)
            return
        except Exception as exc:  # noqa: BLE001 - one relationship's failure never ends the night
            self._give_back(kind)
            night.errors += 1
            night.messages.append(f"{rel.id}: {type(exc).__name__}: {exc}"[:300])
            log.exception("nightly judge: %s failed", rel.id)
            return
        finally:
            night.calls += vreport.llm_calls
        done = self.wall_ms()
        answer = verdict_of(verifier.last[0]) if verifier.last is not None else None
        if answer is None:  # nothing decided (a call failed, ...): left pending for another night
            self._give_back(kind)
            night.errors += 1
            night.messages.extend([f"{rel.id}: {outcome}", *vreport.errors][:3])
            return
        answer.pop("template", None)
        after = self.db.get_relationship(rel.id)
        self._write(uid, group, picked, done, answer=answer, calls=vreport.llm_calls, reused_from=1,
                    status=after.status if after is not None else None, source=self.source or kind)
        if vreport.llm_calls <= 0:  # the deterministic checks answered: no judgement counted
            self._give_back(kind)
            return
        night.judged += 1
        night.judge_ms.append(done - picked)
        night.delay_ms.append(done - group[0].requested_ms)
        if answer.get("verdict") == "invalid":
            night.invalid.append(rel.id)
            night.wrong_direction += answer.get("failure_category") == "wrong_direction"


def _by_trigger(requests: Sequence[VerifyRequest]) -> dict[str, int]:
    out = dict.fromkeys(TRIGGERS, 0)
    for r in requests:
        out[r.trigger] = out.get(r.trigger, 0) + 1
    return out


async def judge_night(
    db: Database, settings: Settings, backend: LLMBackend | None, *, observe_db: str | Path, dry_run: bool = False,
    lock: Any = None, wait_lock_s: float = 0.0, wall_ms: Callable[[], int] | None = None,
    monotonic: Callable[[], float] = time.monotonic, clock: Callable[[], datetime] | None = None,
    report: NightReport | None = None,
) -> NightReport:
    """One nightly judge run (see above). Raises NightRefused (``verify_requests_change_status``),
    DiscoveryBusy / OSError (the discovery lock)."""
    night = report if report is not None else NightReport()
    judge = NightJudge(db, settings, backend, night, observe_db=observe_db, lock=lock, wait_lock_s=wait_lock_s,
                       wall_ms=wall_ms, monotonic=monotonic, clock=clock)
    return await judge.run_night(dry_run=dry_run)


def request_times(path: str | Path | None) -> dict[str, int]:
    """relationship id -> the time it was first requested for verification (its ``open`` request
    when it has one: its first window opened; else its earliest request), from ``observe.db``
    (read-only); empty without one."""
    if path is None or not Path(path).is_file():
        return {}
    try:
        _, requests = read_requests(path)
    except (OSError, sqlite3.Error) as exc:
        log.warning("judge: observation database %s not read: %s", path, exc)
        return {}
    out: dict[str, tuple[bool, int]] = {}
    for r in requests:
        key = (r.trigger != OPEN, r.requested_ms)
        if r.rid not in out or key < out[r.rid]:
            out[r.rid] = key
    return {rid: ms for rid, (_, ms) in out.items()}


EFFORTS = ("", "low", "medium", "high", "xhigh", "max")  # discovery.verifier_effort's values
NOT_JUDGED = "not judged"  # a row of ``judge_relationships`` never judged (--max reached, a stop)


def with_judge_model(settings: Settings, model: str | None = None, effort: str | None = None) -> Settings:
    """``settings`` with the judge's model / effort (``discovery.verifier_model`` /
    ``verifier_effort``) replaced, for one call of ``apab discover judge --model``: a second
    opinion, the config file is not changed. None keeps the configured one; an unknown effort
    raises ValueError."""
    update: dict[str, Any] = {}
    if model is not None:
        if not model.strip():
            raise ValueError("--model: empty")
        update["verifier_model"] = model.strip()
    if effort is not None:
        if effort not in EFFORTS:
            known = ", ".join(repr(e) for e in EFFORTS)
            raise ValueError(f"--effort: {effort!r} is not one of {known}")
        update["verifier_effort"] = effort
    if not update:
        return settings
    return settings.model_copy(update={"discovery": settings.discovery.model_copy(update=update)})


class _Tally:
    """A backend that remembers every result it returned (the tokens and the API-equivalent cost
    of each row of ``judge_relationships``: the ``llm_calls`` rows of other processes are not
    mixed in)."""

    def __init__(self, backend: LLMBackend):
        self.backend = backend
        self.name = getattr(backend, "name", "?")
        self.results: list[tuple[LLMResult, str]] = []

    async def complete_json(self, **kw: Any) -> LLMResult:
        res = await self.backend.complete_json(**kw)
        self.results.append((res, str(kw.get("purpose") or "")))
        return res

    def usage(self, start: int) -> dict[str, Any]:
        mine = self.results[start:]
        return {"input_tokens": sum(r.input_tokens for r, _ in mine),
                "output_tokens": sum(r.output_tokens for r, _ in mine),
                "usage_known": all(r.usage_known for r, _ in mine),
                "cost_usd": round(sum(r.cost_usd for r, _ in mine), 6),
                "api_cost_usd": round(sum(call_cost(r, p) for r, p in mine), 6)}


async def judge_relationships(db: Database, settings: Settings, backend: LLMBackend, ids: Sequence[str], *,
                              observe_db: str | Path | None = None, wall_ms: Callable[[], int] | None = None,
                              clock: Callable[[], datetime] | None = None,
                              notes: Sequence[str] = (), model: str | None = None, effort: str | None = None,
                              max_judged: int | None = None,
                              on_row: Callable[[dict[str, Any]], None] | None = None) -> list[dict[str, Any]]:
    """``apab discover judge``: a decide-only verdict on each relationship of ``ids``, whatever its
    status, with the nightly judge's settings (one judge, no template, no clarification fetch),
    judged as the nightly judge does (see "Judging a past window": the checks of the markets'
    state of today do not decide; each row's ``state_of_today`` names them). The prompt's time
    (the "live_now" note) is its first request in ``observe_db`` (its ``open`` one first), else
    its creation in the catalog. Writes nothing but the ``llm_calls`` rows: no
    verification_results row, no status, no template. A usage limit / cost cap ends it (the rest
    is answered with that error). ``notes``: verifier notes added for this call only
    (``with_notes``); with "arrow_test" each row has the judge's ``arrow_tests``, with "cases" its
    ``cases`` as ``prompts.check_cases`` checked them (each with ``checked``; nothing of them is
    stored), and, when the code did not accept its "valid", ``answered``.

    ``model`` / ``effort``: the judge's model and effort for this call only (``with_judge_model``,
    a second opinion; still nothing stored). ``max_judged``: at most that many relationships are
    judged, the rest come back with ``not_judged`` set and no call. ``on_row`` is called with each
    row judged (or failed) as soon as it is known, never with a ``not_judged`` one (a stop leaves
    the rows not reached ``not_judged`` too): the CLI writes its ``--out`` file there. Each row
    carries ``judge_model`` / ``judge_effort`` (asked), ``model`` (served), and the calls' tokens,
    billed ``cost_usd`` and ``api_cost_usd`` (tokens x list prices, ``pipeline.call_cost``)."""
    wall = wall_ms or (lambda: int(time.time() * 1000))
    s = with_notes(request_settings(settings, judge=True), notes) if notes else request_settings(settings, judge=True)
    s = with_judge_model(s, model, effort)
    tally = _Tally(backend)
    arrows = ARROW_TEST in s.discovery.verifier_notes
    with_cases = CASES in s.discovery.verifier_notes
    requested = request_times(observe_db)
    out: list[dict[str, Any]] = []
    stop: str | None = None
    judged = 0
    asked = {"judge_model": s.discovery.verifier_model, "judge_effort": s.discovery.verifier_effort}
    for rid in ids:
        rel = db.get_relationship(rid)
        row: dict[str, Any] = {"id": rid, "title": rel.title if rel else None,
                               "status": str(rel.status) if rel else None}
        if stop is not None:
            out.append(row | {"error": stop, "not_judged": True})
            continue
        if max_judged is not None and judged >= max_judged:
            out.append(row | {"error": f"{NOT_JUDGED}: --max {max_judged} reached", "not_judged": True})
            continue
        row |= asked
        if rel is None:
            out.append(row | {"error": "no such relationship"})
            if on_row is not None:
                on_row(out[-1])
            continue
        judged += 1
        vreport = VerifyReport()
        as_of = requested.get(rid, _iso_ms(rel.created_at))
        verifier = OnDemandVerifier(db, s, tally, vreport, gamma=None, clock=as_of_clock(as_of, clock))  # type: ignore[arg-type]
        verifier.save_status = False
        verifier.judging = True
        verifier.recorded_in = ""  # nothing: the command prints the verdict
        verifier.may_verify = lambda _r: True
        row["as_of_ms"] = as_of
        picked = wall()
        start = len(tally.results)
        try:
            outcome = await verifier._verify_one(QueueItem(rel.id, REQUESTED, str(rel.status), rel.title))
        except _StopRun as exc:
            stop = str(exc)
            out.append(row | {"error": stop, "calls": vreport.llm_calls, "not_judged": True} | tally.usage(start))
            continue
        done = wall()
        answer = verdict_of(verifier.last[0]) if verifier.last is not None else None
        row |= {"calls": vreport.llm_calls, "judge_s": round((done - picked) / 1000.0, 3),
                "state_of_today": list(verifier.state_of_today)} | tally.usage(start)
        if answer is None:
            out.append(row | {"error": "; ".join([outcome, *vreport.errors])})
            if on_row is not None:
                on_row(out[-1])
            continue
        answer.pop("template", None)
        row |= {k: answer.get(k) for k in ("verdict", "failure_category", "confidence", "issues", "model")}
        if arrows or with_cases:
            given = [v for v in verifier.last[0].verification.get("verdicts") or [] if isinstance(v, dict)]
            if arrows:
                row["arrow_tests"] = [t for v in given for t in v.get("arrow_tests") or []]
            if with_cases:  # checked by prompts.check_cases (each with "checked")
                row["cases"] = [c for v in given for c in v.get("cases") or []]
            answered = next((v["answered"] for v in given if v.get("answered")), None)
            if answered:
                row["answered"] = answered
        out.append(row)
        if on_row is not None:
            on_row(row)
        log.info("judge %s: verdict %s (%d call(s)); skipped as state of today: %s", rid, answer.get("verdict"),
                 vreport.llm_calls, "; ".join(verifier.state_of_today) or "none")
    return out


# --------------------------------------------------------------------------------------
# Consistency of the judge's verdicts (no model call) and the recheck of a conflict
# --------------------------------------------------------------------------------------
# Every implication of a judged relationship is put in a canonical form on CONDITION IDS (aliases
# differ between relationships): an arrow between two literals ("market X resolves YES", or NO
# with ``not``), the same key for an arrow and its contrapositive. Implications come from the DSL
# parser (``prompts.implications``: ``A -> B``, each direction of ``A <-> B``, those inside a
# top-level ``all``/``and``; a chain ``A -> B -> C`` is ``A -> (B -> C)``, an arrow to a
# non-literal, so it has no key); arrows between expressions (``A -> (B or C)``) have none either.
# Two findings, each a conflict:
# - SAME_ARROW: one arrow in a relationship judged valid and in another judged invalid with
#   failure_category wrong_direction (that category names the direction of an arrow; another
#   reason for "invalid" may be about another constraint of the relationship);
# - REVERSED_ARROW: an arrow in a relationship judged valid whose reverse is in another one judged
#   valid (both hold only if the two markets always resolve alike); not when either relationship
#   claims both directions itself.
# With ``discovery.verify_conflict_recheck`` each side judged valid is judged ONCE more (the
# "arrow_test" note forced on; the other side's finding shown as a claim that may be wrong). Its
# stored rows get the second verdict in place (no schema change): ``issues`` starts with a line
# ``RECHECK (<conflict ids>) at <UTC ISO time>: ...`` (the time the second verdict was made:
# the studies read it there, since picked / done keep the first judgement's times; headers
# written before the time was added have none) naming the first verdict, then the second
# verdict's issues, then the first's (prefixed "first verdict: "); ``calls`` of its lead row
# grows by the recheck's calls; picked / done keep the first judgement's times. A row so marked is never rechecked again. Decide only:
# no status, no template.

SAME_ARROW, REVERSED_ARROW = "same_arrow", "reversed_arrow"
RECHECK = "recheck after a conflict"


def recheck_time_text(ms: int) -> str:
    """The time of a recheck header: UTC ISO to the second, ``Z`` (``2026-12-08T10:00:00Z``)."""
    return datetime.fromtimestamp(ms / 1000, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")

_Literal = tuple[str, bool]  # (condition id, True: resolves YES)
_ArrowKey = tuple[_Literal, _Literal]


def _literal(node: Node, cids: Mapping[str, str]) -> _Literal | None:
    if isinstance(node, Var) and node.name in cids:
        return cids[node.name], True
    if isinstance(node, Not) and isinstance(node.arg, Var) and node.arg.name in cids:
        return cids[node.arg.name], False
    return None


def _arrow_key(a: _Literal, b: _Literal) -> _ArrowKey:
    """One key for ``a -> b`` and its contrapositive ``not b -> not a``."""
    return min((a, b), ((b[0], not b[1]), (a[0], not a[1])))


def _reverse(key: _ArrowKey) -> _ArrowKey:
    return _arrow_key(key[1], key[0])


def relationship_arrows(rel: Relationship) -> dict[_ArrowKey, tuple[str, str]]:
    """Canonical arrow -> (the implication as written, its reverse), both in ``rel``'s aliases,
    for every implication of ``rel`` between two literals of different markets."""
    cids = {rm.alias: rm.condition_id for rm in rel.markets if rm.condition_id}
    out: dict[_ArrowKey, tuple[str, str]] = {}
    for c in rel.constraints:
        if not strip_comment(c):
            continue
        try:
            node = parse_constraint(c)
        except DSLError:
            continue
        for imp in implications(node):
            a, b = _literal(imp.a, cids), _literal(imp.b, cids)
            if a is not None and b is not None and a[0] != b[0]:
                out.setdefault(_arrow_key(a, b), (to_text(imp), to_text(Implies(imp.b, imp.a))))
    return out


@dataclass(frozen=True)
class Conflict:
    """Two relationships whose verdicts cannot both be right (see above)."""

    kind: str  # SAME_ARROW | REVERSED_ARROW
    valid: tuple[str, ...]  # the relationship(s) judged valid in it: what a recheck judges again
    other: str  # SAME_ARROW: the one judged wrong_direction; REVERSED_ARROW: ""
    arrows: dict[str, list[str]]  # relationship id -> the conflicting implications, in its aliases
    reverses: dict[str, list[str]]  # relationship id -> their reverses, in its aliases

    @property
    def id(self) -> str:
        return f"{self.kind}:{':'.join(sorted(self.arrows))}"

    def as_dict(self) -> dict[str, Any]:
        return {"id": self.id, "kind": self.kind, "valid": list(self.valid), "other": self.other,
                "arrows": self.arrows}


def find_conflicts(verdicts: Mapping[str, Mapping[str, Any]], rels: Mapping[str, Relationship]) -> list[Conflict]:
    """The conflicts among ``verdicts`` (relationship id -> a verdict with ``verdict`` and
    ``failure_category``) of the relationships ``rels`` (id -> relationship), sorted by id."""
    arrows = {rid: relationship_arrows(rels[rid]) for rid in verdicts if rid in rels}
    valid = [rid for rid in arrows if verdicts[rid].get("verdict") == "valid"]
    wrong = [rid for rid in arrows if verdicts[rid].get("verdict") == "invalid"
             and verdicts[rid].get("failure_category") == "wrong_direction"]
    valid_by: dict[_ArrowKey, list[str]] = {}
    for rid in valid:
        for k in arrows[rid]:
            valid_by.setdefault(k, []).append(rid)
    pairs: dict[tuple[str, str, str], list[tuple[_ArrowKey, _ArrowKey]]] = {}
    for w in wrong:
        for k in arrows[w]:
            for v in valid_by.get(k, ()):
                if v != w:
                    pairs.setdefault((SAME_ARROW, v, w), []).append((k, k))
    for v1 in valid:
        for k in arrows[v1]:
            rk = _reverse(k)
            if rk == k or rk in arrows[v1]:
                continue
            for v2 in valid_by.get(rk, ()):
                if v2 != v1 and k not in arrows[v2] and v1 < v2:
                    pairs.setdefault((REVERSED_ARROW, v1, v2), []).append((k, rk))
    out = []
    for (kind, r1, r2), keys in pairs.items():
        text = {r1: [arrows[r1][a][0] for a, _ in keys], r2: [arrows[r2][b][0] for _, b in keys]}
        rev = {r1: [arrows[r1][a][1] for a, _ in keys], r2: [arrows[r2][b][1] for _, b in keys]}
        out.append(Conflict(kind, (r1,) if kind == SAME_ARROW else (r1, r2), r2 if kind == SAME_ARROW else "",
                            text, rev))
    return sorted(out, key=lambda c: c.id)


def stored_verdicts(db: Database) -> tuple[dict[str, dict[str, Any]], dict[str, Relationship]]:
    """The judge's latest verdict of every relationship in ``verification_results`` for its
    CURRENT definition (rows of an older definition are left out), with the rows that carry it
    (``rows``: obs_uid, req_id, calls, reused, requested_ms) and whether it was rechecked; and
    the relationships. Reads only."""
    by_rid: dict[str, list[dict[str, Any]]] = {}
    for r in db.verification_results():
        if r.get("verdict") is not None:
            by_rid.setdefault(str(r["rid"]), []).append(r)
    verdicts: dict[str, dict[str, Any]] = {}
    rels: dict[str, Relationship] = {}
    for rid, rows in by_rid.items():
        rel = db.get_relationship(rid)
        if rel is None:
            continue
        current = definition_hash(rel)
        mine = [r for r in rows if r.get("def_hash") == current]
        if not mine:
            continue
        last = mine[-1]  # oldest first (done_ms): the latest verdict
        issues = [str(i) for i in last.get("issues") or []]
        verdicts[rid] = {k: last.get(k) for k in ("verdict", "failure_category", "confidence", "model")} | {
            "issues": issues, "def_hash": current, "rechecked": bool(issues) and issues[0].startswith(RECHECK),
            "rows": [{k: r.get(k) for k in ("obs_uid", "req_id", "calls", "reused", "requested_ms")} for r in mine
                     if r.get("verdict") == last.get("verdict")],
        }
        rels[rid] = rel
    return verdicts, rels


def judge_conflicts(db: Database) -> dict[str, Any]:
    """``apab discover judge-conflicts``: the consistency pass alone on the stored verdicts
    (reads only): counts, ids and the conflicts."""
    verdicts, rels = stored_verdicts(db)
    conflicts = find_conflicts(verdicts, rels)
    return {"verdicts": len(verdicts), "conflicts": len(conflicts), "by_kind": _by_kind(conflicts),
            "ids": [c.id for c in conflicts], "items": [c.as_dict() for c in conflicts]}


def _by_kind(conflicts: Sequence[Conflict]) -> dict[str, int]:
    return {k: sum(1 for c in conflicts if c.kind == k) for k in (SAME_ARROW, REVERSED_ARROW)}


def with_notes(settings: Settings, notes: Sequence[str]) -> Settings:
    """``settings`` with these verifier notes added to ``discovery.verifier_notes`` (each once;
    an unknown name raises ValueError)."""
    unknown = [n for n in notes if n not in PROMPT_NOTES]
    if unknown:
        raise ValueError(f"unknown note(s) {', '.join(unknown)}; known: {', '.join(PROMPT_NOTES)}")
    d = settings.discovery
    merged = list(dict.fromkeys([*d.verifier_notes, *notes]))
    if merged == list(d.verifier_notes):
        return settings
    return settings.model_copy(update={"discovery": d.model_copy(update={"verifier_notes": merged})})


def _counterexamples(verdict: Mapping[str, Any]) -> list[str]:
    issues = [str(i) for i in verdict.get("issues") or []]
    found = [i.removeprefix("counterexample: ") for i in issues if i.startswith("counterexample: ")]
    return found or issues[:3]


def _claims(rid: str, conflicts: Sequence[Conflict], verdicts: Mapping[str, Mapping[str, Any]]) -> list[str]:
    """What the other side of each conflict of ``rid`` found, in ``rid``'s aliases."""
    out = []
    for c in conflicts:
        mine = "; ".join(c.arrows[rid])
        if c.kind == SAME_ARROW:
            found = "\n".join(_counterexamples(verdicts.get(c.other, {}))) or "(no counterexample given)"
            out.append(f"The implication {mine} was judged invalid (wrong_direction) where it appears in another "
                       f"relationship over the same markets. That judgement's finding:\n{found}")
        else:
            out.append(f"Another relationship over the same markets was judged valid with the reverse implication "
                       f"{'; '.join(c.reverses[rid])}. An implication and its reverse both hold only if the two markets "
                       f"always resolve alike, so one of the two verdicts may be wrong.")
    return out


@dataclass
class RecheckReport:
    """What the recheck after the conflicts did."""

    rechecked: int = 0  # relationships judged once more
    changed: int = 0  # of them, whose verdict is no longer "valid"
    calls: int = 0
    errors: list[str] = field(default_factory=list)
    stopped: str = ""  # a usage limit / cost cap / call window stopped it
    items: list[dict[str, Any]] = field(default_factory=list)

    def summary(self) -> dict[str, Any]:
        return {"rechecked": self.rechecked, "changed": self.changed, "calls": self.calls,
                "errors": self.errors[:10], "stopped": self.stopped, "items": self.items[:50]}


async def recheck_conflicts(db: Database, settings: Settings, backend: LLMBackend, conflicts: Sequence[Conflict],
                            verdicts: Mapping[str, Mapping[str, Any]], *, clock: Callable[[], datetime] | None = None,
                            may_start: Callable[[], bool] = lambda: True,
                            report: RecheckReport | None = None,
                            wall_ms: Callable[[], int] | None = None) -> RecheckReport:
    """Judge each side of ``conflicts`` that was judged valid (and not rechecked yet) once more,
    decide only, with the nightly judge's settings plus the "arrow_test" note and the other
    side's finding as a claim to check; store the second verdict on its rows (see above).
    ``may_start`` False: no further recheck starts (the night's time limit). A usage limit /
    cost cap / call window stops it (``report.stopped``). ``wall_ms``: the wall clock of the
    header's time (default the system's)."""
    rep = report if report is not None else RecheckReport()
    wall = wall_ms or (lambda: int(time.time() * 1000))
    s = with_notes(request_settings(settings, judge=True), [ARROW_TEST])
    todo: dict[str, list[Conflict]] = {}
    for c in conflicts:
        for rid in c.valid:
            v = verdicts.get(rid)
            if v is not None and v.get("verdict") == "valid" and not v.get("rechecked"):
                todo.setdefault(rid, []).append(c)
    for rid, mine in todo.items():
        if not may_start():
            break
        first = verdicts[rid]
        rows = list(first.get("rows") or [])
        times = [int(r["requested_ms"]) for r in rows if r.get("requested_ms") is not None]
        vreport = VerifyReport()
        verifier = OnDemandVerifier(db, s, backend, vreport, gamma=None,
                                    clock=as_of_clock(min(times) if times else None, clock))
        verifier.save_status = False
        verifier.judging = True
        verifier.may_verify = lambda _r: True
        verifier.session.prompt_extra = recheck_block(_claims(rid, mine, verdicts))
        rel = db.get_relationship(rid)
        title = rel.title if rel is not None else ""
        try:
            outcome = await verifier._verify_one(QueueItem(rid, REQUESTED, str(rel.status if rel else ""), title))
        except _StopRun as exc:
            rep.stopped = str(exc)
            rep.calls += vreport.llm_calls
            log.warning("recheck stopped: %s", exc)
            break
        except Exception as exc:  # noqa: BLE001 - one relationship's failure never ends the recheck
            rep.calls += vreport.llm_calls
            rep.errors.append(f"{rid}: {type(exc).__name__}: {exc}"[:300])
            log.exception("recheck: %s failed", rid)
            continue
        rep.calls += vreport.llm_calls
        judged = verifier.last[0] if verifier.last is not None else None
        answer = verdict_of(judged) if judged is not None else None
        if answer is None:
            rep.errors.append(f"{rid}: {'; '.join([outcome, *vreport.errors])}"[:300])
            continue
        if definition_hash(judged) != first.get("def_hash"):
            rep.errors.append(f"{rid}: its definition changed since the first verdict; not stored")
            continue
        answer.pop("template", None)
        header = (f"{RECHECK} ({', '.join(c.id for c in mine)}) at {recheck_time_text(wall())}: first verdict {first.get('verdict')} / "
                  f"{first.get('failure_category')} / confidence {first.get('confidence')} / model "
                  f"{first.get('model')}; the second verdict's issues follow, then the first's")
        issues = [header, *(str(i) for i in answer.get("issues") or []),
                  *(f"first verdict: {i}" for i in first.get("issues") or [])]
        lead = next((r for r in rows if not r.get("reused")), rows[0] if rows else None)
        for r in rows:
            fields = {k: answer.get(k) for k in ("verdict", "failure_category", "confidence", "model")}
            fields["issues"] = issues
            if r is lead:
                fields["calls"] = int(r.get("calls") or 0) + vreport.llm_calls
            db.replace_verification_verdict(str(r["obs_uid"]), int(r["req_id"]), fields)
        rep.rechecked += 1
        rep.changed += answer.get("verdict") != "valid"
        rep.items.append({"id": rid, "conflicts": [c.id for c in mine], "first": first.get("verdict"),
                          "second": answer.get("verdict"), "failure_category": answer.get("failure_category"),
                          "calls": vreport.llm_calls})
        log.info("recheck %s after %s: %s -> %s (decide only; status unchanged)", rid,
                 ", ".join(c.id for c in mine), first.get("verdict"), answer.get("verdict"))
    return rep
