"""Which relationships ``apab observe`` watches: the observation universe.

The universe is chosen from the relationships whose status is in ``observe.statuses`` (observing
never requires approving a relationship for trading; the default lists "proposed" too, so
relationships not verified yet are observed provisionally - the study counts only verified /
active ones, and ``apab discover verify`` verifies the observed ones first) and whose kind is in
``observe.kinds`` (empty: every kind), in three strata:

* ``top``: negRisk partitions by event liquidity, descending, while they fit in
  ``top_share`` of the ``max_markets`` member-market budget (the first one that does not fit
  ends the stratum; what is left of its share goes to ``sample``);
* ``sample``: the other partitions whose event liquidity is at least
  ``sample_min_event_liquidity_usd``, in ascending ``sha256(event_id)`` order - a deterministic
  pseudo-random order that survives restarts (a new event slots in at its hash) - each one
  taken when it fits in what is left of the budget, skipped (counted) when it does not;
* ``ai``: every other relationship kind (LLM-found relationships and code ladders), outside the
  budget - with PROPOSED ones observed this can be thousands of relationships.

A verdict never removes a panel member: with ``observe.panel_rates`` set, a relationship whose
panel decision (``obs_panel``) makes it a member is kept whatever its status is now (a verifier
may have rejected it after its first window) for as long as its markets are open; its status at
each load is in the ``obs_universe`` change log (``rel_status``) so analysis can filter. Every other
relationship keeps the ``observe.statuses`` filter.

With ``observe.panel_rates`` set, the selection is instead the core panel plus an extended set
(:func:`_select_panel`, :mod:`apab.observe.panel`): every candidate gets a panel stratum, fixed the
first time it is seen; the members of the stratified hash sample are always tracked (never shed by
the budget); the others are tracked as the :class:`~apab.observe.panel.TrackerPolicy` allows
within ``2 * max_markets`` tokens (sticky: no re-ranking). The old stratum names stay in
:attr:`UniverseEntry.stratum` for the readers of ``stratum`` (windows, the study): panel members
are ``sample``, extended partitions ``top``, other extended kinds ``ai``; the panel stratum is
:attr:`UniverseEntry.panel_stratum`.

A relationship counts its tradeable member markets (the ones whose books are subscribed)
against the budget. ``max_days_to_resolution`` (0 = no limit) skips relationships whose latest
tradeable member ends further away (or has no end date). Nothing is dropped silently: every
relationship left out is counted under a reason in :attr:`Universe.skipped`.

Selection only reads the database (``list_relationships``, ``list_events``, ``get_event``,
``get_markets``), loads member markets in chunks in stratum order - never the whole catalog -
and is safe to run in a worker thread. A source that also offers ``list_relationship_heads`` and
``get_relationships`` (:class:`~apab.storage.db.Database` does) is screened on light rows (id,
kind, status, event id, member condition ids) and only the relationships kept are built, so a
reload does not build every candidate (~6,000) to keep a few hundred. A kept relationship that
changed or vanished between the two reads is left out (``changed``) until the next reload.
"""

from __future__ import annotations

import dataclasses
import hashlib
import logging
import math
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, Protocol

from apab.arb.detector import parse_end_ms
from apab.config import Settings
from apab.models import Event, Market, Relationship, RelationshipKind, RelationshipStatus
from apab.observe.panel import (
    Candidate,
    FrameRow,
    PanelRates,
    PanelState,
    StickyFillPolicy,
    TrackerPolicy,
    TrackerState,
    liquidity_tier,
    panel_key,
    shape_of,
    stratum_key,
    summary_label,
)
from apab.storage.db import RelationshipHead

STRATA = ("top", "sample", "ai")
# A negRisk partition needs two tradeable members to hold a basket (as discovery requires).
MIN_PARTITION_MARKETS = 2
log = logging.getLogger(__name__)

LOAD_CHUNK = 100  # relationships whose markets are loaded per database round trip
DAY_MS = 86_400_000

# Skip reasons (stable codes, counted in Universe.skipped)
SKIP_KIND = "kind"  # kind not in observe.kinds
SKIP_EVENT_CLOSED = "event_closed"  # the partition's event is closed
SKIP_NO_TRADEABLE = "no_tradeable"  # too few tradeable member markets
SKIP_MAX_DAYS = "max_days"  # resolves later than observe.max_days_to_resolution
SKIP_UNKNOWN_END = "unknown_end_date"  # a tradeable member has no end date (max_days set)
SKIP_LOW_LIQUIDITY = "low_liquidity"  # not top, event liquidity below the sample minimum
SKIP_BUDGET = "budget"  # would exceed the remaining max_markets budget
SKIP_CHANGED = "changed"  # kept, but changed or deleted in the database while it was being selected
SKIP_MARKET_CLOSED = "market_closed"  # (left_out only, counted under its skip reason) a member market closed
PANEL_STRATUM = "sample"  # the old stratum name of panel members (see the module docstring)


class UniverseSource(Protocol):
    """The read-only part of :class:`~apab.storage.db.Database` the selection uses."""

    def list_relationships(self, status: Any = None, kind: Any = None) -> list[Relationship]: ...

    def list_events(self, active_only: bool = True, neg_risk: bool | None = None) -> list[Event]: ...

    def get_event(self, event_id: str) -> Event | None: ...

    def get_markets(self, condition_ids: Iterable[str]) -> dict[str, Market]: ...

    # optional (see the module docstring): list_relationship_heads(status, kind) -> [RelationshipHead]
    # and get_relationships(ids) -> {id: Relationship}


@dataclass(frozen=True)
class UniverseEntry:
    """One observed relationship."""

    relationship: Relationship
    stratum: str  # "top" | "sample" | "ai"
    k: int  # tradeable member markets (what counts against the budget)
    event_id: str | None
    event_liquidity: float | None
    event_volume: float | None
    panel: bool = False  # member of the never-shed core panel
    pi: float = 0.0  # inclusion probability of its panel stratum (0: no panel configured)
    panel_stratum: str = ""  # shape|provenance|tier, e.g. "pair|llm_4of4|10k+"
    panel_key: str = ""  # the key its draw is hashed on (ids sharing it share the draw; see panel.panel_key)
    provenance: str = "unknown"  # provenance group now (Database.provenance_summary, else the source)
    tracked: bool = True  # subscribed (panel members always, when they can be)
    rel_created_ms: int | None = None  # discovery time (relationships.created_at)
    markets_created_ms: tuple[int | None, int | None] = (None, None)  # earliest, latest member market creation

    @property
    def relationship_id(self) -> str:
        return self.relationship.id

    def row(self) -> dict[str, Any]:
        """Its ``obs_universe`` row (``session_id`` and ``loaded_ms`` are added by the store)."""
        return {
            "relationship_id": self.relationship.id,
            "kind": str(self.relationship.kind),
            "stratum": self.stratum,
            "k": self.k,
            "event_id": self.event_id,
            "event_liquidity": self.event_liquidity,
            "event_volume": self.event_volume,
        }

    def record_row(self, *, tracked: bool | None = None) -> dict[str, Any]:
        """:meth:`row` with the panel and provenance columns (what the runtime records)."""
        first, last = self.markets_created_ms
        return {**self.row(), "panel": int(self.panel), "pi": self.pi, "panel_stratum": self.panel_stratum,
                "panel_key": self.panel_key or None,
                "provenance": self.provenance, "rel_created_ms": self.rel_created_ms,
                "markets_created_first_ms": first, "markets_created_last_ms": last,
                "tracked": int(self.tracked if tracked is None else tracked),
                "rel_status": str(self.relationship.status)}


@dataclass
class Universe:
    """The relationships to observe, their stratum, and what was left out and why."""

    entries: list[UniverseEntry]
    # every member market (tradeable or not) of the chosen relationships, one object per condition id
    markets: dict[str, Market]
    max_markets: int
    budget_used: int  # tradeable member markets of the top and sample strata
    skipped: dict[str, int] = field(default_factory=dict)  # reason -> relationships left out
    candidates: int = 0  # relationships in observe.statuses (before any filter)
    unknown_kinds: tuple[str, ...] = ()  # observe.kinds entries that are no relationship kind
    event_liquidity: dict[str, float] = field(default_factory=dict)  # event id -> liquidity (events read)
    event_tags: dict[str, tuple[str, ...]] = field(default_factory=dict)  # event id -> tags (events read)
    event_volume: dict[str, float] = field(default_factory=dict)  # event id -> volume (events read)
    left_out: dict[str, str] = field(default_factory=dict)  # relationship id -> why it is not tracked
    untracked_panel: list[UniverseEntry] = field(default_factory=list)  # panel members that cannot be tracked
    panel_counts: dict[str, dict[str, Any]] = field(default_factory=dict)  # stratum -> candidates, members, pi
    panel_tokens: int = 0  # tokens of the tracked panel members
    capacity_tokens: int = 0  # 2 * max_markets

    @property
    def relationships(self) -> list[Relationship]:
        return [e.relationship for e in self.entries]

    @property
    def strata(self) -> dict[str, str]:
        """relationship id -> stratum."""
        return {e.relationship.id: e.stratum for e in self.entries}

    def signature(self) -> frozenset[tuple[str, str]]:
        """(relationship id, stratum) pairs: equal signatures = an unchanged universe."""
        return frozenset((e.relationship.id, e.stratum) for e in self.entries)

    def rows(self) -> list[dict[str, Any]]:
        return [e.row() for e in self.entries]

    def record_rows(self, tracked: Iterable[str] | None = None) -> list[dict[str, Any]]:
        """The ``obs_universe`` rows of a load: every entry in ``tracked`` (default: all) and every
        panel member, the ones not tracked with ``tracked = 0``."""
        ids = None if tracked is None else set(tracked)
        out = []
        for e in self.entries:
            on = ids is None or e.relationship.id in ids
            if on or e.panel:
                out.append(e.record_row(tracked=on))
        out.extend(e.record_row(tracked=False) for e in self.untracked_panel)
        return out

    def tradeable_markets(self) -> dict[str, Market]:
        """The tradeable member markets of the chosen relationships (condition id -> Market)."""
        return {cid: m for cid, m in self.markets.items() if m.tradeable}

    def market_liquidity(self) -> dict[str, float]:
        """condition id -> the liquidity of the market's own event (else of its relationship's)."""
        out: dict[str, float] = {}
        for e in self.entries:
            for rm in e.relationship.markets:
                m = self.markets.get(rm.condition_id)
                liq = self.event_liquidity.get(m.event_id) if m is not None and m.event_id else None
                liq = liq if liq is not None else (e.event_liquidity or 0.0)
                if liq > out.get(rm.condition_id, -1.0):
                    out[rm.condition_id] = liq
        return out

    def counts(self) -> dict[str, Any]:
        """Summary for logs, the status and ``obs_sessions`` (JSON-serialisable)."""
        strata: dict[str, dict[str, int]] = {s: {"relationships": 0, "markets": 0} for s in STRATA}
        for e in self.entries:
            strata[e.stratum]["relationships"] += 1
            strata[e.stratum]["markets"] += e.k
        tradeable = self.tradeable_markets()
        out: dict[str, Any] = {
            "relationships": len(self.entries),
            "markets": len(tradeable),
            "tokens": 2 * len(tradeable),
            "max_markets": self.max_markets,
            "budget_used": self.budget_used,
            "candidates": self.candidates,
            "strata": strata,
            "skipped": dict(sorted(self.skipped.items())),
        }
        if self.panel_counts:
            out["panel"] = {"members": sum(c["members"] for c in self.panel_counts.values()),
                            "tracked": sum(1 for e in self.entries if e.panel), "untracked": len(self.untracked_panel),
                            "tokens": self.panel_tokens, "capacity_tokens": self.capacity_tokens}
        return out

    def summary(self) -> str:
        c = self.counts()
        s = c["strata"]
        skipped = ", ".join(f"{k} {v}" for k, v in c["skipped"].items()) or "none"
        panel = c.get("panel")
        if panel:
            skipped += (f"; panel {panel['members']} members ({panel['tracked']} tracked, {panel['tokens']} tokens of "
                        f"{panel['capacity_tokens']})")
        return (f"{c['relationships']} relationships, {c['markets']} markets (budget {c['budget_used']}/"
                f"{c['max_markets']}): top {s['top']['relationships']} ({s['top']['markets']} markets), "
                f"sample {s['sample']['relationships']} ({s['sample']['markets']}), ai {s['ai']['relationships']} "
                f"({s['ai']['markets']}); skipped: {skipped}")


# ------------------------------------------------------------------------------------- helpers


def sample_key(event_id: str) -> str:
    """The sample stratum's order key: hex sha256 of the event id (restart-stable)."""
    return hashlib.sha256(event_id.encode("utf-8")).hexdigest()


def _is_partition(rel: RelationshipHead) -> bool:
    return rel.kind is RelationshipKind.NEGRISK_PARTITION


def _head(rel: Relationship) -> RelationshipHead:
    """The light row of a relationship already built (a source without the light listing)."""
    eid = rel.verification.get("event_id") if isinstance(rel.verification, Mapping) else None
    return RelationshipHead(rel.id, rel.kind, rel.status, eid if isinstance(eid, str) and eid else None,
                            tuple(rm.condition_id for rm in rel.markets))


def iso_ms(text: Any) -> int | None:
    """Epoch ms of an ISO-8601 time (UTC when it has no zone), None when it is not one."""
    if not isinstance(text, str) or not text:
        return None
    try:
        dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return int(dt.timestamp() * 1000)


def provenance_summary(db: Any, wide_models: Sequence[str] = ()) -> dict[str, Any] | None:
    """``db.provenance_summary()`` when the database has it (added by discovery), else None.
    ``wide_models`` (``discovery.wide_models``, run 2) is passed only when set: empty, the call
    is the one of run 1."""
    fn = getattr(db, "provenance_summary", None)
    if not callable(fn):
        return None
    try:
        out = fn(wide_models=list(wide_models)) if wide_models else fn()
    except Exception:
        log.exception("provenance_summary failed: provenance falls back to relationships.source")
        return None
    return out if isinstance(out, Mapping) else None


def _finite(x: Any) -> float:
    try:
        v = float(x)
    except (TypeError, ValueError):
        return 0.0
    return v if math.isfinite(v) else 0.0


class _Selector:
    """One selection pass (see :func:`select_universe`)."""

    def __init__(self, db: UniverseSource, settings: Settings, now_ms: int):
        self.db = db
        self.obs = settings.observe
        # run 2's labels (provenance_summary); empty in run 1
        self.wide_models = tuple(getattr(getattr(settings, "discovery", None), "wide_models", None) or ())
        self.now_ms = int(now_ms)
        self.skipped: dict[str, int] = {}
        self.left_out: dict[str, str] = {}  # relationship id -> skip reason (those screened)
        # loaded so far (chosen or examined): light MarketHead rows when the source offers them
        # (get_market_heads), the full rows of the members kept are read at the end (full_markets)
        self.markets: dict[str, Any] = {}
        heads = getattr(db, "get_market_heads", None)
        self._get = heads if callable(heads) else db.get_markets
        self.light = callable(heads)
        self.full_rows = True  # False: the universe keeps the light rows (the coordinator reads no more)
        self.events: dict[str, Event | None] = {}

    def skip(self, reason: str, n: int = 1, *, rid: str | None = None, closed: bool = False) -> None:
        if n > 0:
            self.skipped[reason] = self.skipped.get(reason, 0) + n
        if rid is not None:
            self.left_out[rid] = SKIP_MARKET_CLOSED if closed else reason

    def any_closed(self, rel: RelationshipHead) -> bool:
        return any((m := self.markets.get(cid)) is not None and m.closed for cid in rel.condition_ids)

    # -------------------------------------------------------------- loading
    def load_events(self, event_ids: Iterable[str], *, neg_risk: bool = False) -> None:
        """Load events by id: ``neg_risk`` reads every negRisk event in one query first (the
        partitions' events); whatever is still missing is read one by one."""
        wanted = {e for e in event_ids if e and e not in self.events}
        if not wanted:
            return
        if neg_risk:
            for ev in self.db.list_events(active_only=False, neg_risk=True):
                if ev.event_id in wanted:
                    self.events[ev.event_id] = ev
        for eid in sorted(wanted - set(self.events)):
            self.events[eid] = self.db.get_event(eid)

    def load_markets(self, rels: Sequence[RelationshipHead]) -> None:
        missing = [cid for r in rels for cid in r.condition_ids if cid not in self.markets]
        if missing:
            self.markets.update(self._get(missing))

    def full_markets(self, condition_ids: Iterable[str]) -> dict[str, Market]:
        """The full rows of these markets among those screened (read now when screened light;
        a market gone meanwhile is left out, as one not found at the screening). The last use of
        the screened rows: those replaced are dropped."""
        wanted = [cid for cid in condition_ids if cid in self.markets]
        if not self.light or not self.full_rows:
            return {cid: self.markets[cid] for cid in wanted}
        full: dict[str, Market] = {}
        for i in range(0, len(wanted), 5 * LOAD_CHUNK):  # light rows dropped as their full rows come:
            chunk = wanted[i:i + 5 * LOAD_CHUNK]  # (the one process keeps nearly all: never both at once)
            full.update(self.db.get_markets(chunk))
            for cid in chunk:
                del self.markets[cid]
        return {cid: full[cid] for cid in wanted if cid in full}

    def event_of(self, rel: RelationshipHead) -> str | None:
        """A partition's event id (``verification.event_id``; else its members' event, loaded)."""
        if rel.event_id:
            return rel.event_id
        self.load_markets([rel])
        ids = sorted({m.event_id for cid in rel.condition_ids if (m := self.markets.get(cid)) and m.event_id})
        return ids[0] if ids else None

    # -------------------------------------------------------------- checks
    def tradeable_count(self, rel: RelationshipHead) -> int:
        return sum(1 for cid in rel.condition_ids if (m := self.markets.get(cid)) is not None and m.tradeable)

    def date_problem(self, rel: RelationshipHead) -> str | None:
        """SKIP_MAX_DAYS / SKIP_UNKNOWN_END when ``max_days_to_resolution`` rules ``rel`` out."""
        max_days = self.obs.max_days_to_resolution
        if not max_days > 0:
            return None
        latest = None
        for cid in rel.condition_ids:
            m = self.markets.get(cid)
            if m is None or not m.tradeable:
                continue
            end = parse_end_ms(m.end_date)
            if end is None:
                return SKIP_UNKNOWN_END
            latest = end if latest is None else max(latest, end)
        if latest is not None and latest - self.now_ms > max_days * DAY_MS:
            return SKIP_MAX_DAYS
        return None

    def entry(self, rel: Relationship, stratum: str, k: int, event_id: str | None, **panel: Any) -> UniverseEntry:
        ev = self.events.get(event_id) if event_id else None
        created = [t for rm in rel.markets if (m := self.markets.get(rm.condition_id)) is not None
                   and (t := iso_ms(m.created_at)) is not None]
        return UniverseEntry(rel, stratum, k, event_id,
                             None if ev is None else _finite(ev.liquidity),
                             None if ev is None else _finite(ev.volume),
                             rel_created_ms=iso_ms(rel.created_at),
                             markets_created_ms=(min(created), max(created)) if created else (None, None), **panel)

    def member_events(self, condition_ids: Iterable[str]) -> list[str]:
        return sorted({m.event_id for cid in condition_ids if (m := self.markets.get(cid)) is not None and m.event_id})

    def min_liquidity(self, event_ids: Iterable[str]) -> float:
        """The liquidity of the least liquid of these events (0 when none is known)."""
        values = [_finite(ev.liquidity) for e in event_ids if (ev := self.events.get(e)) is not None]
        return min(values) if values else 0.0

    def panel_stratum(self, rel: Relationship, summary: Mapping[str, Any] | None, partition_event: str | None) -> str:
        ids = self.member_events(rm.condition_id for rm in rel.markets)
        if partition_event and partition_event not in ids:
            ids.append(partition_event)
        return stratum_key(shape_of(rel.kind, rel.source, rel.verification, len(rel.markets)),
                           summary_label(summary, rel.id, rel.source), liquidity_tier(self.min_liquidity(ids)))

    def screen(self, rel: RelationshipHead, min_k: int) -> tuple[int, str | None]:
        """(tradeable member count, why it is skipped or None) - markets must be loaded."""
        k = self.tradeable_count(rel)
        if k < min_k:
            return k, SKIP_NO_TRADEABLE
        return k, self.date_problem(rel)


class _ChooseAll:
    """The tracker policy of a worker process: the coordinator applied the capacity already."""

    def choose(self, candidates: Sequence[Candidate], capacity_tokens: int, state: TrackerState) -> set[str]:
        return {c.relationship_id for c in candidates}


def select_universe(db: UniverseSource, settings: Settings, now_ms: int, *, panel: PanelState | None = None,
                    policy: TrackerPolicy | None = None, restrict: Mapping[str, str | None] | None = None,
                    full_markets: bool = True) -> Universe:
    """Choose the relationships ``apab observe`` watches (see the module docstring).

    Deterministic for a given database and ``now_ms`` (with ``observe.panel_rates``: and the
    panel state, which this call extends with the decisions and rates it makes - the caller
    stores them, see :meth:`PanelState.take_unsaved`). Returns the chosen relationships with
    every member market of theirs (fresh objects, not shared with anything else), and counts
    what was left out per reason.

    ``restrict`` (a worker process, apab.observe.workers): relationship id -> its stratum in the
    coordinator's universe. Only these are considered, every one that passes the screens is
    kept (the coordinator applied the budget / capacity), with the coordinator's stratum, and
    the panel decisions are only read (a relationship without one is left out: SKIP_CHANGED).
    The counts are then this worker's share only.

    ``full_markets`` False (the coordinator of worker processes, which reads only token ids,
    events and tradeability): with a source offering light market rows, ``Universe.markets``
    holds those (:class:`~apab.storage.db.MarketHead`) instead of full Market objects."""
    obs = settings.observe
    sel = _Selector(db, settings, now_ms)
    sel.full_rows = bool(full_markets)
    statuses = [RelationshipStatus(s) for s in obs.statuses]
    list_heads = getattr(db, "list_relationship_heads", None)
    get_full = getattr(db, "get_relationships", None)
    light = callable(list_heads) and callable(get_full)
    built: dict[str, Relationship] = {}  # relationships already built (a source without the light listing)
    state: PanelState | None = None
    if obs.panel_rates:
        state = panel if panel is not None else PanelState(seed=obs.panel_seed)
        if state.config is None:
            state.apply_config(PanelRates(obs.panel_rates), obs.panel_seed)
    # A verdict never removes a panel member: with a panel, every status is listed and the members
    # (a decision with u < pi) are kept whatever their status now; the others keep the status filter.
    keep_members = state is not None and bool(state.decisions)
    wanted = None if keep_members else statuses
    if not statuses and not keep_members:
        rels: list[RelationshipHead] = []
    elif light:
        rels = list_heads(status=wanted)  # type: ignore[misc]
    else:
        built = {r.id: r for r in db.list_relationships(status=wanted)}
        rels = [_head(r) for r in built.values()]
    if keep_members:
        allowed = set(statuses)
        rels = [h for h in rels if h.status in allowed or (state is not None and state.member(h.id))]
    if restrict is not None:
        rels = [h for h in rels if h.id in restrict and (state is None or h.id in state.decisions)]
    known_kinds = {str(k) for k in RelationshipKind}
    kinds = {str(k) for k in obs.kinds}
    unknown_kinds = tuple(sorted(kinds - known_kinds))

    def fetch(ids: list[str]) -> dict[str, Relationship]:
        if not ids:
            return {}
        return get_full(ids) if light else {i: built[i] for i in ids if i in built}  # type: ignore[misc]

    partitions: list[RelationshipHead] = []
    others: list[RelationshipHead] = []
    for rel in rels:
        if kinds and str(rel.kind) not in kinds:
            sel.skip(SKIP_KIND)
        elif _is_partition(rel):
            partitions.append(rel)
        else:
            others.append(rel)
    if state is not None:
        return _restricted(_select_panel(sel, [*partitions, *others], fetch, state,
                                         _ChooseAll() if restrict is not None else policy or StickyFillPolicy(),
                                         candidates=len(rels), unknown_kinds=unknown_kinds), restrict)
    if restrict is not None:  # no budget here: the coordinator's universe had room for all of them
        max_markets = 1 << 40
        obs = obs.model_copy(update={"max_markets": max_markets, "top_share": 1.0,
                                     "sample_min_event_liquidity_usd": 0.0})
        sel.obs = obs

    kept: list[tuple[RelationshipHead, str, int, str | None]] = []  # (head, stratum, k, event id)
    max_markets = int(obs.max_markets)
    used = 0

    # ---- top: by event liquidity, while they fit in top_share of the budget
    event_of = {rel.id: sel.event_of(rel) for rel in partitions}
    sel.load_events((e for e in event_of.values() if e), neg_risk=True)

    def liquidity(rel: RelationshipHead) -> float:
        eid = event_of[rel.id]
        ev = sel.events.get(eid) if eid else None
        return _finite(ev.liquidity) if ev is not None else 0.0

    open_partitions: list[RelationshipHead] = []
    for rel in partitions:
        eid = event_of[rel.id]
        ev = sel.events.get(eid) if eid else None
        if ev is not None and ev.closed:
            sel.skip(SKIP_EVENT_CLOSED, rid=rel.id)
        else:
            open_partitions.append(rel)

    top_budget = int(math.floor(max_markets * float(obs.top_share)))
    by_liquidity = sorted(open_partitions, key=lambda r: (-liquidity(r), event_of[r.id] or "", r.id))
    settled: set[str] = set()  # examined by the top stratum: taken, or skipped for a reason of their own
    full = False
    for i in range(0, len(by_liquidity), LOAD_CHUNK):
        chunk = by_liquidity[i:i + LOAD_CHUNK]
        sel.load_markets(chunk)
        for rel in chunk:
            k, problem = sel.screen(rel, MIN_PARTITION_MARKETS)
            if problem is not None:
                sel.skip(problem, rid=rel.id, closed=sel.any_closed(rel))
                settled.add(rel.id)  # not a sample candidate either
                continue
            if used + k > top_budget:
                full = True
                break
            used += k
            settled.add(rel.id)
            kept.append((rel, "top", k, event_of[rel.id]))
        if full:
            break

    # ---- sample: the rest above the liquidity floor, in sha256(event id) order
    floor = float(obs.sample_min_event_liquidity_usd)
    candidates: list[RelationshipHead] = []
    for rel in open_partitions:
        if rel.id in settled:
            continue
        if liquidity(rel) < floor:
            sel.skip(SKIP_LOW_LIQUIDITY, rid=rel.id)
        else:
            candidates.append(rel)
    candidates.sort(key=lambda r: (sample_key(event_of[r.id] or r.id), r.id))
    scanned = 0
    for i in range(0, len(candidates), LOAD_CHUNK):
        if max_markets - used < MIN_PARTITION_MARKETS:
            break
        chunk = candidates[i:i + LOAD_CHUNK]
        sel.load_markets(chunk)
        for rel in chunk:
            if max_markets - used < MIN_PARTITION_MARKETS:
                break
            scanned += 1
            k, problem = sel.screen(rel, MIN_PARTITION_MARKETS)
            if problem is not None:
                sel.skip(problem, rid=rel.id, closed=sel.any_closed(rel))
            elif used + k > max_markets:
                sel.skip(SKIP_BUDGET, rid=rel.id)
            else:
                used += k
                kept.append((rel, "sample", k, event_of[rel.id]))
    sel.skip(SKIP_BUDGET, len(candidates) - scanned)  # the budget ran out before these were examined
    for rel in candidates[scanned:]:
        sel.left_out[rel.id] = SKIP_BUDGET

    # ---- ai: every other kind, outside the budget
    sel.load_markets(others)
    other_events = {rel.id: sel.member_events(rel.condition_ids) for rel in others}
    sel.load_events(e for ids in other_events.values() for e in ids)
    for rel in others:
        k, problem = sel.screen(rel, 1)
        if problem is not None:
            sel.skip(problem, rid=rel.id, closed=sel.any_closed(rel))
            continue
        ids = other_events[rel.id]
        kept.append((rel, "ai", k, ids[0] if ids else None))

    # ---- build the relationships kept (only those), as screened
    full_rels = fetch([h.id for h, *_ in kept])
    summary = provenance_summary(db, sel.wide_models) if kept else None
    entries: list[UniverseEntry] = []
    for head, stratum, k, event_id in kept:
        rel = full_rels.get(head.id)
        if rel is None or _changed(rel, head):
            sel.skip(SKIP_CHANGED, rid=head.id)  # changed meanwhile: the next reload takes it as it is then
            if stratum != "ai":
                used -= k
            continue
        entries.append(sel.entry(rel, stratum, k, event_id, provenance=summary_label(summary, rel.id, rel.source),
                                 panel_stratum=sel.panel_stratum(rel, summary, event_of.get(rel.id))))
    if restrict is not None:
        max_markets = int(settings.observe.max_markets)
    return _restricted(_universe(sel, entries, max_markets=max_markets, used=used, candidates=len(rels),
                                 unknown_kinds=unknown_kinds), restrict)


def _restricted(u: Universe, restrict: Mapping[str, str | None] | None) -> Universe:
    """A worker's universe: the coordinator's stratum of each relationship (``restrict``)."""
    if restrict is not None:
        u.entries = [dataclasses.replace(e, stratum=s) if (s := restrict.get(e.relationship.id)) and s != e.stratum
                     else e for e in u.entries]
    return u


def _changed(rel: Relationship, head: RelationshipHead) -> bool:
    return (rel.kind is not head.kind or rel.status is not head.status
            or tuple(rm.condition_id for rm in rel.markets) != head.condition_ids)


def _universe(sel: _Selector, entries: list[UniverseEntry], **kw: Any) -> Universe:
    members = {rm.condition_id for e in entries for rm in e.relationship.markets}
    markets = sel.full_markets(cid for cid in sel.markets if cid in members)  # (the screening's order)
    events = {eid: ev for eid, ev in sel.events.items() if ev is not None}
    return Universe(entries=entries, markets=markets, max_markets=kw.pop("max_markets"), budget_used=kw.pop("used"),
                    skipped=sel.skipped, event_liquidity={e: _finite(ev.liquidity) for e, ev in events.items()},
                    event_tags={e: tuple(ev.tags) for e, ev in events.items()},
                    event_volume={e: _finite(ev.volume) for e, ev in events.items()}, left_out=sel.left_out, **kw)


def _select_panel(sel: _Selector, heads: list[RelationshipHead], fetch: Any, state: PanelState,
                  policy: TrackerPolicy, *, candidates: int, unknown_kinds: tuple[str, ...]) -> Universe:
    """The core panel and the extended set (see the module docstring)."""
    obs = sel.obs
    max_markets = int(obs.max_markets)
    capacity = 2 * max_markets
    for i in range(0, len(heads), 5 * LOAD_CHUNK):
        sel.load_markets(heads[i:i + 5 * LOAD_CHUNK])
    event_of = {h.id: sel.event_of(h) for h in heads if _is_partition(h)}
    undecided = [h for h in heads if h.id not in state.decisions]
    wanted = {e for e in event_of.values() if e}
    for h in undecided:
        wanted.update(sel.member_events(h.condition_ids))
    sel.load_events(wanted, neg_risk=True)
    new_rels = fetch([h.id for h in undecided])
    summary = provenance_summary(sel.db, sel.wide_models)
    for h in undecided:
        rel = new_rels.get(h.id)
        if rel is None or _changed(rel, h):
            continue  # decided at the next reload, as it is then
        state.decide(h.id, lambda rel=rel, h=h: sel.panel_stratum(rel, summary, event_of.get(h.id)), sel.now_ms,
                     panel_key(h.kind, event_of.get(h.id), h.condition_ids))

    counts: dict[str, dict[str, Any]] = {}
    panel_ok: list[tuple[RelationshipHead, int]] = []
    panel_out: list[tuple[RelationshipHead, int, str]] = []
    extended: list[tuple[RelationshipHead, int, frozenset[str]]] = []
    for h in heads:
        d = state.decisions.get(h.id)
        if d is None:
            sel.skip(SKIP_CHANGED, rid=h.id)
            continue
        pi = state.pi(d.stratum)
        member = d.u < pi
        c = counts.setdefault(d.stratum, {"candidates": 0, "members": 0, "tracked": 0, "pi": pi})
        c["candidates"] += 1
        c["members"] += int(member)
        eid = event_of.get(h.id)
        ev = sel.events.get(eid) if eid else None
        if ev is not None and ev.closed:
            problem: str | None = SKIP_EVENT_CLOSED
            k = sel.tradeable_count(h)
        else:
            k, problem = sel.screen(h, MIN_PARTITION_MARKETS if _is_partition(h) else 1)
        if problem is not None:
            sel.skip(problem, rid=h.id, closed=sel.any_closed(h))
            if member:
                panel_out.append((h, k, problem))
            continue
        if member:
            c["tracked"] += 1
            panel_ok.append((h, k))
        else:
            tokens = frozenset(t for cid in h.condition_ids if (m := sel.markets.get(cid)) is not None and m.tradeable
                               for t in (m.yes_token_id, m.no_token_id))
            extended.append((h, k, tokens))

    def tokens_of(h: RelationshipHead) -> set[str]:
        return {t for cid in h.condition_ids if (m := sel.markets.get(cid)) is not None and m.tradeable
                for t in (m.yes_token_id, m.no_token_id)}

    base: set[str] = set()
    for h, _k in panel_ok:
        base |= tokens_of(h)
    chosen = policy.choose([Candidate(h.id, toks, state.decisions[h.id].u) for h, _k, toks in extended],
                           max(0, capacity - len(base)), TrackerState(chosen=set(state.chosen),
                                                                       base_tokens=frozenset(base)))
    for h, _k, _t in extended:
        if h.id not in chosen:
            sel.skip(SKIP_BUDGET, rid=h.id)
    kept = [(h, k, True) for h, k in panel_ok] + [(h, k, False) for h, k, _t in extended if h.id in chosen]
    other_ids = {e for h, _k, _p in kept if not _is_partition(h) for e in sel.member_events(h.condition_ids)}
    other_ids |= {e for h, _k, _p in panel_out for e in sel.member_events(h.condition_ids)}
    sel.load_events(other_ids)
    full = {**new_rels, **fetch([h.id for h, _k, _p in kept if h.id not in new_rels]
                                + [h.id for h, _k, _w in panel_out if h.id not in new_rels])}

    def event_id(h: RelationshipHead) -> str | None:
        if h.id in event_of:
            return event_of[h.id]
        ids = sel.member_events(h.condition_ids)
        return ids[0] if ids else None

    def build(h: RelationshipHead, k: int, member: bool, *, tracked: bool) -> UniverseEntry | None:
        rel = full.get(h.id)
        if rel is None or _changed(rel, h):
            return None
        d = state.decisions[h.id]
        stratum = PANEL_STRATUM if member else ("top" if _is_partition(h) else "ai")
        return sel.entry(rel, stratum, k, event_id(h), panel=member, pi=state.pi(d.stratum), panel_stratum=d.stratum,
                         panel_key=d.key,
                         provenance=summary_label(summary, rel.id, rel.source), tracked=tracked)

    entries: list[UniverseEntry] = []
    tracked_ids: set[str] = set()
    for h, k, member in kept:
        e = build(h, k, member, tracked=True)
        if e is None:
            sel.skip(SKIP_CHANGED, rid=h.id)
            continue
        entries.append(e)
        tracked_ids.add(h.id)
    untracked = [e for h, k, _why in panel_out if (e := build(h, k, True, tracked=False)) is not None]
    state.chosen = {rid for rid in chosen if rid in tracked_ids}
    panel_tokens = set()
    used_markets: set[str] = set()
    for e in entries:
        for rm in e.relationship.markets:
            m = sel.markets.get(rm.condition_id)
            if m is not None and m.tradeable:
                used_markets.add(m.condition_id)
                if e.panel:
                    panel_tokens.update((m.yes_token_id, m.no_token_id))
    return _universe(sel, entries, max_markets=max_markets, used=len(used_markets), candidates=candidates,
                     unknown_kinds=unknown_kinds, untracked_panel=untracked, panel_counts=dict(sorted(counts.items())),
                     panel_tokens=len(panel_tokens), capacity_tokens=capacity)


def panel_frame(db: UniverseSource, settings: Settings, now_ms: int) -> tuple[list[FrameRow], dict[str, int]]:
    """The candidates a panel is drawn from as they are NOW (``apab panel plan``): every
    relationship in ``observe.statuses`` / ``observe.kinds`` that passes the screens, with its
    current panel stratum and tradeable markets / tokens; and the skip counts."""
    obs = settings.observe
    sel = _Selector(db, settings, now_ms)
    statuses = [RelationshipStatus(s) for s in obs.statuses]
    kinds = {str(k) for k in obs.kinds}
    list_heads = getattr(db, "list_relationship_heads", None)
    get_full = getattr(db, "get_relationships", None)
    if not statuses:
        return [], {}
    if callable(list_heads) and callable(get_full):
        heads = list_heads(status=statuses)
        full: dict[str, Relationship] | None = None
    else:
        full = {r.id: r for r in db.list_relationships(status=statuses)}
        heads = [_head(r) for r in full.values()]
    heads = [h for h in heads if not kinds or str(h.kind) in kinds]
    for i in range(0, len(heads), 5 * LOAD_CHUNK):
        sel.load_markets(heads[i:i + 5 * LOAD_CHUNK])
    event_of = {h.id: sel.event_of(h) for h in heads if _is_partition(h)}
    wanted = {e for e in event_of.values() if e} | {e for h in heads for e in sel.member_events(h.condition_ids)}
    sel.load_events(wanted, neg_risk=True)
    kept: list[RelationshipHead] = []
    for h in heads:
        eid = event_of.get(h.id)
        ev = sel.events.get(eid) if eid else None
        if ev is not None and ev.closed:
            sel.skip(SKIP_EVENT_CLOSED)
            continue
        _k, problem = sel.screen(h, MIN_PARTITION_MARKETS if _is_partition(h) else 1)
        if problem is not None:
            sel.skip(problem)
        else:
            kept.append(h)
    rels = full if full is not None else get_full([h.id for h in kept])  # type: ignore[misc]
    summary = provenance_summary(db, sel.wide_models)
    rows: list[FrameRow] = []
    for h in kept:
        rel = rels.get(h.id)
        if rel is None:
            sel.skip(SKIP_CHANGED)
            continue
        markets = [m for cid in h.condition_ids if (m := sel.markets.get(cid)) is not None and m.tradeable]
        rows.append(FrameRow(h.id, sel.panel_stratum(rel, summary, event_of.get(h.id)),
                             frozenset(m.condition_id for m in markets),
                             frozenset(t for m in markets for t in (m.yes_token_id, m.no_token_id)),
                             panel_key(h.kind, event_of.get(h.id), h.condition_ids)))
    return rows, sel.skipped
