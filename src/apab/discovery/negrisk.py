"""Auto-generate negRisk partition relationships (no LLM involved).

A negRisk event is a set of binary questions administered by the NegRiskAdapter (v1) or the
NegRiskModule (Protocol V2). The contracts guarantee different things (research:
docs/research/onchain-mechanics.md section 3d / 4, gamma-catalog.md section 8):

* **v1**: at most one question can resolve YES (a second YES reverts). Nothing enforces that
  at least one does, and new questions can be appended to the event at any time. So the only
  safe constraint is ``at_most_one(all questions)``.
* **v2**: the arity is fixed and baked into every position id; a synthetic "Other" condition
  (index = arity) resolves YES when every real condition resolves NO. Exactly one of
  {real conditions + Other} resolves YES, so ``exactly_one(...)`` is valid - but only when every
  one of those conditions, including Other, is in the catalog.

Every market of the event that is in the database is a member (tradeable or not, including
"Other" and placeholders): the solver must see the worlds in which an untradeable question wins.

Lifecycle: a person's hold (SUSPENDED / REJECTED) is never undone here - not when the logic of
the partition changes, and not when questions are added (the new partition inherits the hold).
A partition retired only because its event left the catalog (possibly a listing gap) gets its
previous status and approval back when the event returns with the same logic.
"""

from __future__ import annotations

import hashlib
import logging
import re
import unicodedata
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from apab.config import Settings
from apab.logic.dsl import RESERVED, validate_aliases
from apab.models import Event, Market, Relationship, RelationshipKind, RelationshipMarket, RelationshipStatus
from apab.storage.db import Database, utc_now_iso

log = logging.getLogger(__name__)

SOURCE = "auto:negrisk"
MAX_ALIAS_LEN = 40
MIN_TRADEABLE = 2
V2_NEGRISK_MODULE_ID = 2  # research: moduleId 1 = Binary, 2 = NegRisk, 3 = Combinatorial
_NON_ALNUM = re.compile(r"[^A-Z0-9]+")
_FINAL = (RelationshipStatus.RETIRED, RelationshipStatus.REJECTED)
_HOLDS = (RelationshipStatus.SUSPENDED, RelationshipStatus.REJECTED)  # a person said "do not trade"
CATALOG_RETIRE_NOTE = "negRisk event closed or no longer in the catalog"
# verification key: the lifecycle a partition had before CATALOG_RETIRE_NOTE retired it
RETIRED_FROM = "retired_from"

REASONING_V1 = (
    "negRisk event (protocol v1, NegRiskAdapter): the adapter rejects a second YES report, so at most one "
    "of these questions can resolve YES. A basket of NO tokens on all k listed questions therefore pays at "
    "least k-1 in every world (k if none of them wins) and can be converted immediately, so NO baskets are "
    "safe. At least one YES is NOT enforced on-chain and questions can be added later, so the constraint is "
    "at_most_one, never exactly_one: a basket of every YES is not risk-free."
)
REASONING_V2_EXACT = (
    "negRisk event (protocol v2, NegRiskModule): the arity is fixed in the position ids and a synthetic "
    "'Other' condition resolves YES when every real condition resolves NO, so exactly one of the real "
    "conditions plus Other resolves YES. Every one of them, including Other, is in the catalog, so the "
    "constraint is exactly_one: NO baskets are safe because at most one question can resolve YES, and YES "
    "baskets are safe only because the set is exhaustive (exactly_one)."
)
REASONING_V2_PARTIAL = (
    "negRisk event (protocol v2, NegRiskModule): at most one condition can resolve YES, so NO baskets are "
    "safe (payout >= k-1 on k legs). The synthetic 'Other' condition and/or some real conditions are not in "
    "the catalog (or the position-id layout could not be confirmed), so the set is not known to be "
    "exhaustive: the constraint is at_most_one and a basket of every YES is not risk-free."
)
RISK_ADMIN = (
    "Admin emergency resolution exists (v1 NegRiskOperator emergencyResolveQuestion / UMA adapter "
    "resolveManually; v2 OracleAggregator resolveResult) and can override the oracle."
)
RISK_ADDED_QUESTIONS = (
    "v1: new questions can be appended to the event at any time, and nothing on-chain forces at least one "
    "question to resolve YES - only NO baskets are safe."
)
RISK_AUGMENTED = (
    "Augmented negRisk event: placeholder questions get named later and the meaning of 'Other' shrinks as "
    "they are; clarifications can change rules and clear books."
)
RISK_RESOLUTION = (
    "Each question still resolves separately; resolution can be slow or disputed (capital locked until "
    "converted/resolved)."
)


@dataclass(frozen=True)
class _V2Position:
    module: int
    base_hash: int
    arity: int
    condition_index: int
    outcome_index: int


def _decode_v2(token_id: str) -> _V2Position | None:
    """Decode a Protocol-V2 packed position id; None if it does not have the V2 layout."""
    try:
        value = int(token_id)
    except (TypeError, ValueError):
        return None
    reserved = (value >> 40) & ((1 << 64) - 1)
    if value <= 0 or value >= 1 << 256 or reserved:
        return None
    return _V2Position(
        module=value >> 248,
        base_hash=(value >> 120) & ((1 << 128) - 1),
        arity=(value >> 104) & 0xFFFF,
        condition_index=(value >> 8) & 0xFFFF,
        outcome_index=value & 0xFF,
    )


def v2_partition_complete(markets: Sequence[Market]) -> tuple[bool, str]:
    """Whether ``markets`` are exactly the full V2 neg-risk set (real conditions + Other).

    Checks every YES/NO position id decodes as a V2 NegRisk position of the same event (same
    module, base hash and arity), YES = outcome 0 and NO = outcome 1 of the same condition, the
    condition indices are exactly 0..arity, and the market flagged ``is_other`` sits at index
    ``arity`` (the synthetic Other). Returns (ok, reason).

    VERIFY-LIVE: how Gamma lists the synthetic Other of a v2 neg-risk event (does it have a market
    with negRiskOther and its own position ids?) - until confirmed, a missing Other keeps the
    partition at at_most_one.
    """
    if not markets:
        return False, "no markets"
    if any(m.protocol_version != "v2" for m in markets):
        return False, "not every market is protocol v2"
    others = [m for m in markets if m.is_other]
    if len(others) != 1:
        return False, f"expected exactly one 'Other' market, found {len(others)}"
    decoded: dict[str, int] = {}
    shape: tuple[int, int, int] | None = None
    for m in markets:
        yes, no = _decode_v2(m.yes_token_id), _decode_v2(m.no_token_id)
        if yes is None or no is None:
            return False, f"market {m.condition_id}: position ids are not v2-packed"
        if (yes.outcome_index, no.outcome_index) != (0, 1) or yes.condition_index != no.condition_index:
            return False, f"market {m.condition_id}: YES/NO position ids do not match one condition"
        this = (yes.module, yes.base_hash, yes.arity)
        if (no.module, no.base_hash, no.arity) != this:
            return False, f"market {m.condition_id}: YES/NO position ids belong to different events"
        if shape is None:
            shape = this
        elif this != shape:
            return False, "markets belong to different v2 events"
        decoded[m.condition_id] = yes.condition_index
    assert shape is not None
    module, _, arity = shape
    if module != V2_NEGRISK_MODULE_ID:
        return False, f"module id {module} is not NegRisk ({V2_NEGRISK_MODULE_ID})"
    if sorted(decoded.values()) != list(range(arity + 1)):
        return False, f"condition indices {sorted(decoded.values())} are not exactly 0..{arity}"
    if decoded[others[0].condition_id] != arity:
        return False, "the 'Other' market is not the synthetic Other condition (index = arity)"
    return True, f"all {arity} real conditions plus Other present"


# --------------------------------------------------------------------------------------
# Aliases
# --------------------------------------------------------------------------------------


def sanitize_alias(text: str) -> str:
    """Upper-case ``text`` and reduce it to ``[A-Z0-9_]`` (accents folded, runs collapsed).

    Returns "" if nothing usable remains. A leading digit is prefixed with ``M_`` and reserved
    DSL words get a ``_M`` suffix, so any non-empty result is a valid alias.
    """
    folded = unicodedata.normalize("NFKD", text or "").encode("ascii", "ignore").decode("ascii")
    alias = _NON_ALNUM.sub("_", folded.upper()).strip("_")[:MAX_ALIAS_LEN].rstrip("_")
    if not alias:
        return ""
    if alias[0].isdigit():
        alias = f"M_{alias}"
    if alias.lower() in RESERVED:
        alias = f"{alias}_M"
    return alias


def make_aliases(markets: Sequence[Market]) -> list[str]:
    """Unique, valid DSL aliases for ``markets`` (in order), from their group item titles.

    Falls back to "Other" for the catch-all market and to ``M{i}`` (1-based position) when the
    title yields nothing. Duplicates get ``_2``, ``_3``... suffixes.
    """
    used: set[str] = set()
    out: list[str] = []
    for i, m in enumerate(markets, start=1):
        base = sanitize_alias(m.group_item_title)
        if not base and m.is_other:
            base = "OTHER"
        if not base:
            base = f"M{i}"
        alias, n = base, 2
        while alias in used or alias.lower() in RESERVED:
            alias = f"{base}_{n}"
            n += 1
        used.add(alias)
        out.append(alias)
    validate_aliases(out)
    return out


# --------------------------------------------------------------------------------------
# Relationship construction
# --------------------------------------------------------------------------------------


def partition_id(event_id: str, condition_ids: Iterable[str]) -> str:
    """Stable id from the event id and the (sorted) member condition ids."""
    payload = event_id + "|" + ",".join(sorted(condition_ids))
    return "nr-" + hashlib.sha1(payload.encode()).hexdigest()[:16]


def _member_order(m: Market) -> tuple[str, str]:
    return (m.question_id or "", m.condition_id)


def _consistent(event: Event, markets: Sequence[Market]) -> str | None:
    """Reason the event's markets are not one negRisk set, or None if they look consistent."""
    for m in markets:
        if not m.neg_risk:
            return f"market {m.condition_id} is not flagged negRisk"
        if event.neg_risk_market_id and m.neg_risk_market_id and m.neg_risk_market_id != event.neg_risk_market_id:
            return f"market {m.condition_id} has a different negRiskMarketID"
    nr_ids = {m.neg_risk_market_id for m in markets if m.neg_risk_market_id}
    if len(nr_ids) > 1:
        return "markets carry different negRiskMarketIDs"
    return None


def _approval(settings: Settings) -> tuple[RelationshipStatus, str | None]:
    mode = settings.discovery.approval_mode
    if mode in ("auto_negrisk", "auto_all"):
        return RelationshipStatus.ACTIVE, f"auto:{mode}"
    return RelationshipStatus.VERIFIED, None


def build_partition(event: Event, markets: Sequence[Market], settings: Settings) -> Relationship | None:
    """The partition relationship for one negRisk event (not saved), or None if not eligible."""
    if not event.neg_risk:
        return None
    members = sorted(markets, key=_member_order)
    tradeable = [m for m in members if m.tradeable]
    if len(tradeable) < MIN_TRADEABLE:
        return None
    problem = _consistent(event, members)
    if problem:
        log.warning("negRisk event %s skipped: %s", event.event_id, problem)
        return None
    aliases = make_aliases(members)
    exact, why = False, "protocol v1: at-least-one is not enforced and questions can be added"
    if event.protocol_version == "v2":
        exact, why = v2_partition_complete(members)
    func = "exactly_one" if exact else "at_most_one"
    constraint = f"{func}({', '.join(aliases)})"
    if event.protocol_version == "v2":
        reasoning = REASONING_V2_EXACT if exact else REASONING_V2_PARTIAL
    else:
        reasoning = REASONING_V1
    risks = [RISK_ADMIN, RISK_RESOLUTION]
    if not exact:
        risks.insert(0, RISK_ADDED_QUESTIONS if event.protocol_version != "v2" else
                     "v2 set not confirmed complete: " + why + " - only NO baskets are safe.")
    if event.neg_risk_augmented or any(m.is_other or m.is_placeholder for m in members):
        risks.append(RISK_AUGMENTED)
    status, approved_by = _approval(settings)
    return Relationship(
        id=partition_id(event.event_id, (m.condition_id for m in members)),
        kind=RelationshipKind.NEGRISK_PARTITION,
        title=f"negRisk partition: {event.title or event.event_id}",
        markets=[RelationshipMarket(a, m.condition_id) for a, m in zip(aliases, members, strict=True)],
        constraints=[constraint],
        reasoning=reasoning,
        risks=risks,
        status=status,
        source=SOURCE,
        verification={
            "event_id": event.event_id,
            "protocol_version": event.protocol_version,
            "constraint": func,
            "exhaustive_check": why,
            "members": len(members),
            "tradeable": len(tradeable),
            "llm_verification_required": False,
        },
        approved_by=approved_by,
        approved_at=utc_now_iso() if approved_by else None,
    )


def _same_logic(a: Relationship, b: Relationship) -> bool:
    return (
        [m.condition_id for m in a.markets] == [m.condition_id for m in b.markets]
        and a.verification.get("constraint") == b.verification.get("constraint")
    )


def _note(status: RelationshipStatus, note: str) -> dict[str, Any]:
    """A status note as ``Database.set_relationship_status`` writes it, marked as automatic."""
    return {"at": utc_now_iso(), "status": str(status), "note": note, "by": SOURCE}


_RESTORABLE = frozenset(str(s) for s in RelationshipStatus if s is not RelationshipStatus.RETIRED)


def _status_before_retirement(rel: Relationship) -> Mapping[str, Any] | None:
    """The status and approval a partition had before CATALOG_RETIRE_NOTE retired it (None if it
    is not retired, or was retired for another reason)."""
    if rel.status is not RelationshipStatus.RETIRED:
        return None
    before = rel.verification.get(RETIRED_FROM)
    if not isinstance(before, Mapping):
        before = _legacy_status_before_retirement(rel)
    return before if before is not None and before.get("status") in _RESTORABLE else None


def _legacy_status_before_retirement(rel: Relationship) -> Mapping[str, Any] | None:
    """For partitions retired by CATALOG_RETIRE_NOTE before RETIRED_FROM was recorded: the status
    of the last earlier status note (CLI approvals, suspensions...), else the status the approval
    fields imply (approved: ACTIVE, else VERIFIED). Approval fields survive retirement."""
    notes = [n for n in rel.verification.get("status_notes") or [] if isinstance(n, Mapping)]
    if not notes or notes[-1].get("status") != str(RelationshipStatus.RETIRED) \
            or notes[-1].get("note") != CATALOG_RETIRE_NOTE:
        return None
    earlier = [n.get("status") for n in notes[:-1] if n.get("status") in _RESTORABLE]
    implied = RelationshipStatus.ACTIVE if rel.approved_by else RelationshipStatus.VERIFIED
    return {"status": earlier[-1] if earlier else str(implied), "approved_by": rel.approved_by,
            "approved_at": rel.approved_at}


def _held_status(rel: Relationship) -> RelationshipStatus | None:
    """SUSPENDED / REJECTED when a person put the partition on hold, also when it was retired
    afterwards only because its event left the catalog; None otherwise."""
    if rel.status in _HOLDS:
        return rel.status
    before = _status_before_retirement(rel)
    if before is not None and RelationshipStatus(before["status"]) in _HOLDS:
        return RelationshipStatus(before["status"])
    return None


def _merge_existing(new: Relationship, old: Relationship) -> Relationship:
    """Refresh an existing partition in place (same id: same event and member set).

    * Same members and constraint function: keep status and approval (a person may have
      approved, rejected or suspended it).
    * A person's hold (SUSPENDED / REJECTED) stays even when the constraint function changed.
    * Retired only because its event left the catalog: the status and approval it had before
      come back (a hold always; any other status only with unchanged logic).
    * Otherwise the policy status of ``new`` applies again.
    """
    new.created_at = old.created_at
    notes = list(old.verification.get("status_notes") or [])
    same = _same_logic(new, old)
    before = _status_before_retirement(old)
    hold = _held_status(old)
    if before is not None and (same or hold is not None):
        new.status = RelationshipStatus(before["status"])
        new.approved_by = before.get("approved_by") if same else None
        new.approved_at = before.get("approved_at") if same else None
        notes.append(_note(new.status, "restored: the negRisk event is back in the catalog"))
        log.info("negRisk partition %s restored to %s: its event is back in the catalog", new.id, new.status)
    elif same and old.status is not RelationshipStatus.RETIRED:
        new.status, new.approved_by, new.approved_at = old.status, old.approved_by, old.approved_at
    elif hold is not None:
        new.status, new.approved_by, new.approved_at = hold, None, None
        log.info("negRisk partition %s: constraint changed to %s, kept %s", new.id,
                 new.verification.get("constraint"), hold)
    if notes:
        new.verification["status_notes"] = notes
    return new


def _inherit_hold(new: Relationship, priors: Sequence[Relationship]) -> None:
    """A partition with a new member set (questions were added to the event) keeps a person's
    hold: when the event's latest partition is on hold, the new one gets that status instead of
    the approval policy's, with the old status notes."""
    if not priors:
        return
    latest = max(priors, key=lambda r: (r.created_at, r.id))
    hold = _held_status(latest)
    if hold is None:
        return
    new.status, new.approved_by, new.approved_at = hold, None, None
    new.verification["status_notes"] = [*(latest.verification.get("status_notes") or []),
                                        _note(hold, f"inherited from {latest.id}: the member set changed")]
    log.info("negRisk partition %s inherits %s from %s", new.id, hold, latest.id)


def _retire(db: Database, rel: Relationship, note: str, *, restorable: bool = False) -> None:
    """Retire a partition. ``restorable``: remember its status and approval, so they come back if
    its event returns (it may only have been missing from one catalog listing)."""
    current = db.get_relationship(rel.id) or rel
    if current.status is RelationshipStatus.RETIRED:
        return
    if restorable:
        current.verification[RETIRED_FROM] = {"status": str(current.status), "approved_by": current.approved_by,
                                              "approved_at": current.approved_at, "at": utc_now_iso()}
        db.save_relationship(current)
    db.set_relationship_status(rel.id, RelationshipStatus.RETIRED, note=note)
    log.info("retired negRisk partition %s: %s", rel.id, note)


def build_negrisk_relationships(db: Database, settings: Settings) -> list[Relationship]:
    """Create / refresh one NEGRISK_PARTITION per open negRisk event with >= 2 tradeable markets.

    Idempotent: the id is stable for a given event and member set, and re-running does not
    change status or approval of an unchanged partition. When an event's member set changes, the
    new partition gets a new id (inheriting a person's SUSPENDED / REJECTED hold, see
    ``_inherit_hold``) and the old one is retired; partitions of events that closed or left the
    catalog are retired too, restorably (``_merge_existing``). Returns the partitions saved by
    this run.
    """
    existing: dict[str, list[Relationship]] = {}
    for rel in db.list_relationships(kind=RelationshipKind.NEGRISK_PARTITION):
        existing.setdefault(str(rel.verification.get("event_id", "")), []).append(rel)

    saved: list[Relationship] = []
    open_event_ids: set[str] = set()
    for event in db.list_events(active_only=False, neg_risk=True):
        if event.closed:
            continue
        open_event_ids.add(event.event_id)
        rel = build_partition(event, db.markets_for_event(event.event_id), settings)
        if rel is None:
            continue
        old = db.get_relationship(rel.id)
        if old is not None:
            rel = _merge_existing(rel, old)
        else:
            _inherit_hold(rel, existing.get(event.event_id, []))
        db.save_relationship(rel)
        db.add_provenance(rel.id, SOURCE)
        saved.append(rel)
        for prev in existing.get(event.event_id, []):
            if prev.id != rel.id and prev.status not in _FINAL:
                _retire(db, prev, f"member set changed; replaced by {rel.id}")

    for event_id, rels in existing.items():
        if event_id in open_event_ids:
            continue
        for prev in rels:
            if prev.status not in _FINAL:
                _retire(db, prev, CATALOG_RETIRE_NOTE, restorable=True)
    log.info("negRisk partitions: %d saved", len(saved))
    return saved
