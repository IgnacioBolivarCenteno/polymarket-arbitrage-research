"""Verdict templates: relationships that are identical up to the values in their markets' text.

``template_key`` gives a relationship a key that is equal for two relationships only when an
automated verifier, reading what it is shown, faces the same question in both: the same wording
of every member (up to number / date values), the same flags, the same event structure, the same
constraints between corresponding members, and the same ORDER, EQUALITY and SIGN pattern of every
value - so a date ladder of a recurring weekly series gets one key, while swapping two deadlines,
two thresholds or the direction of an implication gives another. The pipeline reuses a complete
automated verdict across one key (``discovery.template_reuse``), audits a share of the reuses
(``audit_selected``) and stops reusing a key on any disagreement (see ``apab.discovery.pipeline``).

What goes into the key (all of it, as JSON, then sha1; ``TEMPLATE_FORMAT`` versions it):

* per member, ``member_sig``: the skeleton (``slots.skeleton``: every number / date / time
  replaced by a placeholder) of EACH comparison field - question, rules (description), resolution
  source, group item title, the market's copy of the event title, the event's title and
  description, and every clarification - kept as a list (a field boundary is never confused with
  a space, and the number of clarifications counts); the market flags (neg_risk,
  neg_risk_augmented, is_other, is_placeholder, protocol_version) and the flags of its event
  (in the catalog or not, neg_risk, neg_risk_augmented, cumulative_markets);
* per member, its value vector, slot by slot in field order: a number as (unit, dense rank among
  every number of that unit across ALL members, dense rank among every number of ANY unit on one
  scale - cents and percent / bps as fractions of their base, ``CROSS_UNIT_SCALE``, so "60¢" vs
  "$0.50", "$95,000" vs a bare "100,000" and "45%" vs "0.5" keep their order - sign, integer /
  half / other fraction, the exact value when it is small - ``|v| <= EXACT_ABS_MAX``, an
  ordinal, or 50 / 100 percent - or when the members are not all one template (see below), and,
  for a year-like integer, its rank among all years); a date as (dense rank among all dates, rank of
  its year) - a date without a year gets one from ``slots.infer_year`` against the market's end
  date, and a number right after a date across a range sign ("Nov 12-14") is a date of that month;
  a date or time without a usable value, and every time of day, as its literal text (equality of
  text only, never an order); then the end date and the creation time as (date rank, rank among
  every end / creation instant, year rank), or "none";
* the members in canonical order - sorted by (member_sig, value vector, condition id) - so the
  input order and the aliases never matter; each member's event as the index of its event's
  first appearance in that order; with ``event_markets``, per event its catalog market count and
  the sorted signatures (skeleton fields, flags, closed) of its markets that are not members;
* the constraints with every alias replaced by its canonical position (P1..Pk), in canonical DSL
  text (``to_text(parse_constraint)``), sorted; and the relationship kind.

The ranks are computed over the whole relationship, so every pairwise order and equality between
any two values of one kind - inside one member's text or across members, end dates and creation
times included - is part of the key, while the values themselves are not (except the small ones,
whose meaning can depend on the value itself: "Top 1" is a win, "1+ goals" is any goal, a whole
spread can push and a half one cannot). Order is enough only when every member is the same text
up to its values (one ``member_sig``: a ladder of one quantity at several thresholds or
deadlines). When the members differ in wording, their numbers may measure different quantities
that are tied by arithmetic rather than order - "Alice wins more than 60%" and "Bob wins more
than 45%" cannot both hold (vote shares sum to at most 100) while "Alice > 60%" and "Bob > 30%"
can, with the same order - so then every number that is not year-like keeps its exact value
(``exact_values`` in the key). Residual risk: a value whose meaning depends on its magnitude
beyond that (a threshold that is "certain" only above some level the text does not state) shares
a key with a smaller one in a one-template relationship; the audit sample is the backstop.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Iterable, Mapping, Sequence
from datetime import UTC, datetime
from typing import Any

from apab.discovery.slots import DATE, NUMBER, TIME, Slot, find_slots, infer_year, skeleton
from apab.logic.dsl import DSLError, parse_constraint, strip_comment, to_text
from apab.models import Event, Market, Relationship

TEMPLATE_FORMAT = 2  # part of every key: a change of what goes into the key changes every key
KEY_PREFIX = "tpl2-"  # format 1 ("tpl1-") ranked numbers per unit only (60¢ and $0.50 got different keys)
EXACT_ABS_MAX = 10.0  # numbers with |value| <= this keep their exact value in the key
EXACT_PERCENTS = (50.0, 100.0)  # percentages whose exact value is kept (majority, all)
YEAR_RANGE = (1900, 2199)  # an integer number without unit in this range is also ranked as a year
# Numbers of these units are put on one scale for the cross-unit rank (60¢ = $0.60, 50% = 0.5).
CROSS_UNIT_SCALE = {"c": 0.01, "%": 0.01, "bps": 0.0001}
# A number right after a date across one of these is the day of a range end ("Nov 12-14").
_RANGE_SEP = re.compile(r"\s*(?:-|–|—|to|through|thru|until|till|and)\s*", re.IGNORECASE)
_IDENT_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")

# kv counters of verdict reuse (``bump_counter`` / ``template_counters``)
COUNTER_KV = "discovery.templates."
COUNTERS = ("reused", "audited", "agreed", "disagreed")


# --------------------------------------------------------------------------------------
# Member signature
# --------------------------------------------------------------------------------------


def comparison_fields(m: Market, event: Event | None) -> list[str]:
    """The texts of a member that go into its template: question, rules, resolution source,
    group item title, the market's copy of the event title, the event's title and description
    (empty without the event) and every clarification, in that order."""
    return [m.question, m.description, m.resolution_source, m.group_item_title, m.event_title,
            event.title if event is not None else "", event.description if event is not None else "",
            *m.clarifications]


def _flags(m: Market, event: Event | None) -> list[Any]:
    ev = [event is not None, *(bool(getattr(event, f, False)) for f in ("neg_risk", "neg_risk_augmented",
                                                                         "cumulative_markets"))]
    return [m.neg_risk, m.neg_risk_augmented, m.is_other, m.is_placeholder, m.protocol_version, ev]


def _sha1(payload: Any) -> str:
    return hashlib.sha1(json.dumps(payload, sort_keys=True, ensure_ascii=False,
                                   separators=(",", ":")).encode()).hexdigest()


def member_sig(m: Market, event: Event | None) -> str:
    """sha1 of the member's skeleton fields (``comparison_fields`` through ``slots.skeleton``,
    one per field) and its market and event flags."""
    return _sha1({"fields": [skeleton(f) for f in comparison_fields(m, event)], "flags": _flags(m, event)})


# --------------------------------------------------------------------------------------
# Values
# --------------------------------------------------------------------------------------


def _frac_class(v: float) -> str:
    if float(v).is_integer():
        return "int"
    return "half" if float(abs(v) * 2).is_integer() else "frac"


def _exact(s: Slot) -> float | None:
    v = float(s.value or 0.0)
    if abs(v) <= EXACT_ABS_MAX or s.unit == "ord" or (s.unit == "%" and v in EXACT_PERCENTS):
        return v
    return None


def _year_like(s: Slot) -> int | None:
    v = s.value
    if s.unit == "" and v is not None and float(v).is_integer() and YEAR_RANGE[0] <= v <= YEAR_RANGE[1]:
        return int(v)
    return None


def _instant(value: str | None) -> datetime | None:
    if not value or not isinstance(value, str):
        return None
    try:
        dt = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    except ValueError:
        return None
    return (dt if dt.tzinfo else dt.replace(tzinfo=UTC)).astimezone(UTC)


def _range_day(prev: Slot | None, s: Slot, text: str) -> Slot | None:
    """``s`` (a number) as the date it means when it ends a range that starts with the date
    ``prev`` ("Nov 12-14": Nov 14 of the same month and year), else None."""
    if (prev is None or prev.kind != DATE or prev.month is None or prev.day is None or s.unit != ""
            or s.value is None or not float(s.value).is_integer() or not 1 <= s.value <= 31
            or not _RANGE_SEP.fullmatch(text[prev.end:s.start])):
        return None
    day = int(s.value)
    if day <= prev.day:
        return None  # "Nov 28 - 2" is not a day of November: stays a number
    return Slot(DATE, s.start, s.end, s.raw, None, year=prev.year, month=prev.month, day=day)


def _date_ordinal(s: Slot) -> int | None:
    if s.year is None or s.month is None or s.day is None:
        return None
    try:
        return datetime(s.year, s.month, s.day).toordinal()
    except ValueError:
        return None


def _member_items(m: Market, event: Event | None) -> list[tuple[Any, ...]]:
    """The member's raw value items in field / slot order (before ranking)."""
    items: list[tuple[Any, ...]] = []
    for text in comparison_fields(m, event):
        prev: Slot | None = None
        for s in find_slots(text or ""):
            if s.kind == DATE:
                s = infer_year(s, m.end_date)
                ordinal = _date_ordinal(s)
                items.append(("d", ordinal, s.year) if ordinal is not None else ("l", DATE, " ".join(s.raw.split())))
            elif s.kind == TIME:
                items.append(("l", TIME, " ".join(s.raw.split())))
            elif s.kind == NUMBER:
                as_date = _range_day(prev, s, text)
                ordinal = _date_ordinal(as_date) if as_date is not None else None
                if ordinal is not None and as_date is not None:
                    items.append(("d", ordinal, as_date.year))
                else:
                    items.append(("n", s.unit, float(s.value or 0.0), _exact(s), _year_like(s)))
            prev = s if s.kind == DATE and s.month is not None and s.day is not None else None
    for label, value in (("end", m.end_date), ("created", m.created_at)):
        dt = _instant(value)
        items.append((label, dt.date().toordinal(), dt.timestamp(), dt.year) if dt is not None else (label, None))
    return items


def _dense(values: Iterable[Any]) -> dict[Any, int]:
    return {v: i for i, v in enumerate(sorted(set(values)))}


def _scaled(unit: str, v: float) -> float:
    return v * CROSS_UNIT_SCALE.get(unit, 1.0)


def _ranked(items_by_member: Sequence[list[tuple[Any, ...]]], *, exact_values: bool = False
            ) -> list[list[list[Any]]]:
    """Every member's value vector with the values replaced by their dense ranks (see the
    module docstring); ``exact_values``: every number that is not year-like keeps its value."""
    numbers: dict[str, list[float]] = {}
    scaled: list[float] = []
    dates: list[int] = []
    instants: list[float] = []
    years: list[int] = []
    for items in items_by_member:
        for it in items:
            if it[0] == "n":
                numbers.setdefault(it[1], []).append(it[2])
                scaled.append(_scaled(it[1], it[2]))
                if it[4] is not None:
                    years.append(it[4])
            elif it[0] == "d":
                dates.append(it[1])
                if it[2] is not None:
                    years.append(it[2])
            elif it[0] in ("end", "created") and it[1] is not None:
                dates.append(it[1])
                instants.append(it[2])
                years.append(it[3])
    num_rank = {unit: _dense(vs) for unit, vs in numbers.items()}
    cross_rank = _dense(scaled)
    date_rank, instant_rank, year_rank = _dense(dates), _dense(instants), _dense(years)
    out: list[list[list[Any]]] = []
    for items in items_by_member:
        vec: list[list[Any]] = []
        for it in items:
            if it[0] == "n":
                _, unit, v, exact, year = it
                if exact is None and exact_values and year is None:
                    exact = v
                vec.append(["n", unit, num_rank[unit][v], cross_rank[_scaled(unit, v)], (v > 0) - (v < 0),
                            _frac_class(v), exact, year_rank[year] if year is not None else None])
            elif it[0] == "d":
                vec.append(["d", date_rank[it[1]], year_rank[it[2]] if it[2] is not None else None])
            elif it[0] == "l":
                vec.append(["l", it[1], it[2]])
            elif it[1] is None:
                vec.append([it[0], None])
            else:
                vec.append([it[0], date_rank[it[1]], instant_rank[it[2]], year_rank[it[3]]])
        out.append(vec)
    return out


# --------------------------------------------------------------------------------------
# Key
# --------------------------------------------------------------------------------------


def _canonical_constraints(constraints: Sequence[str], names: Mapping[str, str]) -> list[str]:
    out: list[str] = []
    for c in constraints:
        if not strip_comment(c):
            continue  # a comment-only line constrains nothing
        try:
            text = to_text(parse_constraint(c))
        except DSLError:
            text = "unparseable: " + " ".join(c.split())
        out.append(_IDENT_RE.sub(lambda mo: names.get(mo.group(), mo.group()), text))
    return sorted(out)


def _other_sig(m: Market, event: Event | None) -> str:
    return _sha1([member_sig(m, event), m.closed])


def template_key(rel: Relationship, markets: Mapping[str, Market], events: Mapping[str, Event], *,
                 event_markets: Mapping[str, Sequence[Market]] | None = None) -> str:
    """The verdict-template key of ``rel`` (see the module docstring): ``KEY_PREFIX`` + a sha1.

    ``markets``: condition id -> Market (every member must be there, else ValueError); ``events``:
    event id -> Event (a member whose event is missing is keyed as one without catalog event -
    a different key than with it); ``event_markets``: event id -> every catalog market of the
    event, as the verifier is shown them (``pipeline`` always passes them; a key computed without
    them never equals one computed with them). Deterministic; independent of the order of
    ``rel.markets`` and of the aliases."""
    members: list[tuple[str, str, Market, Event | None]] = []  # (alias, sig, market, event)
    for rm in rel.markets:
        m = markets.get(rm.condition_id)
        if m is None:
            raise ValueError(f"template_key: member {rm.alias} ({rm.condition_id or 'no id'}) is not in the markets")
        ev = events.get(m.event_id)
        members.append((rm.alias, member_sig(m, ev), m, ev))
    exact_values = len({sig for _, sig, _, _ in members}) > 1  # wording differs: order is not enough
    vectors = _ranked([_member_items(m, ev) for _, _, m, ev in members], exact_values=exact_values)
    order = sorted(range(len(members)), key=lambda i: (members[i][1], json.dumps(vectors[i]),
                                                       members[i][2].condition_id))
    names = {members[i][0]: f"P{pos}" for pos, i in enumerate(order, start=1)}
    event_index: dict[str, int] = {}
    canon: list[dict[str, Any]] = []
    for i in order:
        _, sig, m, _ = members[i]
        event_index.setdefault(m.event_id, len(event_index))
        canon.append({"sig": sig, "values": vectors[i], "event": event_index[m.event_id]})
    event_info: list[Any] = []
    member_ids = {m.condition_id for _, _, m, _ in members}
    for event_id in event_index:  # first-appearance order
        ev = events.get(event_id)
        info: dict[str, Any] = {"listed": len(ev.market_condition_ids) if ev is not None else None}
        if event_markets is not None:
            others = [x for x in event_markets.get(event_id, ()) if x.condition_id not in member_ids]
            info["others"] = sorted(_other_sig(x, ev) for x in others)
        event_info.append(info)
    payload = {"format": TEMPLATE_FORMAT, "kind": str(rel.kind), "members": canon, "events": event_info,
               "event_markets": event_markets is not None, "exact_values": exact_values,
               "constraints": _canonical_constraints(rel.constraints, names)}
    return KEY_PREFIX + _sha1(payload)


def audit_selected(rel_id: str, key: str, share: float) -> bool:
    """Whether the reuse of template ``key`` for relationship ``rel_id`` is audited (verified for
    real and compared): ``int(sha1(rel_id + key)[:8], 16) / 2**32 < share``. Deterministic, so
    the same relationship is always audited or never for one key and share."""
    if share <= 0:
        return False
    return int(hashlib.sha1((rel_id + key).encode()).hexdigest()[:8], 16) / 2**32 < share


# --------------------------------------------------------------------------------------
# Counters
# --------------------------------------------------------------------------------------


def bump_counter(db: Any, name: str, by: int = 1) -> None:
    """Add ``by`` to the kv counter ``COUNTER_KV + name`` (one of ``COUNTERS``). Informational:
    two processes bumping at once can lose an increment."""
    if name not in COUNTERS:
        raise ValueError(f"unknown template counter {name!r}")
    key = COUNTER_KV + name
    try:
        current = int(db.get_kv(key) or 0)
    except ValueError:
        current = 0
    db.set_kv(key, str(current + by))


def template_counters(db: Any) -> dict[str, int]:
    """{name: value} of every counter in ``COUNTERS`` (0 when never bumped or unreadable)."""
    out: dict[str, int] = {}
    for name in COUNTERS:
        try:
            out[name] = int(db.get_kv(COUNTER_KV + name) or 0)
        except ValueError:
            out[name] = 0
    return out
