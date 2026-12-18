"""Deterministic grouping of catalog markets into candidate groups for LLM analysis.

Three sources of groups:

* **intra-event**: every open non-negRisk event with >= 2 tradeable markets (negRisk events
  already get a mechanical partition, see ``apab.discovery.negrisk``). Events whose markets are
  cumulative (nested thresholds / "by date" ladders) come first - they almost always contain
  implications. Off with ``discovery.intra_event_groups = false`` (the likely_x4 profile: the
  benchmarked protocol asked pair groups only).
* **cross-event**: a small TF-IDF model (pure stdlib) over each event's title and market
  questions. For every event with at least ``min_event_liquidity_usd`` of liquidity (default 0:
  every event, small ones included - small markets are where opportunities are expected), the
  most similar other events above ``similarity_threshold`` form a group of at most
  ``max_events_per_group`` events (``discovery.cross_event_groups``, default off since the title
  screen).
* **screened pairs**: every pair of events the title screen flagged (``apab.discovery.screen``;
  the stored ``screen_pairs`` of ``discovery.screen_min_strength`` or above) is a group of the
  two events' markets (``discovery.title_screen``, default on); a pair with more markets than one
  group may hold becomes several groups (``pair_parts``; ``discovery.screen_split_pairs``). Pair groups are always bulk tier
  (two cheap proposer runs found more valid cross-event constraints than one run of the top
  proposer: ``benchmarks/coverage/README.md``) and do not take top-tier places from the others. The screen reads every event's title against every
  other event that shares words with it, so it reaches the related events the "most similar
  events" rule leaves out (about half of them: ``benchmarks/coverage/README.md``).

Only tradeable markets of open events take part. With ``discovery.skip_taker_delayed`` (default
on) markets that delay taker orders (``Market.taker_delay_ms > 0``, sports) are left out too:
APAB never trades them, so no LLM call is spent on them. They are dropped before any group is
built (intra and cross, TF-IDF documents included); an event left without markets disappears and
a group left with fewer than 2 markets is not formed. A group that lost delayed members has a new
key, so it is analysed once more when the setting is first turned on (accepted: it happens once).

Each group has a stable ``key`` derived from its member condition ids *and* a hash of their
rules text (question, rules, resolution source, end date, the event description and any
clarifications Polymarket published), so a rules change produces a new key and the group is
analysed again. Groups whose key ``db.was_seen()`` are skipped. Membership and keys never
depend on prices (a price move must not make a seen group look new). Output order is fully
deterministic.

Tiers (``tiered_candidate_groups``): the ``discovery.top_groups`` best-ranked groups of the whole
current catalog, seen or not, are the "top" tier (analysed by ``discovery.proposer_model``);
every other group is "bulk" (``discovery.bulk_proposer_model``).
"""

from __future__ import annotations

import hashlib
import logging
import math
import re
import sys
from collections import Counter
from collections.abc import Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from apab.config import Settings
from apab.models import Event, Market
from apab.storage.db import Database

log = logging.getLogger(__name__)

DEFAULT_SIMILARITY_THRESHOLD = 0.3
DEFAULT_MAX_MARKETS_PER_GROUP = 40
CUMULATIVE_BONUS = 10.0  # cumulative-market events sort ahead of everything else
INTRA_BONUS = 1.0
PAIR_BONUS = 2.0  # "likely" screened pairs sort behind cumulative-market events and ahead of the other groups
POSSIBLE_PAIR_BONUS = 1.5  # "possible" ones behind the likely ones
PAIR_SMALL_SIDE = 20  # an event up to this size goes whole into every part of a split pair (pair_parts)
KIND_INTRA = "intra_event"
KIND_CROSS = "cross_event"
KIND_PAIR = "screened_pair"
DATE_HALF_LIFE_DAYS = 30.0
MAX_DF_FRACTION = 0.5  # terms in more than half of the documents carry no signal
TIER_TOP = "top"  # one of the discovery.top_groups best-ranked groups: proposed by proposer_model
TIER_BULK = "bulk"  # any other group: proposed by bulk_proposer_model

_TOKEN_RE = re.compile(r"[a-z0-9]+")
_STOPWORDS_TEXT = """
    a about above after again against all am an and any are as at be been before being below between both but
    by can could did do does doing down during each few for from further had has have having he her here hers
    him his how i if in into is it its itself just me more most my no nor not now of off on once only or other
    our out over own same she should so some such than that the their them then there these they this those
    through to too under until up very was we were what when where which while who whom why will with would
    you your yes market markets resolve resolves resolved resolution question event
"""
STOPWORDS = frozenset(_STOPWORDS_TEXT.split())


@dataclass
class CandidateGroup:
    """A set of markets the LLM proposer should look at together."""

    key: str  # stable hash of member condition ids + their rules text (incl. event descriptions)
    event_ids: list[str]
    condition_ids: list[str]
    score: float
    reason: str
    kind: str = KIND_INTRA  # KIND_INTRA | KIND_CROSS | KIND_PAIR
    similarity: float = 0.0
    details: dict[str, float] = field(default_factory=dict)
    rank: int = 0  # 1-based place among all current groups, seen or not (0: not ranked)
    tier_rank: int = 0  # 1-based place among the groups that are not screened pairs (0: a pair / not ranked)
    tier: str = ""  # TIER_TOP | TIER_BULK, set by tiered_candidate_groups ("" otherwise)


# --------------------------------------------------------------------------------------
# Keys
# --------------------------------------------------------------------------------------


def _normalized(text: str | None) -> str:
    return " ".join((text or "").split())


def _normalized_date(value: str | None) -> str:
    """ISO date in one canonical UTC form (formatting-only differences do not count as changes)."""
    dt = _parse_date(value)
    try:
        return dt.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ") if dt is not None else _normalized(value)
    except (OverflowError, ValueError):  # a date at the edge of the representable range
        return _normalized(value)


def rules_text(m: Market, event_description: str = "") -> str:
    """The text whose change invalidates earlier analysis of a market: its question, rules text,
    resolution source and end date, plus its event's description (where negRisk / augmented
    events keep event-level rules), plus - only when it has any - the clarifications Polymarket
    published for it (``Market.clarifications``), so the text of a market without clarifications
    is what it was before they were part of it. Whitespace and date formatting are normalised."""
    parts = [_normalized(m.question), _normalized(m.description), _normalized(m.resolution_source),
             _normalized_date(m.end_date), _normalized(event_description)]
    parts += [c for c in map(_normalized, m.clarifications) if c]  # never contains "\x1f": it is whitespace
    return "\x1f".join(parts)


def rules_fingerprint(m: Market, event_description: str = "") -> str:
    """sha1 of ``rules_text``: identifies the rules a relationship was verified against."""
    return hashlib.sha1(rules_text(m, event_description).encode()).hexdigest()


def group_key(markets: Iterable[Market], events: Mapping[str, Event] | None = None) -> str:
    """sha1 over the sorted condition ids plus a sha1 of their rules text (``events``: event id ->
    Event, for the event descriptions)."""
    events = events or {}
    ordered = sorted(markets, key=lambda m: m.condition_id)
    rules = hashlib.sha1("\x1e".join(rules_text(m, _event_description(events, m)) for m in ordered)
                         .encode()).hexdigest()
    payload = ",".join(m.condition_id for m in ordered) + "|" + rules
    return hashlib.sha1(payload.encode()).hexdigest()


def _event_description(events: Mapping[str, Event], m: Market) -> str:
    ev = events.get(m.event_id)
    return ev.description if ev is not None else ""


# --------------------------------------------------------------------------------------
# TF-IDF
# --------------------------------------------------------------------------------------


def tokenize(text: str) -> list[str]:
    """Lower-case alphanumeric tokens without stopwords and single letters."""
    return [t for t in _TOKEN_RE.findall(text.lower()) if t not in STOPWORDS and (len(t) > 1 or t.isdigit())]


def event_document(event: Event, markets: Sequence[Market]) -> list[str]:
    """Tokens describing an event: its title plus every market question / item title."""
    parts = [event.title] + [m.question for m in markets] + [m.group_item_title for m in markets]
    return tokenize(" ".join(parts))


def tfidf_vectors(docs: Mapping[str, Sequence[str]]) -> dict[str, dict[str, float]]:
    """L2-normalised sublinear TF-IDF vectors (sparse dicts) for ``docs``."""
    n = len(docs)
    df: Counter[str] = Counter()
    for toks in docs.values():
        df.update(set(toks))
    max_df = max(1, int(n * MAX_DF_FRACTION)) if n >= 4 else n
    vectors: dict[str, dict[str, float]] = {}
    for doc_id, toks in docs.items():
        vec: dict[str, float] = {}
        for term, count in Counter(toks).items():
            if df[term] > max_df:
                continue
            idf = math.log((1 + n) / (1 + df[term])) + 1.0
            vec[term] = (1.0 + math.log(count)) * idf
        norm = math.sqrt(sum(v * v for v in vec.values()))
        vectors[doc_id] = {t: v / norm for t, v in vec.items()} if norm > 0 else {}
    return vectors


def inverted_index(vectors: Mapping[str, Mapping[str, float]]) -> dict[str, list[tuple[str, float]]]:
    """term -> [(doc id, weight)] for fast sparse dot products."""
    index: dict[str, list[tuple[str, float]]] = {}
    for doc_id, vec in vectors.items():
        for term, w in vec.items():
            index.setdefault(term, []).append((doc_id, w))
    return index


def cosine_neighbours(
    vectors: Mapping[str, Mapping[str, float]],
    anchor: str,
    index: Mapping[str, Sequence[tuple[str, float]]] | None = None,
) -> dict[str, float]:
    """Cosine similarity of ``anchor`` to every other document sharing at least one term."""
    index = index if index is not None else inverted_index(vectors)
    sims: dict[str, float] = {}
    for term, w in vectors[anchor].items():
        for doc_id, w2 in index.get(term, ()):
            if doc_id != anchor:
                sims[doc_id] = sims.get(doc_id, 0.0) + w * w2
    return {d: s for d, s in sims.items() if s > 0}


# --------------------------------------------------------------------------------------
# Scoring
# --------------------------------------------------------------------------------------


def _parse_date(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return dt if dt.tzinfo else dt.replace(tzinfo=UTC)


def _date_score(end_dates: Iterable[str | None], now: datetime) -> float:
    """1.0 for groups ending now, decaying with the days until the earliest end date."""
    dates = [d for d in (_parse_date(x) for x in end_dates) if d is not None]
    if not dates:
        return 0.0
    days = max(0.0, (min(dates) - now).total_seconds() / 86400.0)
    return 1.0 / (1.0 + days / DATE_HALF_LIFE_DAYS)


def _liquidity_score(liquidity: float) -> float:
    return math.log10(1.0 + max(0.0, liquidity)) / 7.0  # ~1.0 at $10M


_FAR_FUTURE = datetime.max.replace(tzinfo=UTC)


def _creation_rank(m: Market) -> int:
    """Gamma's numeric market id (assigned in creation order); markets without one sort last."""
    try:
        return int(m.market_id)
    except (TypeError, ValueError):
        return sys.maxsize


def _stable_order(m: Market) -> tuple[datetime, int, str]:
    """Price-independent order used to cap a group: soonest end date, then creation order, then
    condition id."""
    return (_parse_date(m.end_date) or _FAR_FUTURE, _creation_rank(m), m.condition_id)


def _cap_markets(per_event: Sequence[Sequence[Market]], max_markets: int) -> list[Market]:
    """Take markets from each event fairly, up to ``max_markets`` in total, in a price-independent
    order (``_stable_order``). Prices must not decide membership: a price move would change the
    group key, so an analysed group would look new and be analysed again every run."""
    if not per_event:
        return []
    quota = max(2, max_markets // len(per_event))
    out: list[Market] = []
    for ms in per_event:
        out.extend(sorted(ms, key=_stable_order)[:quota])
    return out[:max_markets] if len(out) > max_markets else out


@dataclass
class EventInfo:
    """An open event and its candidate markets."""

    event: Event
    markets: list[Market]  # candidate markets (candidate_market), sorted by condition id


_EventInfo = EventInfo


def candidate_market(m: Market, settings: Settings) -> bool:
    """Whether market ``m`` may be a member of a candidate group: tradeable, and - with
    ``discovery.skip_taker_delayed`` - not delaying taker orders (``taker_delay_ms > 0``)."""
    return m.tradeable and not (settings.discovery.skip_taker_delayed and m.taker_delay_ms > 0)


def load_events(db: Database, settings: Settings) -> dict[str, EventInfo]:
    """Open events with their candidate markets (``candidate_market``), events without any left
    out: the events candidate groups are built from and the title screen reads."""
    out: dict[str, EventInfo] = {}
    for e in db.list_events(active_only=False):
        if e.closed:
            continue
        ms = sorted((m for m in db.markets_for_event(e.event_id) if candidate_market(m, settings)),
                    key=lambda m: m.condition_id)
        if ms:
            out[e.event_id] = EventInfo(e, ms)
    return out


_load_events = load_events


def _intra_groups(infos: Mapping[str, EventInfo], now: datetime, max_markets: int) -> list[CandidateGroup]:
    groups: list[CandidateGroup] = []
    for eid in sorted(infos):
        info = infos[eid]
        if info.event.neg_risk or len(info.markets) < 2:
            continue
        markets = _cap_markets([info.markets], max_markets)
        liq = _liquidity_score(info.event.liquidity)
        date = _date_score([m.end_date or info.event.end_date for m in markets], now)
        bonus = CUMULATIVE_BONUS if info.event.cumulative_markets else INTRA_BONUS
        reason = "cumulative markets (nested thresholds/dates)" if info.event.cumulative_markets else (
            "markets within one non-negRisk event")
        groups.append(CandidateGroup(
            key=group_key(markets, {eid: info.event}), event_ids=[eid],
            condition_ids=[m.condition_id for m in markets],
            score=bonus + liq + date, reason=f"{reason}: {info.event.title}", kind=KIND_INTRA,
            similarity=1.0, details={"liquidity": liq, "date": date, "bonus": bonus},
        ))
    return groups


def _cross_groups(
    infos: Mapping[str, EventInfo], settings: Settings, now: datetime, threshold: float, max_markets: int
) -> list[CandidateGroup]:
    d = settings.discovery
    docs = {eid: event_document(info.event, info.markets) for eid, info in sorted(infos.items())}
    vectors = tfidf_vectors(docs)
    index = inverted_index(vectors)
    max_events = max(2, d.max_events_per_group)
    groups: dict[str, CandidateGroup] = {}
    for anchor in sorted(infos):
        if infos[anchor].event.liquidity < d.min_event_liquidity_usd or not vectors.get(anchor):
            continue
        sims = cosine_neighbours(vectors, anchor, index)
        near = sorted(((s, e) for e, s in sims.items() if s >= threshold), key=lambda x: (-x[0], x[1]))
        near = near[: max_events - 1]
        if not near:
            continue
        event_ids = [anchor] + [e for _, e in near]
        markets = _cap_markets([infos[e].markets for e in event_ids], max_markets)
        if len(markets) < 2:
            continue
        sim = sum(s for s, _ in near) / len(near)
        liq = _liquidity_score(sum(infos[e].event.liquidity for e in event_ids))
        date = _date_score([m.end_date or infos[m.event_id].event.end_date for m in markets], now)
        group = CandidateGroup(
            key=group_key(markets, {e: infos[e].event for e in event_ids}), event_ids=event_ids,
            condition_ids=[m.condition_id for m in markets],
            score=sim + liq + date,
            reason=f"similar events (cosine {sim:.2f}): " + " | ".join(infos[e].event.title for e in event_ids),
            kind=KIND_CROSS, similarity=sim, details={"liquidity": liq, "date": date, "similarity": sim},
        )
        prev = groups.get(group.key)
        if prev is None or group.score > prev.score:
            groups[group.key] = group
    return list(groups.values())


def market_name(m: Market) -> str:
    """What a market is called inside its event (its group item title, else its question), in
    lower case with punctuation dropped: the name two lists of the same entities share."""
    return " ".join(_TOKEN_RE.findall((m.group_item_title or m.question or "").lower()))


def _shared_cap(a: Sequence[Market], b: Sequence[Market], max_markets: int) -> list[Market]:
    """The first markets of two events (``_stable_order``) under one shared cap: each event keeps
    at least half of ``max_markets``, and whatever the shorter one leaves free goes to the other."""
    half = max_markets // 2
    qa = len(a) if len(a) <= half else max(half, max_markets - len(b))
    qb = len(b) if len(b) <= half else max(half, max_markets - len(a))
    return [*a[:qa], *b[:qb]]


def pair_parts(
    a: Sequence[Market], b: Sequence[Market], max_markets: int, *, small_side: int = PAIR_SMALL_SIDE
) -> list[list[Market]]:
    """The market sets a screened pair of events is shown in, each at most ``max_markets`` long.

    * Both events fit: one part with every market.
    * One event has at most ``small_side`` markets: it goes whole into every part, next to
      consecutive slices of the other, so every market of one meets every market of the other.
    * Otherwise (two long lists, usually the same entities under two questions): markets are matched
      by name (``market_name``). A name found in both events keeps all its markets in one part;
      names are packed in a price-independent order (``_stable_order`` of a name's first market).
      Markets whose name is in one event only are sliced in that same order, slice i of one event
      next to slice i of the other; a slice with no counterpart is dropped (a part holding one
      event's markets alone cannot show a cross-event relationship).

    Membership never depends on prices (see ``_cap_markets``)."""
    ma, mb = sorted(a, key=_stable_order), sorted(b, key=_stable_order)
    if not ma or not mb:
        return []
    if len(ma) + len(mb) <= max_markets:
        return [[*ma, *mb]]
    half = max(1, max_markets // 2)
    small, large = (ma, mb) if len(ma) <= len(mb) else (mb, ma)
    if len(small) <= min(small_side, max_markets - 1):
        step = max_markets - len(small)
        slices = [large[i:i + step] for i in range(0, len(large), step)]
        return [[*small, *sl] if small is ma else [*sl, *small] for sl in slices]
    names_a: dict[str, list[Market]] = {}
    names_b: dict[str, list[Market]] = {}
    for by, ms in ((names_a, ma), (names_b, mb)):
        for m in ms:
            by.setdefault(market_name(m), []).append(m)
    shared = sorted((n for n in names_a if n and n in names_b),
                    key=lambda n: min(_stable_order(names_a[n][0]), _stable_order(names_b[n][0])))
    parts: list[list[Market]] = []
    cur_a: list[Market] = []
    cur_b: list[Market] = []
    for n in shared:
        xa, xb = names_a[n][:half], names_b[n][:half]
        if cur_a and len(cur_a) + len(cur_b) + len(xa) + len(xb) > max_markets:
            parts.append([*cur_a, *cur_b])
            cur_a, cur_b = [], []
        cur_a, cur_b = cur_a + xa, cur_b + xb
    if cur_a:
        parts.append([*cur_a, *cur_b])
    matched = set(shared)
    rest_a = [m for m in ma if market_name(m) not in matched]
    rest_b = [m for m in mb if market_name(m) not in matched]
    for i in range(0, min(len(rest_a), len(rest_b)), half):
        parts.append([*rest_a[i:i + half], *rest_b[i:i + half]])
    return parts or [_shared_cap(ma, mb, max_markets)]


def _pair_groups(
    infos: Mapping[str, EventInfo], pairs: Iterable[Mapping[str, object]], now: datetime, max_markets: int,
    *, split: bool = True,
) -> list[CandidateGroup]:
    """The groups of each screened pair (rows of ``Database.screen_pairs``) whose two events are
    both open: one group with the markets of both when they fit in ``max_markets``, otherwise one
    group per part of ``pair_parts`` (``split``) or a single group cut by ``_shared_cap``."""
    groups: list[CandidateGroup] = []
    for row in pairs:
        a, b = str(row["event_a"]), str(row["event_b"])
        if a not in infos or b not in infos or a == b:
            continue
        ma, mb = infos[a].markets, infos[b].markets
        if split:
            parts = pair_parts(ma, mb, max_markets)
        else:
            parts = [_shared_cap(sorted(ma, key=_stable_order), sorted(mb, key=_stable_order), max_markets)]
        strength = "likely" if row.get("strength", "likely") == "likely" else "possible"
        bonus = PAIR_BONUS if strength == "likely" else POSSIBLE_PAIR_BONUS
        liq = _liquidity_score(infos[a].event.liquidity + infos[b].event.liquidity)
        relation = " ".join(str(row.get("relation") or "").split())
        for n, markets in enumerate(parts, 1):
            if len(markets) < 2:
                continue
            date = _date_score([m.end_date or infos[m.event_id].event.end_date for m in markets], now)
            part = f", part {n} of {len(parts)}" if len(parts) > 1 else ""
            groups.append(CandidateGroup(
                key=group_key(markets, {a: infos[a].event, b: infos[b].event}), event_ids=[a, b],
                condition_ids=[m.condition_id for m in markets], score=bonus + liq + date,
                reason=(f"title screen ({relation or 'related events'}{part}): "
                        f"{infos[a].event.title} | {infos[b].event.title}"),
                kind=KIND_PAIR, similarity=1.0,
                details={"liquidity": liq, "date": date, "bonus": bonus, "part": n, "parts": len(parts),
                         "strength": strength},
            ))
    return groups


def candidate_groups(
    db: Database,
    settings: Settings,
    *,
    limit: int,
    now: datetime | None = None,
    similarity_threshold: float = DEFAULT_SIMILARITY_THRESHOLD,
    max_markets_per_group: int = DEFAULT_MAX_MARKETS_PER_GROUP,
    include_seen: bool = False,
) -> list[CandidateGroup]:
    """The ``limit`` best unseen candidate groups, best first (deterministic).

    Ranking: cumulative-market events first, then screened pairs, then by score = similarity
    (1.0 for intra-event) + liquidity (log scale) + nearness of the earliest end date. Ties break
    on the key.
    """
    if limit <= 0:
        return []
    ranked = ranked_candidate_groups(db, settings, now=now, similarity_threshold=similarity_threshold,
                                     max_markets_per_group=max_markets_per_group)
    out: list[CandidateGroup] = []
    for g in ranked:
        if not include_seen and db.was_seen(g.key):
            continue
        out.append(g)
        if len(out) >= limit:
            break
    log.info("candidate groups: %d built, %d returned", len(ranked), len(out))
    return out


def ranked_candidate_groups(
    db: Database,
    settings: Settings,
    *,
    now: datetime | None = None,
    similarity_threshold: float = DEFAULT_SIMILARITY_THRESHOLD,
    max_markets_per_group: int = DEFAULT_MAX_MARKETS_PER_GROUP,
) -> list[CandidateGroup]:
    """Every current candidate group, seen or not, best first (the ``candidate_groups`` ranking),
    each with its 1-based ``rank``."""
    now = now or datetime.now(UTC)
    infos = load_events(db, settings)
    groups = _intra_groups(infos, now, max_markets_per_group) if settings.discovery.intra_event_groups else []
    if settings.discovery.cross_event_groups:
        groups += _cross_groups(infos, settings, now, similarity_threshold, max_markets_per_group)
    if settings.discovery.title_screen:
        strength = None if settings.discovery.screen_min_strength == "possible" else "likely"
        groups += _pair_groups(infos, db.screen_pairs(strength), now, max_markets_per_group,
                               split=settings.discovery.screen_split_pairs)
    unique: dict[str, CandidateGroup] = {}
    for g in groups:
        if g.key not in unique or g.score > unique[g.key].score:
            unique[g.key] = g
    ranked = sorted(unique.values(), key=lambda g: (-round(g.score, 12), g.key))
    others = 0
    for i, g in enumerate(ranked, 1):
        g.rank = i
        if g.kind != KIND_PAIR:
            others += 1
            g.tier_rank = others
    return ranked


def pair_strength(group: CandidateGroup) -> str | None:
    """"likely" / "possible": the screen's strength of a screened pair's group; None for any other kind."""
    if group.kind != KIND_PAIR:
        return None
    strength = group.details.get("strength")
    if strength in ("likely", "possible"):
        return str(strength)
    return "likely" if group.details.get("bonus", 0) >= PAIR_BONUS else "possible"


def tier_of(group: CandidateGroup, top_groups: int) -> str:
    """TIER_TOP for one of the ``top_groups`` best-ranked groups that are not screened pairs,
    TIER_BULK otherwise (a screened pair always)."""
    if group.kind == KIND_PAIR:
        return TIER_BULK
    return TIER_TOP if 0 < (group.tier_rank or group.rank) <= top_groups else TIER_BULK


def tiered_candidate_groups(
    db: Database,
    settings: Settings,
    *,
    limit: int,
    now: datetime | None = None,
    similarity_threshold: float = DEFAULT_SIMILARITY_THRESHOLD,
    max_markets_per_group: int = DEFAULT_MAX_MARKETS_PER_GROUP,
    stats: dict[str, Any] | None = None,
    only_keys: Collection[str] | None = None,
) -> list[CandidateGroup]:
    """The ``limit`` best unseen candidate groups, best first, each with its ``rank`` among ALL
    current groups (seen ones included) and its ``tier``: TIER_TOP when that rank is within
    ``discovery.top_groups``, else TIER_BULK. Seen groups keep their places, so a group's tier
    does not depend on how much of the catalog was analysed already. ``stats`` (a dict, filled
    in): "built" (all current groups), "unseen" (of them not seen), "by_kind" (built, per kind),
    "unseen_by_kind". ``only_keys`` (a sample): only the groups with these keys are returned and
    counted (their ranks and tiers stay those among all groups)."""
    if limit <= 0:
        return []
    top = max(0, settings.discovery.top_groups)
    ranked = ranked_candidate_groups(db, settings, now=now, similarity_threshold=similarity_threshold,
                                     max_markets_per_group=max_markets_per_group)
    if only_keys is not None:
        ranked = [g for g in ranked if g.key in only_keys]
    out: list[CandidateGroup] = []
    unseen: Counter[str] = Counter()
    for g in ranked:
        if db.was_seen(g.key):
            continue
        unseen[g.kind] += 1
        if len(out) >= limit:
            if stats is None:
                break
            continue
        g.tier = tier_of(g, top)
        out.append(g)
    if stats is not None:
        stats.update(built=len(ranked), unseen=sum(unseen.values()), by_kind=dict(Counter(g.kind for g in ranked)),
                     unseen_by_kind=dict(unseen))
    log.info("candidate groups: %d built (top tier: the best %d), %d unseen returned (%d top, %d bulk)",
             len(ranked), min(top, len(ranked)), len(out), sum(g.tier == TIER_TOP for g in out),
             sum(g.tier == TIER_BULK for g in out))
    return out
