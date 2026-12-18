"""Title screen: which pairs of events could hold a logical relationship between their markets.

The candidate grouping by word similarity (``candidates._cross_groups``: an event and its 3 most
similar events) shows a proposer about half of the related pairs of events
(``benchmarks/coverage/README.md``). The title screen is the wider net: a cheap model reads one
line per event (title, end date, the short names of its markets) for about 60 events at a time
and names the pairs between which one outcome could force or exclude another. Each pair it flags
("likely" or "possible"; ``discovery.screen_min_strength``) becomes a candidate group of the two
events' markets with their full rules (``candidates._pair_groups``), analysed by the bulk
proposer and verified like any proposal.

Every pair of events must be in front of the screener once. The plan (``plan_screening``):

* the events not screened yet are cut into blocks of ``screen_block_size``: a seed (the oldest
  event left) plus the events most similar to it, so that related events tend to share a block;
* each block is screened together with the already screened events (earlier blocks included)
  that share words or tags with one of its events (TF-IDF cosine over ``screen_document`` >=
  ``screen_min_similarity``), in
  chunks of ``screen_block_size``: one call per chunk, the block's lines in each of them. With
  ``screen_min_similarity = 0`` a block meets every screened event.

When all calls of a block succeeded its events are recorded as screened (``screen_events``), so a
later run only screens events that are new since. A finished call is remembered
(``discovery_seen``, key ``screen:...``): a block interrupted by a cap resumes where it stopped as
long as the catalog did not change in between. Flagged pairs are stored at once
(``screen_pairs``). An event that changes later (new markets, a new title) is not screened again;
the candidate group of a flagged pair is analysed again whenever its markets or rules change.

The numbers behind the defaults are in ``benchmarks/coverage/README.md``.
"""

from __future__ import annotations

import hashlib
import logging
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from apab.discovery.candidates import (
    EventInfo,
    cosine_neighbours,
    event_document,
    inverted_index,
    tfidf_vectors,
)
from apab.models import Event, Market
from apab.storage.db import SCREEN_CALL_PREFIX

log = logging.getLogger(__name__)

SCREEN = "screen"  # llm_calls.purpose, and the key of the screen's cost in cost_by_tier
LIKELY = "likely"
POSSIBLE = "possible"
MAX_LINE_ITEMS = 14  # market names shown per event line
SEED_SIMILARITY = 0.1  # an event joins a seed's block when it is at least this similar to the seed
MAX_RELATION_CHARS = 200
# Tokens (input, output) a screening call is priced at before any was recorded.
FALLBACK_SCREEN_TOKENS = (8_000, 6_000)

SCREEN_SCHEMA: dict[str, Any] = {
    "type": "object",
    "additionalProperties": False,
    "required": ["pairs"],
    "properties": {
        "pairs": {
            "type": "array",
            "items": {
                "type": "object",
                "additionalProperties": False,
                "required": ["a", "b", "relation", "strength"],
                "properties": {
                    "a": {"type": "string"},
                    "b": {"type": "string"},
                    "relation": {"type": "string"},
                    "strength": {"type": "string", "enum": [LIKELY, POSSIBLE]},
                },
            },
        },
    },
}

SCREEN_SYSTEM = """You screen Polymarket prediction-market EVENTS for pairs that could be logically related.

The user message lists events, one per line: id | title | end date | its markets. Each market is a yes/no question; an "outcome list" event has one market per listed outcome. The list has two parts: NEW EVENTS, and EARLIER EVENTS that share words with them.

Find every pair of DIFFERENT events with at least one NEW event (NEW with NEW, and NEW with EARLIER; pairs of two EARLIER events are not wanted) between which a LOGICAL relationship could hold between a market of one and a market of the other - the outcome of one forces or excludes an outcome of the other, by logic or by how such markets are defined. Kinds to look for:
- implication: one outcome guarantees another (same thing with an earlier deadline -> later deadline; a higher threshold -> a lower threshold of the same quantity; "wins the final" -> "reaches the final"; a specific case -> the general case; "removed from office" -> "leaves office");
- a value at one moment and the extreme of a period that contains the moment (a price above X on one day -> the high of that week, month or year reached X; "what price will it hit in November" vs "price on November 18");
- precondition: an outcome that can only happen if another one happens ("valuation above X one day after launch" -> "launches"; "wins the election" -> "the election is held");
- mutual exclusion: two outcomes that cannot both happen (two different winners of the same contest; incompatible ranges of the same number);
- equivalence: the same question listed in two events;
- an outcome list (or a count / range market) and a separate yes/no market about one of its outcomes or about a threshold of the same quantity;
- two outcome lists that hold the same named outcome (both list "No IPO by December 31, 2027", "No winner", the same person or team): it may be one and the same outcome in both.
Not enough: the same topic, the same person or asset, or outcomes that are merely likely to go together (correlation). Include a pair only when one outcome could FORCE or EXCLUDE another.

Strength: "likely" when the relationship follows from what the titles and market names say, even if only some of the two events' markets take part and even if the exact rules could still spoil it; "possible" when the titles do not show whether the two events speak of the same thing (the same quantity, contest, person, period). This is a screening pass before a detailed check of the full rules: a wrongly included pair costs little, a missed pair is lost.

Work through the NEW events one by one; for each, go down the whole list (the other NEW events and every EARLIER event). When several events are about one happening (one company's listing day, one election, one game, one number), every pair among them is wanted: list all of them, not only the first few. Return each pair once, with the two event ids exactly as written (for example E012 and E107), a few words naming the relationship, and its strength. An empty list is a valid answer. Reply with JSON only."""

NEW_HEAD = "NEW EVENTS (id | title | end date | its markets)"
EARLIER_HEAD = "EARLIER EVENTS"


def _one_line(text: str | None) -> str:
    return " ".join(str(text or "").split())


def event_line(ref: str, event: Event, markets: Sequence[Market]) -> str:
    """One line of a screening list: ``ref | title | ends YYYY-MM-DD | its markets`` (at most
    MAX_LINE_ITEMS market names; the group item titles, or the questions when those say nothing)."""
    if len(markets) == 1 and not event.neg_risk:
        question = _one_line(markets[0].question)
        body = "1 market" + ("" if question.lower() == _one_line(event.title).lower() else f": {question}")
    else:
        items = [_one_line(m.group_item_title) or _one_line(m.question) for m in markets]
        if not event.neg_risk and items and all(i == items[0] for i in items):
            items = [_one_line(m.question) for m in markets]  # item titles that do not tell the markets apart
        shown = "; ".join(items[:MAX_LINE_ITEMS])
        if len(items) > MAX_LINE_ITEMS:
            shown += f"; (+{len(items) - MAX_LINE_ITEMS} more)"
        kind = "outcome list, at most one resolves YES" if event.neg_risk else "separate yes/no markets"
        body = f"{len(markets)} markets ({kind}): {shown}"
    end = (event.end_date or (markets[0].end_date if markets else "") or "")[:10]
    return f"{ref} | {_one_line(event.title)} | ends {end or '?'} | {body}"


def build_screen_prompt(
    block: Sequence[str], others: Sequence[str], infos: Mapping[str, EventInfo]
) -> tuple[str, dict[str, str]]:
    """The user message of one screening call - a line per event: the block as NEW EVENTS, then
    ``others`` (already screened) as EARLIER EVENTS - and its refs (``E001`` ... -> event id,
    numbered through both parts)."""
    refs = {f"E{i:03d}": eid for i, eid in enumerate([*block, *others], 1)}
    lines = [event_line(ref, infos[eid].event, infos[eid].markets) for ref, eid in refs.items()]
    text = NEW_HEAD + "\n" + "\n".join(lines[: len(block)]) + "\n"
    if others:
        text += "\n" + EARLIER_HEAD + "\n" + "\n".join(lines[len(block):]) + "\n"
    return text, refs


def parse_screen_reply(
    data: Mapping[str, Any], refs: Mapping[str, str], new: set[str] | frozenset[str] | None = None
) -> tuple[list[tuple[str, str, str, str]], int]:
    """The pairs of a screening reply as (event id, event id, strength, relation), each pair of
    events once (ids sorted; "likely" wins over "possible", the first relation text of the winning
    strength is kept), and how many entries were unusable (unknown ref, an event with itself,
    unknown strength). With ``new`` (the event ids of the call's block), a pair without any of
    them - two EARLIER events, which the call did not ask for - is left out without counting as
    unusable: those two were screened together when the later of them was new."""
    found: dict[tuple[str, str], tuple[str, str]] = {}
    unusable = 0
    for item in data.get("pairs") or []:
        if not isinstance(item, Mapping):
            unusable += 1
            continue
        a = refs.get(str(item.get("a", "")).strip().upper())
        b = refs.get(str(item.get("b", "")).strip().upper())
        strength = str(item.get("strength", ""))
        if a is None or b is None or a == b or strength not in (LIKELY, POSSIBLE):
            unusable += 1
            continue
        if new is not None and a not in new and b not in new:
            continue
        key = (a, b) if a < b else (b, a)
        relation = _one_line(str(item.get("relation", "")))[:MAX_RELATION_CHARS]
        if key not in found or (strength == LIKELY and found[key][0] != LIKELY):
            found[key] = (strength, relation)
    return [(a, b, s, r) for (a, b), (s, r) in sorted(found.items())], unusable


def screen_document(event: Event, markets: Sequence[Market]) -> list[str]:
    """The tokens the plan measures similarity on: the words of the event (``event_document``)
    plus one token per tag of the event, so two events that share no word but a tag (the more
    specific the tag, the more it counts) can still meet: "Will Venezuela become 51st state?" and
    "Will US annex any territory in 2026?" share the tag Venezuela. On the catalog of 2026-11-16
    this lists every confirmed related pair together, in fewer calls than words alone."""
    return event_document(event, markets) + [f"tag:{t}" for t in (" ".join(str(x).lower().split()) for x in event.tags) if t]


@dataclass(frozen=True)
class ScreenCall:
    """One screening call: the events of a block and a chunk of already screened events."""

    block: tuple[str, ...]
    others: tuple[str, ...] = ()

    @property
    def events(self) -> tuple[str, ...]:
        return self.block + self.others

    @property
    def key(self) -> str:
        """``discovery_seen`` key of the finished call: the same events ask the same question."""
        payload = ",".join(self.block) + "|" + ",".join(self.others)
        return SCREEN_CALL_PREFIX + hashlib.sha1(payload.encode()).hexdigest()


@dataclass
class ScreenBlock:
    """Events screened together, and the calls that put them in front of the screener with each
    other and with every earlier event they could be related to."""

    events: list[str]
    calls: list[ScreenCall] = field(default_factory=list)


def _age_order(event_id: str) -> tuple[int, str]:
    """Gamma's numeric event ids grow with creation: older events first, other ids after them."""
    return (int(event_id), "") if event_id.isdigit() else (10**18, event_id)


def _even_chunks(items: Sequence[str], size: int) -> list[list[str]]:
    """``items`` in order, in the fewest chunks of at most ``size``, sizes differing by at most one."""
    if not items:
        return []
    n = -(-len(items) // size)
    base, extra = divmod(len(items), n)
    out, at = [], 0
    for i in range(n):
        step = base + (1 if i < extra else 0)
        out.append(list(items[at:at + step]))
        at += step
    return out


def plan_screening(
    infos: Mapping[str, EventInfo], screened: set[str], *, block_size: int = 30, min_similarity: float = 0.1,
) -> list[ScreenBlock]:
    """The blocks and calls that screen every event of ``infos`` not in ``screened`` (module
    docstring), in the order to run them. Deterministic: it depends only on the events, their
    market texts and ``screened``. After a block's calls, each of its events has been listed
    together with every other event of the block and with every screened or earlier-planned event
    whose similarity to it is at least ``min_similarity`` (with 0: with all of them)."""
    block_size = max(2, block_size)
    new = sorted((e for e in infos if e not in screened), key=_age_order)
    if not new:
        return []
    docs = {eid: screen_document(info.event, info.markets) for eid, info in sorted(infos.items())}
    vectors = tfidf_vectors(docs)
    index = inverted_index(vectors)

    def near(eid: str) -> dict[str, float]:
        return cosine_neighbours(vectors, eid, index) if vectors.get(eid) else {}

    unassigned = set(new)
    blocks: list[list[str]] = []
    loose: list[str] = []
    for seed in new:
        if seed not in unassigned:
            continue
        close = sorted(((s, e) for e, s in near(seed).items() if e in unassigned and s >= SEED_SIMILARITY),
                       key=lambda x: (-x[0], _age_order(x[1])))
        members = [seed] + [e for _, e in close[: block_size - 1]]
        if len(members) < max(2, block_size // 2):
            members = [seed]  # too few similar events for a block of its own: packed with the other loose ones
            loose.append(seed)
        else:
            blocks.append(members)
        unassigned.difference_update(members)
    blocks += [loose[i:i + block_size] for i in range(0, len(loose), block_size)]

    done = {e for e in screened if e in infos}
    plan: list[ScreenBlock] = []
    for members in blocks:
        if min_similarity > 0:
            best: dict[str, float] = {}
            for e in members:
                for other, s in near(e).items():
                    if other in done and s >= min_similarity and s > best.get(other, 0.0):
                        best[other] = s
            others = [e for e, _ in sorted(best.items(), key=lambda x: (-x[1], _age_order(x[0])))]
        else:
            others = sorted(done, key=_age_order)
        block = tuple(members)
        calls = [ScreenCall(block, tuple(chunk)) for chunk in _even_chunks(others, block_size)]
        if not calls and len(members) > 1:
            calls = [ScreenCall(block)]
        plan.append(ScreenBlock(list(members), calls))
        done.update(members)
    log.info("title screen: %d events to screen in %d blocks, %d calls (%d events screened before)",
             len(new), len(plan), sum(len(b.calls) for b in plan), len(screened & set(infos)))
    return plan
