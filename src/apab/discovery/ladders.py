"""Code ladders: implication chains found deterministically, without an LLM.

A *family* is a set of markets whose full comparison text (question, rules, resolution source,
group item title, event title, event description and clarifications, ``COMPARISON_FIELDS``) is
identical except for one value - a number or a date - consistently substituted. When a
whitelisted comparator governs every occurrence of that value, the markets form a ladder:

* **UP** (``above``, ``more than``, ``at least``, ``exceeds``, ``>=``, ``3+``, ``or more``, ...): a higher
  threshold implies every lower one; the chain runs from high to low.
* **DOWN** (``below``, ``under``, ``less than``, ``at most``, ``<=``, ``or fewer``, ...): a lower
  threshold implies every higher one.
* **BY** (date slots: ``by``, ``before``, ``no later than``, ``on or before``, ``prior to``, "by
  11:59 PM ET on", ``between <unchanged start> and``, ``from <unchanged start> through``): an
  earlier deadline implies every later one.

Each family becomes PROPOSED relationships (source ``SOURCE`` = "code:ladder") of one
implication per neighbouring pair ("HIGH -> LOW"), with the id an LLM proposal of the identical
chain gets (``pipeline.llm_relationship_id``), so the two deduplicate. Nothing here is traded:
the relationships are verified like LLM proposals before anything counts them.

Soundness first - a wrong ladder loses money, a missed one costs nothing - so every case the
rules below do not clearly cover is DEFERRED to the LLM proposers and counted by reason
(``LadderResult.stats["deferred"]``, ``DEFER_REASONS``):

1. Candidates (``ladder_candidate``): tradeable, not negRisk (``Market.neg_risk``, "Other" or a
   placeholder), not taker-delayed when ``discovery.skip_taker_delayed``, its event known and open,
   and not past its end date at ``now``.
2. Same family: identical ``slots.skeleton`` of every comparison field, and value vectors that
   differ exactly at the positions P where each market holds one value (positions are compared by
   value, so ``$100k`` and ``$100,000`` are one value; a date without a year gets the year nearest
   its market's end date, ``slots.infer_year``). Number units must agree (a bare number may sit
   next to its unit, e.g. a group label "100,000" beside "$100,000"; "%" vs "$" never), ordinals
   never form a family ("3rd or higher" is a rank of at most 3), and a time of day never varies.
   At least one occurrence must be in the question. Markets holding the same value as another
   member are left out of the family (``duplicate_value``). Families can span events (a series).
3. Direction: every occurrence of the varying value - and every reference to it in the rules
   ("the price specified in the title", "the specified date", ...: ``_REFERENCE``) - is read on
   its own: the comparator right before it (whitespace and case normalised; a currency sign is
   part of the slot) or a postfix right after it, in its sentence. Every reading must give the
   same direction, and at least one must be in the rules text (``no_rules_reading``: the
   question alone never decides). Anything else defers: other words (on, in, during, after, top,
   within, exactly, spreads like "(-5.5)", ranges and bins), a comparator of the other
   direction after the value ("above $X or below $Y"), races ("hit $150k before $50k"), "over 30
   days", relative deadlines ("the day before Nov 12"), a number under a BY word or a date under
   an UP/DOWN word, ranks and places, persistence words with a deadline ("still", "remain"), a
   deadline for a state without a touch or "any" word ("be above $100k by Dec 31" may mean on Dec
   31), and negations in the question, the event title or a group label (any "not", "no",
   "never", "fail", "without", a resolution outcome ...). Readings in the rules may say the
   complement: 'resolve to "No" if ... 0.5 or fewer' reads as UP, each negation flips once more
   (a deadline's complement defers), a clause naming both outcomes defers, and a sentence is cut
   at ", otherwise". The question is always read strictly and decides the direction, so a
   misread rules sentence can only disagree (and defer), never make a wrong ladder agree. A group
   label that is the value alone ("$95B", or "↑ 100,000" agreeing with UP / "↓" with DOWN) is
   neutral. A touch ("reach", "hit", "hit (Low)", "dip to") depends on where the value is now, so
   it needs a strict comparator of its direction in another reading (e.g. 'High price equal to
   or greater than the price specified in the title'). A postfix may follow the value's noun
   ("0.5 blocks or fewer", one or two plain words). A line label in a strictly read field
   ("Points O/U 9.5") is neutral too, but then the rules must state both sides, a strict Yes
   condition and its complement as the No condition, agreeing.
   The comparator next to the value can be right while the market is still not monotone in it,
   so each reading's clause is checked too (``_gate``): a race against something else before the
   value ("reach $150k before it dips below $X"; "before <date>" / "on or before the listed end
   date" is a deadline) or "X first"; an outer count bounded from above or exactly ("fewer than 3
   earthquakes of magnitude X+", "above $X on fewer than 10 days", "exactly 2", "only once"; one
   bounded from below, "1 or more earthquakes of magnitude X or higher", keeps the order); a
   window length ("over 10 consecutive days"); a number naming the comparand ("the 200 day moving
   average" - "the" between a comparator and a slot is no comparator - "the 2024 high", a bare
   year, "version 5.6 or higher"); a chart position or poll ("peak higher than 10 on the Hot
   100": an inverted scale). A deadline additionally defers over a count that need not grow
   ("exactly one cut by D", "two or fewer hurricanes by D"), over a total, change, average or
   comparison ("outperform ... between Nov 1 and D", "more snow than Boston from ... to D"), and
   for a state with no number ("worth more than Apple by D", "the #1 app by D") unless an "any"
   or touch word makes it a touch.
4. Metadata: UP/DOWN members must end within ``pipeline.LADDER_MIN_GAP`` (12 h) of each other
   (one measurement time); BY members need a deadline with a known year, end dates in the order
   of their deadlines (ties within 12 h allowed) and no deadline more than a day after its end
   date (``deadline_after_end``: an inferred year may be wrong).
5. Creation windows: when the rules start the window at market creation ("market creation",
   "this market was created", "creation of this market", ...), A -> B is fully nested only if B
   was created no later than A (+ ``CREATION_TOLERANCE``, 1 h); recorded in
   ``verification["ladder"]["creation_window"]``. Not nested, or a creation time unknown, is still
   proposed - every market shown is live now, so from now on the windows agree - with a risk note.
6. A family is sorted by value; one longer than ``discovery.max_ladder_size`` is split into
   chunks that overlap by one market, each its own relationship.

``find_ladders`` is pure (no I/O, deterministic for the same input and ``now``);
``build_code_ladders`` loads the catalog, runs the pipeline's deterministic checks on each
ladder and saves the new ones PROPOSED. A stored id is a duplicate and never touched - a
person's hold, a verifier's rejection, a retired row included - except a row whose rules
changed since it was checked or that automation suspended (the rules check, a template audit):
like an LLM re-proposal, the family found again is saved PROPOSED in place, to be verified
again (``pipeline.reverification_due``). ``run_discovery`` runs ``build_code_ladders`` at the
start of every run when ``discovery.code_ladders`` (right after the rules check).
"""

from __future__ import annotations

import bisect
import hashlib
import re
from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from functools import lru_cache
from typing import Any

from apab.config import Settings
from apab.discovery.candidates import candidate_market
from apab.discovery.negrisk import make_aliases
from apab.discovery.pipeline import (
    LADDER_MIN_GAP,
    NEGRISK_EVENT_MARKETS,
    RULES_FINGERPRINTS,
    _status_note,
    check_relationship,
    llm_relationship_id,
    member_fingerprints,
    negrisk_event_markets,
    relationship_risk_notes,
    reverification_due,
)
from apab.discovery.slots import DATE, NUMBER, TIME, Slot, find_slots, infer_year, skeleton
from apab.models import Event, Market, Relationship, RelationshipKind, RelationshipMarket, RelationshipStatus
from apab.storage.db import Database

SOURCE = "code:ladder"
LADDER = "ladder"  # key in Relationship.verification
UP, DOWN, BY = "up", "down", "by"
CREATION_TOLERANCE = timedelta(hours=1)
COMPARISON_FIELDS = ("question", "description", "resolution_source", "group_item_title", "event_title",
                     "event_description")  # then one field per clarification ("clarification")
_QUESTION, _GROUP_TITLE, _EVENT_TITLE = 0, 3, 4
_STRICT_FIELDS = (_QUESTION, _GROUP_TITLE, _EVENT_TITLE)  # read strictly: no negation, no outcome words
CREATION_NOTE = ("creation window not nested: the earlier-created market also counts what happened between the "
                 "two creations; if that already happened it is resolving now")
CREATION_UNKNOWN_NOTE = ("creation window: a member's creation time is unknown, so the windows may not be nested: "
                         "the earlier-created market also counts what happened between the two creations; if that "
                         "already happened it is resolving now")
_HOLD_STATUSES = (RelationshipStatus.SUSPENDED, RelationshipStatus.REJECTED)

# Deferral reasons (LadderResult.stats["deferred"], counted per family).
DEFER_REASONS = {
    "time_slot": "the varying value is a time of day",
    "date_unparsed": "the varying date has no full date (slash date, month and year only)",
    "deadline_year_unknown": "a deadline's year is not written and cannot be inferred from the end date",
    "no_question_occurrence": "the varying value does not occur in the question",
    "mixed_units": "the members' units differ",
    "duplicate_value": "fewer than two members are left once markets with the same value are left out",
    "no_comparator": "an occurrence is not governed by a whitelisted comparator",
    "conflicting_directions": "occurrences are governed by comparators of different directions",
    "number_under_by": "a number is governed by a deadline word (by, before ...)",
    "date_under_up_down": "a date is governed by a threshold word (above, below ...)",
    "negation": "a negation or an outcome word where the value is read strictly (question, event title, group "
                "label), a deadline in a complement clause, or a rules clause naming both outcomes",
    "touch_without_direction": "a touch ('reach', 'hit', 'dip to') without a strict comparator of its direction "
                               "elsewhere in the text",
    "race_or_range": "the value is followed by 'or', a range, or another value it races against",
    "rank": "the sentence is about a rank, place or position",
    "time_unit": "'over <n> days' or a deadline relative to the date ('the day before ...')",
    "persistence": "a deadline with a persistence word (still, remain, stay ...)",
    "state_deadline": "a deadline for a state ('be above $X by <date>') without 'any' / 'reach' / 'hit': it may "
                      "mean on that date",
    "between_varying": "'between ... and' whose start varies too",
    "second_quantity": "the value's clause counts or bounds another quantity ('fewer than 3 earthquakes of magnitude "
                       "X+', 'exactly 2', 'above $X on fewer than 10 days', 'only once by <date>'): the market need not "
                       "be monotone in the value",
    "label_value": "the varying number names what is compared rather than a threshold (a year, '200 day moving "
                   "average', 'the 2024 high', '2023 levels', a version)",
    "aggregate_window": "a deadline ends a window over a total, change, average or comparison ('outperform ... "
                        "between Nov 1 and <date>', 'more snow than Boston from ... to <date>'), not over something "
                        "happening",
    "reference_unclear": "the rules refer to the value ('the price specified in the title') without a whitelisted "
                         "comparator",
    "no_rules_reading": "the rules text neither restates the value nor refers to it ('the price specified in the "
                        "title'): only the question would decide the direction",
    "end_date_missing": "a member has no usable end date",
    "end_dates_differ": "UP/DOWN members do not end within 12 h of each other",
    "end_dates_out_of_order": "BY members do not end in the order of their deadlines",
    "deadline_after_end": "a BY member's deadline is more than a day after its end date (an inferred year may be "
                          "wrong, or the market ends before its window does)",
}
# Markets left out before any family is formed (LadderResult.stats["excluded"]).
EXCLUDE_REASONS = ("not_candidate", "neg_risk", "event_missing", "event_closed", "ended")

# ---------------------------------------------------------------------------------- comparators

# Longest phrases first; a phrase ends the tail before the slot (UP_TOUCH: direction depends on
# where the value is now, see the module docstring).
_UP_STRONG = (
    "greater than or equal to", "more than or equal to", "higher than or equal to", "equal to or greater than",
    "equal to or more than", "equal to or higher than", "equal to or above", "equal to or exceeding",
    "equals or exceeds", "at least equal to", "at or above", "above", "over", "more than", "greater than",
    "higher than", "at least", "exceed", "exceeds", "exceeding", "exceeded", "surpass", "surpasses", "surpassing", "surpassed",
)
_UP_TOUCH = ("reach", "reaches", "reaching", "reached", "hit", "hits", "hitting")
_DOWN_TOUCH = ("dip to", "dips to", "drop to", "drops to", "fall to", "falls to")
_DOWN = (
    "less than or equal to", "fewer than or equal to", "lower than or equal to", "equal to or less than",
    "equal to or fewer than", "equal to or lower than", "equal to or below", "at or below", "below", "under",
    "less than", "lower than", "fewer than", "at most", "no more than",
)
_BY = ("on or before", "no later than", "prior to", "before", "by")
_SYMBOLS = {">=": UP, "≥": UP, ">": UP, "<=": DOWN, "≤": DOWN, "<": DOWN}
_PHRASES: dict[str, tuple[str, bool]] = {  # phrase -> (direction, strong)
    **{p: (UP, True) for p in _UP_STRONG}, **{p: (UP, False) for p in _UP_TOUCH},
    **{p: (DOWN, True) for p in _DOWN}, **{p: (DOWN, False) for p in _DOWN_TOUCH}, **{p: (BY, True) for p in _BY},
}
_WORDS = "|".join(re.escape(p) for p in sorted(_PHRASES, key=lambda p: (-len(p), p)))
# The comparator ends the tail. An optional "the" in between only for a reference to the value
# ("greater than the price specified in the title"): before a slot, "above the 200 day moving
# average" / "above the 2024 high" name what is compared, not a threshold.
_TAIL_WORD = re.compile(r"(?:^|(?<=[^\w]))(?P<cmp>" + _WORDS + r")\s*$")
_TAIL_WORD_REF = re.compile(r"(?:^|(?<=[^\w]))(?P<cmp>" + _WORDS + r")(?:\s+the)?\s*$")
# "hit (High) $X" / "reach (LOW) $X": a touch of the named side.
_TOUCH_SIDE = re.compile(r"(?:^|(?<=[^\w]))(?P<cmp>" + "|".join(_UP_TOUCH) + r")\s*\(\s*(?P<side>high|low)\s*\)\s*$")
_TAIL_SYMBOL = re.compile(r"(?P<cmp>>=|<=|≥|≤|>|<)\s*$")
_POSTFIX = re.compile(r"^\s*(?P<cmp>or more|or higher|or above|or greater|or less|or fewer|or lower|or below|"
                      r"\(\s*high\s*\)|\(\s*low\s*\))(?![\w])", re.IGNORECASE)
# "0.5 blocks or fewer", "7.5 total rebounds or more": the postfix after the value's noun (one or
# two plain words, no number or punctuation between).
_POSTFIX_NOUN = re.compile(r"^\s+(?:[a-z][a-z'’-]*\s+){1,2}?(?P<cmp>or more|or higher|or above|or greater|or less|"
                           r"or fewer|or lower|or below)(?![\w])", re.IGNORECASE)
_POSTFIX_DIRECTION = {"or more": UP, "or higher": UP, "or above": UP, "or greater": UP, "or less": DOWN,
                      "or fewer": DOWN, "or lower": DOWN, "or below": DOWN, "(high)": UP, "(low)": DOWN}
_PLUS = re.compile(r"^\+(?![\d+])")
# After a number: a range, an alternative or a race ("$100k-$105k", "3 or 4", "$150k before $50k").
_RANGE_AFTER = re.compile(r"^\s*(?:-|–|—|to\b|through\b|thru\b|or\b|vs\.?|versus\b)")
_RACE_AFTER = re.compile(r"^\s*(?:before|after|ahead of|prior to)\s+(?=\S)")
_TIME_UNITS = r"(?:seconds?|minutes?|hours?|days?|weeks?|months?|quarters?|years?|sessions?|candles?|periods?)"
_WINDOW_WORDS = r"(?:consecutive|straight|rolling|successive|back-to-back|calendar|business|trading)"
# "over 30 days", "over 10 consecutive days": a window, not a threshold (after "over").
_TIME_UNIT_AFTER = re.compile(r"^\s*-?\s*(?:" + _WINDOW_WORDS + r"\s+){0,2}" + _TIME_UNITS + r"\b")
# "more than 5 consecutive days": a window length whatever the comparator.
_WINDOW_AFTER = re.compile(r"^\s*-?\s*(?:" + _WINDOW_WORDS + r"\s+){1,2}" + _TIME_UNITS + r"\b")
# A number that names what is compared rather than a threshold: "the 200 day moving average",
# "the 2024 high", "2023 levels" (``_LABEL_AFTER``, right after the value), "version 5.6 or
# higher", "the next model (5.6+)" (``_VERSION_BEFORE``, right before the value).
_VERSION_BEFORE = re.compile(r"\b(?:versions?|v|models?|generations?|gen|editions?|releases?)\s*[(:#-]?\s*$")
_LABEL_AFTER = re.compile(r"^\s*-?\s*(?:(?:day|week|month|year|hour|period)s?\s*-?\s*)?(?:moving|ma|dma|ema|sma|"
                          r"vwap|highs?|lows?|levels?|records?|averages?|peaks?|bottoms?|all-time)\b")
_TIME_UNIT_BEFORE = re.compile(r"\b(?:seconds?|minutes?|hours?|days?|weeks?|months?|years?|night|eve|morning|"
                               r"evening|afternoon)\s+(?:just\s+)?$")
# A window with an unchanged start: "between <start> and", "from <start> through / until / to"
# (a time of the end day may come between: "and 11:59 PM ET on").
_AT_TIME = r"(?:\s+\x03\s*,?(?:\s+on)?)?(?:\s+the)?\s*$"
_BETWEEN = re.compile(r"\b(?:between\s+(?P<start>[^\x03]+?)\s+and|from\s+(?P<start2>[^\x03]+?)\s+(?:through|thru|until|"
                      r"to))" + _AT_TIME)
# A deadline at a time of the day: "by 11:59 PM ET on", "before 12:00 PM ET, on the".
_BY_AT_TIME = re.compile(r"(?:^|(?<=[^\w]))(?P<cmp>on or before|no later than|prior to|before|by)\s+\x03\s*,?"
                         r"(?:\s+(?:on|of))?(?:\s+the)?\s*$")
_ARROW_LABEL = {"↑": UP, "↓": DOWN}
_OVER_UNDER = re.compile(r"(?:^|(?<=[^\w]))o\s*/\s*u\s*$", re.IGNORECASE)  # "Points O/U 9.5": a line, no direction

# Sentence-level words. Outcome words: "Yes" / "No" quoted or after "resolve(s) (to)".
_OUTCOME_YES = re.compile(r"[\"“”‘’']\s*yes\s*[.,]?\s*[\"“”‘’']|\bresolve[sd]?\s+(?:to\s+)?(?:a\s+)?yes\b")
_OUTCOME_NO = re.compile(r"[\"“”‘’']\s*no\s*[.,]?\s*[\"“”‘’']|\bresolve[sd]?\s+(?:to\s+)?(?:a\s+)?no\b")
_NEGATION = re.compile(r"\b(?:not|no|never|neither|nor|none|without|unless|except|cannot|unable|impossible|"
                       r"fail(?:s|ed|ing|ure)?|"
                       r"avoid(?:s|ed|ing)?|miss(?:es|ed|ing)?|refus(?:e|es|ed|ing)|lack(?:s|ed|ing)?)\b|n['’]t\b")
_OTHERWISE = re.compile(r"(?:[,;:]\s*(?:and\s+|but\s+)?|\b(?:and|but)\s+)otherwise\b")
_PARENTHESES = re.compile(r"\([^()]*\)")
_NEGATION_COMPARATORS = re.compile(r"\bno (?:more|later) than\b")  # whitelisted phrases, not negations
_PERSISTENCE = re.compile(r"\b(?:still|remain(?:s|ed|ing)?|stay(?:s|ed|ing)?|continue[sd]?|continuing|"
                          r"survive[sd]?|surviving)\b")
# A deadline for a state ("be above $100k by Dec 31", "be in the top 10 by ...") may mean "on Dec 31":
# a BY reading needs a touch or "any" word in its clause then ("at any point", "reach", "hit").
_STATE = re.compile(r"(?:\b(?:above|below|over|under|more than|less than|greater than|higher than|lower than|"
                    r"fewer than|at least|at most|top)\s+(?:the\s+)?|[<>≤≥]\s*)[$\d]|\branked\b"
                    # a comparison with no number: "worth more than Apple", "ahead of", "#1", "the largest"
                    r"|\b(?:more|greater|larger|bigger|higher|lower|less|fewer|smaller|better|worse)\s+than\b"
                    r"|\b(?:ahead of|behind|outperform\w*|underperform\w*|in the lead|leading in|leads (?:in|the)|"
                    r"number one|largest|biggest|most valuable|top (?:spot|position|place)|at the top)\b|#\s?\d"
                    r"|\bno\.\s?1\b")
_ANY_TIME = re.compile(r"\b(?:any|ever|reach(?:es|ed|ing)?|hit(?:s|ting)?|exceed(?:s|ed|ing)?|surpass(?:es|ed|ing)?|"
                       r"cross(?:es|ed|ing)?|touch(?:es|ed|ing)?)\b")
_RANK = re.compile(r"\b(?:rank(?:s|ed|ing|ings)?|place[sd]?|placing|position(?:s|ed)?|seed(?:s|ed|ing)?|"
                   r"standings?|charts?|chart(?:ed|ing)|peak(?:s|ed|ing)?|hot 100|billboard|ap poll|coaches poll|"
                   r"top 25)\b|#")

# Gates on the clause of a value read UP/DOWN or BY (``_gate``). The clause is marked: the value
# read "\x01", the varying value's other occurrences "\x02", times "\x03", dates and bare years
# "\x04", other numbers "\x05", ordinals "\x06".
_NUMBER_WORDS = (r"(?:a single|one|two|three|four|five|six|seven|eight|nine|ten|eleven|twelve|thirteen|fourteen|"
                 r"fifteen|twenty|thirty|forty|fifty|hundred|once|twice|thrice|a dozen)")
_OTHER_NUMBER = r"(?:[\x05$]|\b" + _NUMBER_WORDS + r"\b(?!-))"  # not "three-pointers"
# A race against something else, before the value: "reach $150k before it dips below $X", "cut
# rates before CPI falls below X%". A deadline ("before December 31", "before 2027", "before
# 11:59 PM ET") is no race.
_RACE_BEFORE = re.compile(r"\b(?:before|ahead of|prior to|sooner than|earlier than|until|then)\b"
                          r"(?!\s*,?\s*(?:[\x03\x04]|(?:the|its|this|that|a|an)\b(?:\s+[^\s\x01-\x06]+){0,3}?\s+"
                          r"(?:date|deadline|end|close|start|beginning|expiry|expiration|resolution|creation)\b))")
# "hit $150k first, or fall below $X first", "the first to reach $X": a race (not "first round").
_RACE_FIRST = re.compile(r"\bfirst\b(?=\s*(?:[,;:?!.)]|$|or\b|to\b))")
# Another quantity bounded from above or exactly in the clause: "fewer than 3 earthquakes of
# magnitude X or greater", "above $X on fewer than 10 days", "exactly 2", "only once". Such an
# outer count reverses the order of the value ("fewer than 3 of magnitude 7.0+" holds and "fewer
# than 3 of 6.5+" fails with two 7.1s and two 6.7s) or breaks it, so the reading defers. An outer
# count bounded from below ("1 or more earthquakes of magnitude X or higher", "at least 10 days
# above $X") keeps the order and is fine.
_DOWN_WORDS = "|".join(re.escape(p) for p in sorted((p for p, (d, _) in _PHRASES.items() if d == DOWN),
                                                     key=lambda p: (-len(p), p)))
_SECOND_QUANTITY = re.compile(
    r"\b(?:exactly|precisely)\b|\b(?:only|just)\s+" + _OTHER_NUMBER
    + r"|(?:(?:^|(?<=[^\w]))(?:" + _DOWN_WORDS + r"|fewer|less)|[<≤])\s*(?:the\s+)?" + _OTHER_NUMBER
    + r"|" + _OTHER_NUMBER + r"\s*or\s+(?:fewer|less|lower|below)\b")
# A deadline is monotone only for a count that can only grow: "exactly one cut by D", "two or
# fewer hurricanes by D", "only once" are not.
_DECREASING = re.compile(r"\b(?:exactly|precisely|fewer|less|at most|no more than|up to|maximum)\b"
                         r"|\b(?:only|just)\s+" + _OTHER_NUMBER)
# A window whose end varies is monotone only for "something happens in it", not for a total,
# change, average or comparison over it ("BTC outperforms ETH between Nov 1 and D", "more snow
# than Boston from Dec 1 to D"). A "than" before a threshold or the referenced value is fine.
_AGGREGATE = re.compile(
    r"\b(?:outperform\w*|underperform\w*|beat(?:s|ing)?|(?:price|percent|percentage|value|rate)\s+changes?|"
    r"average\w*|mean|median|totals?|net|sum|cumulative\w*|aggregate\w*|combined|percentage|gains?|loss(?:es)?|"
    r"growth|increases?|decreases?|differen\w*|margin|ratio)\b"
    r"|(?<!other )(?<!rather )\bthan\b(?!\s*(?:(?:the|a|an)\s+)?(?:[\x01\x02\x05$]|(?:price|amount|value|threshold|level|target|strike|"
    r"date|deadline|day)\b))")
_CREATION = re.compile(r"market(?:['’]s)? creation|creation of (?:this|the) market|(?:this|the) market (?:was|is) "
                       r"created|this market['’]s creation|time of creation", re.IGNORECASE)

_NUM_NOUNS = (r"price|amount|value|threshold|number|level|figure|percentage|rate|count|total|target|strike|"
              r"valuation|market\s+cap(?:italization)?|(?:arena\s+)?score|temperature|speed|measurement|quantity")
_DATE_NOUNS = r"date|deadline|day"


def _reference_re(nouns: str) -> re.Pattern[str]:
    return re.compile(
        r"\b(?:(?:listed|specified|stated|indicated|given|named|mentioned)\s+(?:" + nouns + r")\b"
        r"|(?:" + nouns + r")\s+(?:specified|listed|stated|indicated|given|named|shown|mentioned)\b"
        r"(?:\s+(?:in|on|by)\s+the\s+(?:market\s+)?(?:title|question))?"
        r"|(?:" + nouns + r")\s+in\s+the\s+(?:market\s+)?(?:title|question)\b)", re.IGNORECASE)


_REFERENCE = {NUMBER: _reference_re(_NUM_NOUNS), DATE: _reference_re(_DATE_NOUNS)}

# Sentence boundaries: ".", "!" or "?" (with closing quotes/brackets) before whitespace, except
# after an abbreviation or a single letter ("U.S.", "e.g.", "J. Smith").
_BOUNDARY = re.compile(r"(?<!\w)(?P<word>\w*)[.!?][\"”’')\]]*(?=\s)")  # (?<!\w): linear on long word runs
_ABBREVIATIONS = frozenset((
    "mr", "mrs", "ms", "dr", "jr", "sr", "st", "vs", "inc", "ltd", "co", "corp", "etc", "approx", "est", "dept",
    "gov", "sen", "rep", "pres", "gen", "univ", "ft", "mt", "jan", "feb", "mar", "apr", "jun", "jul", "aug", "sep",
    "sept", "oct", "nov", "dec"))


# ---------------------------------------------------------------------------------- results


@dataclass
class LadderResult:
    """What ``find_ladders`` found: the PROPOSED relationships (sorted by id) and its statistics."""

    relationships: list[Relationship]
    stats: dict[str, Any]


@dataclass
class LadderReport:
    """What ``build_code_ladders`` did. ``saved``: new ladders saved PROPOSED. ``reproposed``:
    stored ones found again that had to be checked again (``pipeline.reverification_due``: their
    rules changed since they were checked, or automation - the rules check, a template audit -
    suspended them), put back to PROPOSED in place. ``duplicates`` counts ladders whose id is
    already stored and left as they are (whatever their status); ``held`` how many of those are
    SUSPENDED / REJECTED (a person's hold, a verifier's rejection). ``check_failed`` ladders
    failed the pipeline's deterministic checks and were not saved (``problems``: id -> problems).
    ``errors``: stored rows that changed while this ran (left as they are)."""

    dry_run: bool = False
    families: int = 0
    relationships: int = 0
    saved: int = 0
    reproposed: int = 0
    duplicates: int = 0
    held: int = 0
    check_failed: int = 0
    deferred: dict[str, int] = field(default_factory=dict)
    problems: dict[str, list[str]] = field(default_factory=dict)
    saved_ids: list[str] = field(default_factory=list)
    reproposed_ids: list[str] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)
    stats: dict[str, Any] = field(default_factory=dict)

    def as_dict(self) -> dict[str, Any]:
        return {"dry_run": self.dry_run, "families": self.families, "relationships": self.relationships,
                "saved": self.saved, "reproposed": self.reproposed, "duplicates": self.duplicates,
                "held": self.held, "check_failed": self.check_failed, "deferred": dict(self.deferred),
                "problems": dict(self.problems), "saved_ids": list(self.saved_ids),
                "reproposed_ids": list(self.reproposed_ids), "errors": list(self.errors), "stats": self.stats}


# ---------------------------------------------------------------------------------- members


@dataclass
class _Member:
    market: Market
    fields: tuple[str, ...]
    slots: tuple[tuple[Slot, ...], ...]  # per field; dates with an inferred year where possible
    flat: tuple[tuple[int, int], ...]  # position -> (field index, slot index)
    keys: tuple[tuple[Any, ...], ...]  # position -> full value key (kind, value, unit)
    end: datetime | None
    created: datetime | None


def _parse_iso(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        dt = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    except ValueError:
        return None
    return dt.astimezone(UTC) if dt.tzinfo else dt.replace(tzinfo=UTC)


def comparison_fields(m: Market, event: Event) -> tuple[str, ...]:
    """The texts a ladder's members must share up to one value (``COMPARISON_FIELDS`` plus one
    field per clarification)."""
    return (m.question or "", m.description or "", m.resolution_source or "", m.group_item_title or "",
            event.title or "", event.description or "", *(c or "" for c in m.clarifications))


def _key(s: Slot) -> tuple[Any, ...]:
    """A slot's value key: equal keys are the same value. Numbers by value and unit, dates by
    ordinal when known, everything else by its normalised text."""
    if s.kind == NUMBER:
        return (NUMBER, s.value, s.unit)
    if s.kind == DATE and s.value is not None:
        return (DATE, s.value, "")
    return (s.kind + "?", " ".join(s.raw.lower().split()), "")


def _member(m: Market, event: Event) -> _Member:
    fields = comparison_fields(m, event)
    end = _parse_iso(m.end_date)
    per_field: list[tuple[Slot, ...]] = []
    flat: list[tuple[int, int]] = []
    keys: list[tuple[Any, ...]] = []
    for fi, text in enumerate(fields):
        slots = tuple(infer_year(s, m.end_date) if s.kind == DATE else s for s in find_slots(text))
        per_field.append(slots)
        for si, s in enumerate(slots):
            flat.append((fi, si))
            keys.append(_key(s))
    return _Member(m, fields, tuple(per_field), tuple(flat), tuple(keys), end, _parse_iso(m.created_at))


def ladder_candidate(m: Market, events: Mapping[str, Event], settings: Settings, now: datetime) -> str | None:
    """Why market ``m`` cannot be a ladder member (one of ``EXCLUDE_REASONS``), None if it can."""
    if not candidate_market(m, settings):
        return "not_candidate"
    if m.neg_risk or m.is_other or m.is_placeholder:
        return "neg_risk"
    ev = events.get(m.event_id)
    if ev is None:
        return "event_missing"
    if ev.closed:
        return "event_closed"
    end = _parse_iso(m.end_date)
    if end is not None and end < now:
        return "ended"
    return None


def _skeleton(member: _Member) -> str:
    return "\x1f".join(skeleton(text, slots) for text, slots in zip(member.fields, member.slots, strict=True))


# ---------------------------------------------------------------------------------- reading


@dataclass(frozen=True)
class _Reading:
    direction: str  # UP | DOWN | BY
    comparator: str
    strong: bool  # False: a touch ("reach", "hit", "dip to"): needs a strong reading elsewhere
    polarity: int = 1  # -1: read in a complement clause ('resolve to "No" if ...'), direction flipped


class _Defer(Exception):
    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


@lru_cache(maxsize=4096)
def _boundaries(text: str) -> tuple[int, ...]:
    """End offsets of the sentence boundaries of ``text`` (see ``_BOUNDARY``)."""
    out: list[int] = []
    for mo in _BOUNDARY.finditer(text):
        word = mo["word"].lower()
        if (len(word) == 1 and word.isalpha()) or word in _ABBREVIATIONS:  # "U.S.", "J. Smith"; not "1.5."
            continue
        out.append(mo.end())
    return tuple(out)


def _sentence(text: str, start: int, end: int, slots: Sequence[Slot]) -> tuple[int, int]:
    """(start, end) of the sentence of ``text`` holding [start, end); a boundary inside a slot
    ("Nov. 12") is none."""
    bounds = [b for b in _boundaries(text) if not any(s.start < b <= s.end for s in slots)]
    i = bisect.bisect_right(bounds, start)
    s_start = bounds[i - 1] if i else 0
    j = bisect.bisect_left(bounds, end)
    s_end = bounds[j] if j < len(bounds) else len(text)
    return s_start, s_end


def _norm(text: str) -> str:
    return " ".join(text.lower().split())


def _clause(sentence: str, at: int) -> str:
    """The clause of ``sentence`` holding offset ``at``: a sentence is cut at ", otherwise" /
    "; otherwise" / "and otherwise" ('resolve to "Yes" if ..., and otherwise to "No"'), never at
    "or otherwise unlawful"."""
    start, end = 0, len(sentence)
    for mo in _OTHERWISE.finditer(sentence):
        if mo.start() < at:
            start = mo.start()
        else:
            end = min(end, mo.start())
    return sentence[start:end]


def _year_like(s: Slot) -> bool:
    """A bare four-digit integer 1900-2199 ("2027"): a year, not a quantity."""
    return (s.kind == NUMBER and s.unit == "" and s.value is not None and s.value.is_integer()
            and 1900 <= s.value <= 2199 and len(s.raw) == 4)


def _marked_clause(text: str, s_start: int, s_end: int, start: int, end: int, slots: Sequence[Slot],
                   varying_ids: set[tuple[int, int]]) -> tuple[str, str]:
    """(before, after): the clause (``_clause``) of the value at [start, end) in its sentence
    [s_start, s_end), normalised, split at the value, with every other value marked by its kind
    (see ``_SECOND_QUANTITY``): the gates of ``_gate`` look at what else the clause counts or
    compares, not at the words of the numbers."""
    spans = [(start, end, "\x01")]
    for s in slots:
        if s.end <= s_start or s.start >= s_end or (s.start < end and start < s.end):
            continue
        if (s.start, s.end) in varying_ids:
            mark = "\x02"
        elif s.kind == TIME:
            mark = "\x03"
        elif s.kind == DATE or _year_like(s):
            mark = "\x04"
        elif s.kind == NUMBER and s.unit == "ord":
            mark = "\x06"
        else:
            mark = "\x05"
        spans.append((s.start, s.end, mark))
    parts: list[str] = []
    pos = s_start
    for a, b, mark in sorted(spans):
        if a < pos:
            continue
        parts += [text[pos:a], f" {mark} "]
        pos = b
    parts.append(text[pos:s_end])
    marked = _norm("".join(parts))
    at = marked.index("\x01")
    clause = _clause(marked, at)
    i = clause.index("\x01")
    return clause[:i], clause[i + 1:]


def _gate(reading: _Reading, kind: str, before: str, after: str) -> None:
    """Clause-level gates on a reading (soundness: each case is one where the comparator next
    to the value is right but the market is still not monotone in it). Raises ``_Defer``."""
    clause = f"{before} \x01 {after}"
    if kind == NUMBER:
        if _RACE_BEFORE.search(before) or _RACE_FIRST.search(clause):
            raise _Defer("race_or_range")
        if _SECOND_QUANTITY.search(clause):
            raise _Defer("second_quantity")
        if _WINDOW_AFTER.match(after):
            raise _Defer("time_unit")
        if _LABEL_AFTER.match(after) or _VERSION_BEFORE.search(before):
            raise _Defer("label_value")
    elif reading.direction == BY:
        if _DECREASING.search(clause):
            raise _Defer("second_quantity")
        if _AGGREGATE.search(clause):
            raise _Defer("aggregate_window")


def _polarity(clause: str, strict: bool) -> int:
    """+1: the clause's condition is the market's YES condition; -1: its complement. A strictly
    read clause (question, event title, group label) with any negation or outcome word raises
    ``_Defer("negation")``. In the rules text, 'resolve to "No" if ...' and each negation flip it
    (parenthesised text not counted); a clause naming both outcomes defers. A wrong polarity there
    is harmless: it turns the reading against the strictly read question, and the family defers."""
    text = _NEGATION_COMPARATORS.sub(" ", clause)
    yes = bool(_OUTCOME_YES.search(text))
    no = bool(_OUTCOME_NO.search(text))
    if strict:
        if yes or no or _NEGATION.search(text):
            raise _Defer("negation")
        return 1
    if yes and no:
        raise _Defer("negation")
    negations = len(_NEGATION.findall(_PARENTHESES.sub(" ", _OUTCOME_NO.sub(" ", text))))
    return (-1 if no else 1) * (-1) ** negations


_FLIP = {UP: DOWN, DOWN: UP}


def _read(text: str, start: int, end: int, slots: Sequence[Slot], kind: str, strict: bool,
          varying: Sequence[Slot], unit: str = "") -> _Reading:
    """The reading of the value at [start, end) of ``text`` (a slot of the varying value, or a
    reference to it): the comparator before it or the postfix after it, in its sentence, with
    the sentence's polarity applied. Raises ``_Defer`` with the reason when it cannot be read."""
    s_start, s_end = _sentence(text, start, end, slots)
    # The prefix with the varying value's other occurrences marked "\x02" (for "between X and")
    # and times marked "\x03" (for "by 11:59 PM ET on").
    varying_ids = {(v.start, v.end) for v in varying}
    prefix_parts: list[str] = []
    pos = s_start
    for v in slots:
        if s_start <= v.start and v.end <= start and ((v.start, v.end) in varying_ids or v.kind == TIME):
            prefix_parts += [text[pos:v.start], "\x02" if (v.start, v.end) in varying_ids else "\x03"]
            pos = v.end
    prefix_parts.append(text[pos:start])
    tail = _norm("".join(prefix_parts))[-120:]
    head = text[end:s_end]
    sentence = _norm(text[s_start:s_end])
    clause = _clause(sentence, len(_norm(text[s_start:start])))
    is_slot = any(s.start == start and s.end == end for s in slots)

    reading: _Reading | None = None
    mo = _TAIL_SYMBOL.search(tail)
    side = _TOUCH_SIDE.search(tail)
    if mo is not None:
        reading = _Reading(_SYMBOLS[mo["cmp"]], mo["cmp"], True)
    elif side is not None:
        reading = _Reading(UP if side["side"] == "high" else DOWN, f"{side['cmp']} ({side['side']})", False)
    else:
        mo = (_TAIL_WORD if is_slot else _TAIL_WORD_REF).search(tail)
        if mo is not None:
            direction, strong = _PHRASES[mo["cmp"]]
            reading = _Reading(direction, mo["cmp"], strong)
            before = tail[:mo.start()]
            if direction == BY and _TIME_UNIT_BEFORE.search(before):
                raise _Defer("time_unit")
        elif (at_time := _BY_AT_TIME.search(tail)) is not None:
            reading = _Reading(BY, f"{at_time['cmp']} <time> on", True)
        elif (between := _BETWEEN.search(tail)) is not None:
            if "\x02" in (between["start"] or between["start2"]):
                raise _Defer("between_varying")
            reading = _Reading(BY, "between ... and" if between["start"] is not None else "from ... through", True)
    post = _POSTFIX.match(head) or _POSTFIX_NOUN.match(head)
    plus = _PLUS.match(head) if kind == NUMBER else None
    if post is not None or plus is not None:
        raw = post["cmp"].lower() if post is not None else "+"
        p_cmp = "".join(raw.split()) if raw.startswith("(") else " ".join(raw.split())
        p_dir = _POSTFIX_DIRECTION.get(p_cmp, UP)
        on_side = p_cmp.startswith("(")  # "(High)" / "(Low)": which side a "hit" is on, no threshold word
        if reading is not None and reading.direction != p_dir:
            if reading.strong:
                raise _Defer("race_or_range" if reading.direction in (UP, DOWN) else "conflicting_directions")
            if reading.comparator not in _UP_TOUCH:  # only "hit" / "reach" take their side from after the value
                raise _Defer("conflicting_directions")
        if reading is None:
            reading = _Reading(p_dir, p_cmp, not on_side)
        elif not reading.strong:  # "hit $X or higher" (strict), "hit $X (Low)" (still a touch)
            reading = _Reading(p_dir, f"{reading.comparator} ... {p_cmp}", not on_side)
        elif on_side:
            raise _Defer("conflicting_directions")  # "above $X (Low)"
    elif _RANGE_AFTER.match(head):
        raise _Defer("race_or_range")
    elif kind == NUMBER:
        race = _RACE_AFTER.match(head)
        if race is not None and _races(slots, end + race.end(), unit):
            raise _Defer("race_or_range")
    if reading is None:
        raise _Defer("no_comparator")
    if kind == NUMBER:
        if reading.direction == BY:
            raise _Defer("number_under_by")
        if reading.comparator == "over" and _TIME_UNIT_AFTER.match(head):
            raise _Defer("time_unit")
        if _RANK.search(sentence):
            raise _Defer("rank")
    elif reading.direction != BY:
        raise _Defer("date_under_up_down")
    elif _PERSISTENCE.search(sentence):
        raise _Defer("persistence")
    elif _STATE.search(clause) and not _ANY_TIME.search(clause):
        raise _Defer("state_deadline")
    before, after = _marked_clause(text, s_start, s_end, start, end, slots, varying_ids)
    _gate(reading, kind, before, after)
    polarity = _polarity(clause, strict)
    if polarity < 0:
        if reading.direction == BY:
            raise _Defer("negation")  # the complement of a deadline is no deadline
        reading = _Reading(_FLIP[reading.direction], reading.comparator, reading.strong, -1)
    return reading


def _races(slots: Sequence[Slot], offset: int, unit: str) -> bool:
    """After "before" / "after": whether a value the varying one races against follows (a number,
    unless it is a bare year while the varying value has a unit). A date or text: no race."""
    nxt = next((s for s in slots if s.start >= offset), None)
    if nxt is None or nxt.start - offset > 2 or nxt.kind != NUMBER:
        return False
    year_like = (nxt.unit == "" and nxt.value is not None and nxt.value.is_integer() and 1900 <= nxt.value <= 2199
                 and len(nxt.raw) == 4)
    return not (year_like and unit != "")


# ---------------------------------------------------------------------------------- families


@dataclass
class _Family:
    skeleton: str
    positions: tuple[int, ...]
    # (member, varying value: (kind, value, units of the positions)); kind and value as in _key
    members: list[tuple[_Member, tuple[Any, ...]]]


def _value_groups(member: _Member) -> dict[tuple[Any, ...], tuple[int, ...]]:
    """Value (kind, value) -> its positions, for the values that occur in the question; number
    values whose positions mix two units (a bare number may sit next to its unit) are left out."""
    groups: dict[tuple[Any, ...], list[int]] = {}
    for pos, key in enumerate(member.keys):
        groups.setdefault(key[:2], []).append(pos)
    out: dict[tuple[Any, ...], tuple[int, ...]] = {}
    for value, poss in groups.items():
        if not any(member.flat[p][0] == _QUESTION for p in poss):
            continue
        units = {member.keys[p][2] for p in poss} - {""}
        if len(units) > 1:
            continue
        out[value] = tuple(poss)
    return out


def _families(members: Sequence[_Member]) -> list[_Family]:
    """Candidate families: members with one skeleton whose value vectors differ exactly at the
    positions of one value of each (``_value_groups``), with matching units there."""
    buckets: dict[str, list[_Member]] = {}
    for mem in members:
        buckets.setdefault(_skeleton(mem), []).append(mem)
    out: list[_Family] = []
    for skel, bucket in buckets.items():
        if len(bucket) < 2:
            continue
        fams: dict[tuple[Any, ...], _Family] = {}
        for mem in bucket:
            for value, poss in _value_groups(mem).items():
                pset = set(poss)
                outside = tuple(k for p, k in enumerate(mem.keys) if p not in pset)
                key = (poss, outside)
                fam = fams.get(key)
                if fam is None:
                    fams[key] = fam = _Family(skel, poss, [])
                fam.members.append((mem, (value[0], value[1], tuple(mem.keys[p][2] for p in poss))))
        out += [f for f in fams.values() if len(f.members) >= 2]
    return out


def _unit(units: Sequence[str]) -> str:
    """The unit of a value from the units of its positions ("" when every one is bare)."""
    return next((u for u in units if u), "")


def _check_kinds(fam: _Family, members: Sequence[tuple[_Member, tuple[Any, ...]]]) -> str:
    """The family's value kind (NUMBER or DATE, every member with a known value and the same
    units; never an ordinal: "3rd or higher" is a rank of at most 3). Raises ``_Defer``."""
    kinds = {key[0] for _, key in members}
    if kinds & {TIME, TIME + "?"}:
        raise _Defer("time_slot")
    if DATE + "?" in kinds:
        slot_of = [m.slots[m.flat[fam.positions[0]][0]][m.flat[fam.positions[0]][1]] for m, _ in members]
        if all(s.month is not None and s.day is not None and s.year is None for s in slot_of
               if s.value is None):
            raise _Defer("deadline_year_unknown")
        raise _Defer("date_unparsed")
    if len({key[2] for _, key in members}) > 1:
        raise _Defer("mixed_units")
    if any("ord" in key[2] for _, key in members):
        raise _Defer("rank")
    first = [m.slots[m.flat[fam.positions[0]][0]][m.flat[fam.positions[0]][1]] for m, _ in members]
    if all(_year_like(s) for s in first):
        raise _Defer("label_value")  # "more than 2024 levels", "the 2021 high": a year names the comparand
    (kind,) = kinds
    return kind


def _direction(fam: _Family, rep: _Member) -> tuple[str, list[str]]:
    """The family's direction and comparators, read on one member (the literal text is the same
    in every member). Raises ``_Defer``."""
    kind = rep.keys[fam.positions[0]][0]
    unit = _unit([rep.keys[p][2] for p in fam.positions])
    varying_by_field: dict[int, list[Slot]] = {}
    for p in fam.positions:
        fi, si = rep.flat[p]
        varying_by_field.setdefault(fi, []).append(rep.slots[fi][si])
    strict_readings: list[_Reading] = []
    other: list[_Reading] = []
    labels: list[_Reading] = []  # "↑" / "↓" group labels: must agree, but are no evidence for "reach"
    over_under = 0  # "Points O/U 9.5" in a strict field: a neutral line label (see below)
    for fi, varying in sorted(varying_by_field.items()):
        text = rep.fields[fi]
        slots = rep.slots[fi]
        for s in varying:
            if fi in _STRICT_FIELDS and _OVER_UNDER.search(text[:s.start]) and not text[s.end:].strip():
                _polarity(_norm(text), True)  # a negation in the label still defers
                over_under += 1
                continue
            if fi == _GROUP_TITLE:
                label = (text[:s.start] + text[s.end:]).strip()
                if label == "":
                    continue  # the value alone: a neutral label
                if label in _ARROW_LABEL:
                    labels.append(_Reading(_ARROW_LABEL[label], label, True))
                    continue
            reading = _read(text, s.start, s.end, slots, kind, fi in _STRICT_FIELDS, varying, unit)
            (strict_readings if fi == _QUESTION else other).append(reading)
    rules_refs = 0
    for fi, text in enumerate(rep.fields):
        if fi in _STRICT_FIELDS:
            continue
        for mo in _REFERENCE[kind].finditer(text):
            rules_refs += 1
            try:
                other.append(_read(text, mo.start(), mo.end(), rep.slots[fi], kind, False,
                                   varying_by_field.get(fi, []), unit))
            except _Defer as exc:
                raise _Defer("reference_unclear" if exc.reason == "no_comparator" else exc.reason) from None
    if not any(fi not in _STRICT_FIELDS for fi in varying_by_field) and not rules_refs:
        raise _Defer("no_rules_reading")
    if strict_readings:
        direction = strict_readings[0].direction
    elif over_under:
        # The question is only a line ("Rebounds O/U 7.5"): the rules decide, and only when they
        # state both sides - a strict Yes condition and its complement as the No condition
        # ('"Yes" if ... more than 7.5 ...', '"No" if ... 7.5 or fewer ...') - agreeing.
        if not (any(r.strong and r.polarity > 0 for r in other) and any(r.strong and r.polarity < 0 for r in other)):
            raise _Defer("no_comparator")
        direction = other[0].direction
    else:  # pragma: no cover - _value_groups keeps question values only
        raise _Defer("no_question_occurrence")
    readings = strict_readings + other
    if any(r.direction != direction for r in readings + labels):
        raise _Defer("conflicting_directions")
    if any(not r.strong for r in readings) and not any(r.strong for r in readings):
        raise _Defer("touch_without_direction")  # all readings share the direction here
    return direction, list(dict.fromkeys(r.comparator for r in readings))


def _check_dates(direction: str, ordered: Sequence[tuple[_Member, tuple[Any, ...]]]) -> None:
    """Rule 4 of the module docstring; raises ``_Defer``."""
    ends = [m.end for m, _ in ordered]
    if any(e is None for e in ends):
        raise _Defer("end_date_missing")
    known = [e for e in ends if e is not None]
    if direction in (UP, DOWN):
        if max(known) - min(known) >= LADDER_MIN_GAP:
            raise _Defer("end_dates_differ")
        return
    latest = known[0]
    for e in known[1:]:
        if latest - e >= LADDER_MIN_GAP:
            raise _Defer("end_dates_out_of_order")
        latest = max(latest, e)
    for (_, key), e in zip(ordered, known, strict=True):  # a deadline is a calendar day (any zone)
        if date.fromordinal(int(key[1])) > e.date() + timedelta(days=1):
            raise _Defer("deadline_after_end")


def _creation_window(rep: _Member, chain: Sequence[tuple[str, str]], members: Mapping[str, _Member]
                     ) -> dict[str, Any] | None:
    """verification["ladder"]["creation_window"] of a chunk (None: the rules start no window at
    market creation). ``chain``: (implying alias, implied alias) per link."""
    if not any(_CREATION.search(text) for text in rep.fields):
        return None
    created = {alias: (m.market.created_at or None) for alias, m in members.items()}
    unknown = sorted(alias for alias, m in members.items() if m.created is None)
    late = []
    for a, b in chain:
        ca, cb = members[a].created, members[b].created
        if ca is not None and cb is not None and cb > ca + CREATION_TOLERANCE:
            late.append(f"{b} was created after {a}")
    nested = not unknown and not late
    if nested:
        note = "every implied market was created no later than the market implying it (1 h tolerance)"
    elif unknown:
        note = f"creation time unknown for {', '.join(unknown)}"
    else:
        note = "; ".join(late)
    return {"nested": nested, "created": created, "note": note}


_EXPLAIN = {
    UP: "a higher threshold implies every lower one",
    DOWN: "a lower threshold implies every higher one",
    BY: "an earlier deadline implies every later one",
}


def _relationships(fam: _Family, direction: str, comparators: list[str], ordered: list[tuple[_Member, Any]],
                   events: Mapping[str, Event], max_size: int, family_id: str) -> list[Relationship]:
    rep = ordered[0][0]
    kind = rep.keys[fam.positions[0]][0]
    occurrences = []
    for p in fam.positions:
        fi, si = rep.flat[p]
        occurrences.append({"field": COMPARISON_FIELDS[fi] if fi < len(COMPARISON_FIELDS) else "clarification",
                            "field_index": fi, "slot_index": si})
    step = max_size - 1
    starts = list(range(0, max(1, len(ordered) - 1), step))
    rels: list[Relationship] = []
    for n, s in enumerate(starts):
        chunk = ordered[s:s + max_size]
        if len(chunk) < 2:
            continue
        markets = [m.market for m, _ in chunk]
        aliases = make_aliases(markets)
        alias_to_cid = {a: m.condition_id for a, m in zip(aliases, markets, strict=True)}
        by_alias = {a: m for a, (m, _) in zip(aliases, chunk, strict=True)}
        if direction == UP:
            chain = [(aliases[i + 1], aliases[i]) for i in range(len(aliases) - 1)]
        else:
            chain = [(aliases[i], aliases[i + 1]) for i in range(len(aliases) - 1)]
        constraints = [f"{a} -> {b}" for a, b in chain]
        values = {}
        for a, (m, _) in zip(aliases, chunk, strict=True):
            fi, si = m.flat[fam.positions[0]]
            values[a] = m.slots[fi][si].raw
        event_ids = {m.event_id for m in markets}
        cid_markets = {m.condition_id: m for m in markets}
        rel = Relationship(
            id=llm_relationship_id(alias_to_cid, constraints),
            kind=RelationshipKind.INTRA_EVENT if len(event_ids) == 1 else RelationshipKind.CROSS_EVENT,
            title="Ladder: " + skeleton(rep.market.question, rep.slots[_QUESTION]),
            markets=[RelationshipMarket(a, alias_to_cid[a]) for a in aliases],
            constraints=constraints,
            reasoning=(
                f"Code ladder ({direction.upper()}): the full rules texts of these markets are identical except for "
                f"one {kind} value, consistently substituted ({', '.join(values[a] for a in aliases)}), and every "
                f"occurrence of it is governed by a whitelisted comparator ({', '.join(comparators)}): "
                f"{_EXPLAIN[direction]}, so each market implies its neighbour."),
            status=RelationshipStatus.PROPOSED,
            source=SOURCE,
        )
        window = _creation_window(rep, chain, by_alias)
        notes = relationship_risk_notes(rel, cid_markets)
        if window is not None and not window["nested"]:
            notes.append(CREATION_UNKNOWN_NOTE if any(m.created is None for m in by_alias.values()) else CREATION_NOTE)
        rel.risks = list(dict.fromkeys(notes))
        rel.verification = {
            LADDER: {
                "slot": {"kind": kind, "unit": _unit(ordered[0][1][2]), "occurrences": occurrences},
                "direction": direction,
                "comparator": comparators,
                "values": values,
                "creation_window": window,
                "family": {"id": family_id, "size": len(ordered), "chunk": n + 1, "chunks": len(starts)},
            },
            "checks": {"problems": [], "risk_notes": list(rel.risks)},
            RULES_FINGERPRINTS: member_fingerprints(rel, cid_markets, events),
            NEGRISK_EVENT_MARKETS: negrisk_event_markets(rel, cid_markets, events),
        }
        rels.append(rel)
    return rels


def find_ladders(markets: Sequence[Market], events: Mapping[str, Event], settings: Settings, *,
                 now: datetime | None = None) -> LadderResult:
    """Code ladders among ``markets`` (``events``: event id -> Event) - see the module
    docstring. Pure: no I/O; the same input and ``now`` (default: the current UTC time; markets
    whose end date is before it are left out) give the same result. Relationships are PROPOSED,
    source ``SOURCE``, sorted by id; ``stats``: families found / deferred (by reason), links,
    markets covered, family sizes, markets left out (by reason)."""
    now = now or datetime.now(UTC)
    if now.tzinfo is None:
        now = now.replace(tzinfo=UTC)
    max_size = max(2, settings.discovery.max_ladder_size)
    excluded: Counter[str] = Counter()
    by_question: dict[str, list[Market]] = {}
    seen: set[str] = set()
    for m in sorted(markets, key=lambda m: m.condition_id):
        if m.condition_id in seen:
            continue
        seen.add(m.condition_id)
        why = ladder_candidate(m, events, settings, now)
        if why is not None:
            excluded[why] += 1
            continue
        by_question.setdefault(skeleton(m.question or ""), []).append(m)
    # One family has one full skeleton, so one question skeleton: the (long) rules texts of a
    # market whose question skeleton no other candidate shares are never looked at.
    members = [_member(m, events[m.event_id]) for ms in by_question.values() if len(ms) >= 2 for m in ms]

    deferred: Counter[str] = Counter()
    sizes: Counter[int] = Counter()
    directions: Counter[str] = Counter()
    kinds: Counter[str] = Counter()
    rels: dict[str, Relationship] = {}
    found = chunked = 0
    for fam in sorted(_families(members), key=lambda f: (f.skeleton, f.positions)):
        values = Counter(key for _, key in fam.members)
        if len(values) < 2:
            continue  # identical texts: no value varies (a duplicate of a real family is counted there)
        unique = [(m, key) for m, key in fam.members if values[key] == 1]
        if len(unique) < 2:
            deferred["duplicate_value"] += 1
            continue
        try:
            _check_kinds(fam, unique)
            ordered = sorted(unique, key=lambda mk: (float(mk[1][1]), mk[0].market.condition_id))
            direction, comparators = _direction(fam, ordered[0][0])
            _check_dates(direction, ordered)
        except _Defer as exc:
            deferred[exc.reason] += 1
            continue
        found += 1
        sizes[len(ordered)] += 1
        directions[direction] += 1
        family_id = hashlib.sha1((fam.skeleton + repr(fam.positions)).encode()).hexdigest()[:12]
        built = _relationships(fam, direction, comparators, ordered, events, max_size, family_id)
        chunked += len(built) > 1
        for rel in built:
            kinds[str(rel.kind)] += 1
            rels.setdefault(rel.id, rel)
    out = [rels[k] for k in sorted(rels)]
    covered = {rm.condition_id for r in out for rm in r.markets}
    stats = {
        "markets": len(seen),
        "candidates": sum(len(ms) for ms in by_question.values()),
        "compared": len(members),
        "excluded": dict(sorted(excluded.items())),
        "families_found": found,
        "families_deferred": sum(deferred.values()),
        "deferred": dict(sorted(deferred.items())),
        "directions": dict(sorted(directions.items())),
        "relationships": len(out),
        "kinds": dict(sorted(kinds.items())),
        "families_chunked": chunked,
        "links": sum(len(r.constraints) for r in out),
        "markets_covered": len(covered),
        "sizes": {str(k): v for k, v in sorted(sizes.items())},
    }
    return LadderResult(out, stats)


# ---------------------------------------------------------------------------------- catalog


def _event_markets(by_event: Mapping[str, Sequence[Market]], rel: Relationship,
                   markets: Mapping[str, Market]) -> dict[str, list[Market]]:
    ids = {markets[rm.condition_id].event_id for rm in rel.markets if rm.condition_id in markets}
    return {eid: list(by_event.get(eid, ())) for eid in sorted(ids) if eid}


def save_found(db: Database, settings: Settings, relationships: Sequence[Relationship], markets: Sequence[Market],
               events: Mapping[str, Event], report: LadderReport, *, dry_run: bool, what: str) -> None:
    """Save relationships found in code (``what``: "code ladder", "price link") PROPOSED and
    count them in ``report``: the deterministic checks, duplicates and re-proposals described in
    ``build_code_ladders``. ``markets``: the catalog's open markets."""
    by_cid = {m.condition_id: m for m in markets}
    by_event: dict[str, list[Market]] = {}
    for m in markets:
        by_event.setdefault(m.event_id, []).append(m)
    for rel in relationships:
        problems = check_relationship(rel, by_cid, settings, event_markets=_event_markets(by_event, rel, by_cid),
                                      events=events)
        if problems:
            report.check_failed += 1
            report.problems[rel.id] = problems
            continue
        old = db.get_relationship(rel.id)
        if not dry_run:  # this finder found it (provenance), whatever is stored already
            db.add_provenance(rel.id, rel.source)
        if old is not None:
            why = reverification_due(old, by_cid, events)
            if why is None:
                report.duplicates += 1
                report.held += old.status in _HOLD_STATUSES
                continue
            if not dry_run:
                rel.created_at = old.created_at
                rel.verification["status_notes"] = list(old.verification.get("status_notes") or [])
                _status_note(rel, RelationshipStatus.PROPOSED,
                             f"found again by the {what}s after {why} (was {old.status}); verified on demand")
                if not db.save_relationship(rel, expected_updated_at=old.updated_at):
                    current = db.get_relationship(rel.id)
                    report.errors.append(f"{what} {rel.id} changed while it was found again (now "
                                         f"{current.status if current is not None else 'gone'}); left as it is")
                    continue
                report.reproposed_ids.append(rel.id)
            report.reproposed += 1
            continue
        if dry_run:
            report.saved += 1
            continue
        if db.save_relationship(rel, insert_only=True):
            report.saved += 1
            report.saved_ids.append(rel.id)
        else:  # saved elsewhere meanwhile
            report.duplicates += 1


def build_code_ladders(db: Database, settings: Settings, *, dry_run: bool = False,
                       now: datetime | None = None) -> LadderReport:
    """Find the code ladders of the catalog (its open markets and all its events) and save the
    new ones PROPOSED. Each ladder first passes the pipeline's deterministic checks
    (``pipeline.check_relationship``); one that fails is not saved (counted in ``check_failed``,
    its problems in ``problems``) - a code ladder that fails them is a bug or a case the rules
    above missed, and a REJECTED row would turn an LLM proposal of the same chain into a
    duplicate.

    A ladder whose id is stored already is treated like an LLM re-proposal of it
    (``pipeline.reverification_due``): when the stored row's rules changed since it was checked,
    or automation suspended it (``check_rules_changes``, a template audit), the family found
    again in the current catalog is saved PROPOSED in place - its history kept, any approval
    dropped, compare-and-set against the row read (a change saved meanwhile wins: ``errors``) -
    and is verified on demand again (``reproposed``). A code ladder has no candidate group the
    pipeline could reopen, so this is how one suspended for a rules change comes back. Any other
    stored row - a person's suspension or rejection, a verifier's rejection, a retired one, an
    unchanged one - is a duplicate and never touched. ``dry_run``: nothing is written; ``saved``
    / ``reproposed`` count what would be saved."""
    report = LadderReport(dry_run=dry_run)
    events = {e.event_id: e for e in db.list_events(active_only=False)}
    markets = db.list_markets(active_only=True)
    result = find_ladders(markets, events, settings, now=now)
    report.families = int(result.stats["families_found"])
    report.relationships = len(result.relationships)
    report.deferred = dict(result.stats["deferred"])
    report.stats = result.stats
    save_found(db, settings, result.relationships, markets, events, report, dry_run=dry_run, what="code ladder")
    return report


def deferred_reasons() -> Iterable[tuple[str, str]]:
    """(reason, explanation) of every deferral reason, for reports."""
    return DEFER_REASONS.items()
