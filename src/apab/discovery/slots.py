"""Value slots: the numbers, dates and times in a market's text, found deterministically.

Shared primitives of the code ladders (``apab.discovery.ladders``: markets whose rules differ in
one slot) and the verdict templates (``apab.discovery.templates``: relationships whose rules are
identical up to slot values). Pure functions, no I/O; the same text always gives the same slots.

What is a slot (``find_slots``), in order of precedence - a span taken by an earlier kind is
never part of a later one, so a date's day and year digits and a time's digits are never number
slots:

1. **date** - ``kind="date"``:
   * ISO ``2026-11-12`` (the date part of ``2026-11-12T23:59:00Z`` too);
   * month name first: ``November 12, 2026``, ``Nov. 12 2026``, ``Nov 12``, ``Sept 3rd``;
   * day first: ``12 November 2026``, ``12th of Nov``;
   * month and year only: ``November 2026`` (``day`` None);
   * slash dates ``11/12/2026`` / ``11/12/26``: day/month order is ambiguous, so ``month``,
     ``day``, ``year`` and ``value`` are all None (never used for ordering).
   Month names: full, 3-letter abbreviations and "Sept", any case, an optional period after
   an abbreviation; "May" only capitalised ("May" / "MAY": "may" is a verb). A month name inside
   a word ("Novak", "Mayor") is not one. ``value`` is the proleptic Gregorian ordinal
   (``date.toordinal()``) of the date when its year, month and day are known and valid, else
   None (``infer_year`` can supply a missing year).
2. **time** - ``kind="time"``, ``value`` None: ``HH:MM`` with optional ``:SS`` (and fraction),
   optional AM/PM (``a.m.`` / ``p.m.`` too) and an optional zone word kept in ``raw`` (``11:59 PM
   ET``, ``12:00 UTC``, ``23:59:59Z``, ``UTC+3``), or an hour with AM/PM (``11 PM ET``). So
   ``11:59`` never becomes a number.
3. **number** - ``kind="number"``: optional sign (``+``, ``-``, ``−``; only where it cannot be a
   hyphen: not right after a letter, digit, ``.``, ``,``, ``)`` or ``]``), optional currency
   ``$`` / ``US$`` (before or after the sign), digits with optional ``,`` thousands groups and
   decimals (or ``.5``), an optional scale - attached ``k``/``K`` (1e3), ``m``/``M``/``mn`` (1e6),
   ``b``/``B``/``bn`` (1e9), ``t``/``T`` (1e12), or the words thousand / million / billion /
   trillion - and an optional unit: ``%`` / percent / per cent -> ``unit="%"``; ``¢`` / attached
   ``c`` / cent(s) -> ``"c"``; ``°`` (``°F`` / ``°C`` / degrees) -> ``"°"``, ``"°F"``, ``"°C"``;
   bps / bp / basis points -> ``"bps"``; an ordinal suffix (``12th``, ``1st``) -> ``"ord"``;
   a currency sign -> ``"$"`` (it wins over the other units). ``value`` is the signed, scaled
   value (``"$1.5B"`` -> 1.5e9, ``"(-5.5)"`` -> -5.5), computed exactly in decimal; ``sign`` is
   the sign of ``value`` (-1, 0, +1).

Numbers that are part of a word or a name are NOT slots (they stay literal text in the
skeleton): digits right after a letter (``Q3``, ``H5N1``, ``FY2026``), after a letter and a hyphen
(``COVID-19``), or followed by a letter that is no scale/unit (``5G``, ``3D``, ``100ms``), a
dotted version (``1.2.3``), and the number of a stock-index name (``S&P 500``, ``Nasdaq-100``,
``Russell 2000``, ``FTSE 100``, ``Nikkei 225``, ...: ``INDEX_NAMES``). Plain counts and levels are
slots: ``Top 10`` (10), ``2.5 goals`` (2.5), ``Game 7`` (7), a score ``2-0`` (2 and 0), a bare
year ``2026`` (a number: a date needs a month). Being conservative here costs a missed ladder
or template at worst; a wrong slot could pair texts that do not mean the same thing.

``skeleton`` replaces each slot by ``⟨N⟩`` / ``⟨D⟩`` / ``⟨T⟩``; literal ``⟨`` in the text are
doubled first, so no text can imitate a placeholder.
"""

from __future__ import annotations

import re
from collections.abc import Sequence
from dataclasses import dataclass, replace
from datetime import UTC, date, datetime
from decimal import Decimal, InvalidOperation
from functools import lru_cache

NUMBER = "number"
DATE = "date"
TIME = "time"
PLACEHOLDERS = {NUMBER: "⟨N⟩", DATE: "⟨D⟩", TIME: "⟨T⟩"}
YEAR_WINDOW_DAYS = 183  # infer_year: the inferred date must be at most this far from the reference


@dataclass(frozen=True)
class Slot:
    """One value in a text: ``text[start:end] == raw``."""

    kind: str  # NUMBER | DATE | TIME
    start: int
    end: int
    raw: str
    # number: the signed, scaled value; date: date.toordinal() when year, month and day are
    # known (and valid), else None; time: None.
    value: float | None
    year: int | None = None  # dates only
    month: int | None = None  # dates only (1-12)
    day: int | None = None  # dates only (1-31)
    unit: str = ""  # numbers only: "$", "%", "c" (cents), "°", "°F", "°C", "bps", "ord" or ""
    sign: int = 0  # numbers only: the sign of value (-1, 0, +1)


# --------------------------------------------------------------------------------------
# Patterns
# --------------------------------------------------------------------------------------

_MONTHS = {
    "january": 1, "february": 2, "march": 3, "april": 4, "may": 5, "june": 6, "july": 7, "august": 8,
    "september": 9, "october": 10, "november": 11, "december": 12,
    "jan": 1, "feb": 2, "mar": 3, "apr": 4, "jun": 6, "jul": 7, "aug": 8, "sep": 9, "sept": 9, "oct": 10,
    "nov": 11, "dec": 12,
}
_MONTH_WORDS = sorted((m for m in _MONTHS if m != "may"), key=lambda m: (-len(m), m))
# A month name as a whole word ("Novak", "Mayor" are not months); "May" only capitalised.
_MONTH = (r"(?<![^\W\d_])(?P<mon>(?i:" + "|".join(_MONTH_WORDS) + r")|May|MAY)(?![^\W\d_])\.?")
# Leading lookaheads below only make the scan fast (a position is rejected on its first character).
_MONTH_FIRST = r"(?=[JFMASONDjfmasond])"
_YEAR = r"(?P<year>(?:19|20|21)\d{2})(?!\d)"
_ORD = r"(?:st|nd|rd|th)"
# Before a day / number that starts a slot: not inside a word or number.
_FREE = r"(?<![\w.,\x00\x01])(?<![^\W\d_]-)"

_ISO_DATE = re.compile(r"(?=\d)(?<![\w\x00\x01-])(?P<year>\d{4})-(?P<m>\d{2})-(?P<day>\d{2})(?![\d\x00])")
_SLASH_DATE = re.compile(r"(?=\d)(?<![\w/.\x00\x01])\d{1,2}/\d{1,2}/(?:\d{4}|\d{2})(?![\w/])")
_MONTH_DAY = re.compile(
    _MONTH_FIRST + _MONTH + r"\s*(?P<day>\d{1,2})" + _ORD + r"?(?![\w:]|,\d{3}(?!\d)|\.\d)"
    r"(?:,?\s*" + _YEAR + r"(?![\w:]))?")
_DAY_MONTH = re.compile(
    r"(?=\d)" + _FREE + r"(?<![$+\-−])(?P<day>\d{1,2})" + _ORD + r"?\s+(?:of\s+)?" + _MONTH
    + r"(?:,?\s+" + _YEAR + r"(?![\w:]))?")
_MONTH_YEAR = re.compile(_MONTH_FIRST + _MONTH + r",?\s+" + _YEAR + r"(?![\w:])")
_ANY_MONTH = re.compile(_MONTH_FIRST + _MONTH)  # every month-name date contains one

_ZONE = (r"(?:\s*(?:Z(?![\w])|(?:ET|EST|EDT|PT|PST|PDT|CT|CST|CDT|MT|MST|MDT|UTC|GMT|BST|CET|CEST|EET|EEST|IST|"
         r"JST|KST|HKT|SGT|AEST|AEDT|AET)(?![^\W\d_])(?:[+\-]\d{1,2}(?::?\d{2})?)?))?")
_AMPM = r"(?P<ampm>[AaPp]\.?[Mm]\.?(?![^\W\d_]))"
_CLOCK = re.compile(
    r"(?=\d)(?:(?<=\x00T)|(?<![\w:.\x00\x01]))(?P<h>\d{1,2}):(?P<min>\d{2})(?::\d{2}(?:\.\d+)?)?(?![\d:])"
    r"(?:\s*" + _AMPM + r")?" + _ZONE)
_HOUR = re.compile(r"(?=\d)(?<![\w:.,\x00\x01])(?P<h>\d{1,2})\s?" + _AMPM + _ZONE)

# The first character of a number slot (its sign, its currency or its first digit) must not be
# inside a word or another number: the lookbehind sits on whichever of them comes first.
_NOT_AFTER = r"(?<![\w.,\x00\x01$])"
_NUMBER = re.compile(
    r"(?=[+\-−$U.\d])(?:(?<![\w.,\x00\x01$)\]])(?P<sign>[+\-−]))?"
    r"(?:(?(sign)|" + _NOT_AFTER + r")(?P<cur>(?:US)?\$)(?P<sign2>[+\-−])?)?"
    r"(?(sign)|(?(cur)|" + _NOT_AFTER + r"(?<![^\W\d_]-)))"
    r"(?P<num>\d{1,3}(?:,\d{3})+(?:\.\d+)?|\d+(?:\.\d+)?|\.\d+)"
    r"(?:(?P<suf>mn|bn|[kKmMbBtT])(?![^\W_])|\s?(?P<sufw>(?i:thousand|million|billion|trillion))(?![^\W_]))?"
    r"(?:\s?(?P<unitw>(?i:percent|per\s+cent|cents?|basis\s+points|bps|bp|degrees))(?![^\W_])"
    r"|(?P<pct>\s?%)|(?P<cent>¢)|(?P<c>c)(?![^\W_])|(?P<deg>\s?°\s?(?P<degu>[FC])?)(?![^\W_])"
    r"|(?P<ord>" + _ORD + r")(?![^\W_]))?"
    r"(?![^\W_]|\.\d)")

_DIGIT = re.compile(r"\d")
_SCALES = {"k": 3, "thousand": 3, "m": 6, "mn": 6, "million": 6, "b": 9, "bn": 9, "billion": 9, "t": 12,
           "trillion": 12}
_WORD_UNITS = {"percent": "%", "per cent": "%", "cent": "c", "cents": "c", "basis points": "bps", "bps": "bps",
               "bp": "bps", "degrees": "°"}

# Stock-index names that end in a number: the number is part of the name, never a slot.
INDEX_NAMES = re.compile(
    r"(?=[SsRrNnFfCcDdEeAa])(?<![^\W\d_])(?:(?i:S&P)\s?(?:500|400|600|100)|(?i:Russell)\s(?:1000|2000|3000)|(?i:Nasdaq)[\s-]?100"
    r"|(?i:FTSE)\s(?:100|250)|(?i:Nikkei)\s225|(?i:CAC)\s40|(?i:DAX)\s40|(?i:Euro\s?Stoxx)\s50"
    r"|(?i:Stoxx)\s600|(?i:ASX)\s200)(?![\w.,]\d|\d)")


def _mask(text: str, spans: Sequence[tuple[int, int]], fill: str) -> str:
    """``text`` with each (start, end) span of ``spans`` (ascending, non-overlapping) overwritten
    by ``fill`` characters: the same length, so positions stay valid."""
    if not spans:
        return text
    parts: list[str] = []
    pos = 0
    for s, e in spans:
        parts += (text[pos:s], fill * (e - s))
        pos = e
    parts.append(text[pos:])
    return "".join(parts)


def _date_value(year: int | None, month: int | None, day: int | None) -> float | None:
    if year is None or month is None or day is None:
        return None
    try:
        return float(date(year, month, day).toordinal())
    except ValueError:  # Feb 30, Apr 31, ...
        return None


def _month_of(name: str) -> int:
    return _MONTHS[name.lower()]


def _date_slots(text: str) -> list[Slot]:
    """Date slots in ``text`` (patterns by precedence; a later pattern never overlaps an earlier
    match)."""
    out: list[Slot] = []
    masked = text

    def take(pattern: re.Pattern[str], build) -> None:
        nonlocal masked
        spans = []
        for m in pattern.finditer(masked):
            slot = build(m)
            if slot is not None:
                out.append(slot)
                spans.append((m.start(), m.end()))
        masked = _mask(masked, spans, "\x00")

    def iso(m: re.Match[str]) -> Slot | None:
        y, mo, d = int(m["year"]), int(m["m"]), int(m["day"])
        if not (1 <= mo <= 12 and 1 <= d <= 31):
            return None
        return Slot(DATE, m.start(), m.end(), m.group(), _date_value(y, mo, d), y, mo, d)

    def slash(m: re.Match[str]) -> Slot:
        return Slot(DATE, m.start(), m.end(), m.group(), None)

    def named(m: re.Match[str]) -> Slot | None:
        groups = m.groupdict()
        d = int(groups["day"]) if groups.get("day") else None
        if d is not None and not 1 <= d <= 31:
            return None
        y = int(groups["year"]) if groups.get("year") else None
        mo = _month_of(groups["mon"])
        return Slot(DATE, m.start(), m.end(), m.group(), _date_value(y, mo, d), y, mo, d)

    # Each pattern needs its marker somewhere in the text ("-", "/", a month name): without it the
    # pattern cannot match, so its scan is skipped (same result, faster on long rules texts).
    if "-" in text:
        take(_ISO_DATE, iso)
    if "/" in text:
        take(_SLASH_DATE, slash)
    if _ANY_MONTH.search(text):
        take(_MONTH_DAY, named)
        take(_DAY_MONTH, named)
        take(_MONTH_YEAR, named)
    return out


def _time_slots(masked: str) -> list[Slot]:
    out: list[Slot] = []
    for pattern in (_CLOCK, _HOUR):
        spans = []
        for m in pattern.finditer(masked):
            h = int(m["h"])
            minute = int(m["min"]) if pattern is _CLOCK else 0
            if m["ampm"] is not None and not 1 <= h <= 12:
                continue
            if not (minute <= 59 and (h <= 23 or (h == 24 and minute == 0))):
                continue
            raw = m.group().rstrip()
            out.append(Slot(TIME, m.start(), m.start() + len(raw), raw, None))
            spans.append((m.start(), m.start() + len(raw)))
        masked = _mask(masked, spans, "\x00")
    return out


def _number_slot(m: re.Match[str]) -> Slot | None:
    try:
        magnitude = Decimal(m["num"].replace(",", ""))
    except InvalidOperation:  # pragma: no cover - the pattern only matches decimal digits
        return None
    scale = m["suf"] or m["sufw"]
    if scale:
        magnitude = magnitude.scaleb(_SCALES[scale.lower()])
    negative = m["sign"] in ("-", "−") or m["sign2"] in ("-", "−")
    value = float(-magnitude if negative else magnitude)
    if value == 0:
        value = 0.0  # no negative zero
    if m["cur"]:
        unit = "$"
    elif m["unitw"]:
        unit = _WORD_UNITS[" ".join(m["unitw"].lower().split())]
    elif m["pct"]:
        unit = "%"
    elif m["cent"] or m["c"]:
        unit = "c"
    elif m["deg"]:
        unit = "°" + (m["degu"] or "")
    elif m["ord"]:
        unit = "ord"
    else:
        unit = ""
    sign = (value > 0) - (value < 0)
    return Slot(NUMBER, m.start(), m.end(), m.group(), value, unit=unit, sign=sign)


# --------------------------------------------------------------------------------------
# API
# --------------------------------------------------------------------------------------


def find_slots(text: str) -> list[Slot]:
    """Every number, date and time slot of ``text``, non-overlapping, left to right (see the
    module docstring for what counts). Deterministic. About 0.25 microseconds per character;
    the results of the last ``FIND_CACHE_SIZE`` distinct texts are cached (an event's
    description repeats in every market of the event), so callers need no cache of their own."""
    return list(_find_slots(text or ""))


FIND_CACHE_SIZE = 8192


@lru_cache(maxsize=FIND_CACHE_SIZE)
def _find_slots(text: str) -> tuple[Slot, ...]:
    if not _DIGIT.search(text):
        return ()  # every slot has a digit
    dates = _date_slots(text)
    # _mask needs ascending spans; ``dates`` is in pattern order (a day-first date can come before
    # a month-first one), so sort them, else a later pattern's earlier date stays unmasked.
    masked = _mask(text, sorted((s.start, s.end) for s in dates), "\x00")
    names =[(m.start(), m.end()) for m in INDEX_NAMES.finditer(masked)]
    masked = _mask(masked, names, "\x01")  # a name's number: a "word" character, not a slot
    times = _time_slots(masked)
    masked = _mask(masked, sorted((s.start, s.end) for s in times), "\x00")  # clock and hour times: sort
    numbers = [s for m in _NUMBER.finditer(masked) if (s := _number_slot(m)) is not None]
    return tuple(sorted(dates + times + numbers, key=lambda s: s.start))


def skeleton(text: str, slots: Sequence[Slot] | None = None) -> str:
    """``text`` with each slot replaced by its placeholder (``PLACEHOLDERS``: ``⟨N⟩``, ``⟨D⟩``,
    ``⟨T⟩``) and whitespace normalised (runs collapsed to one space, ends stripped). Every literal
    ``⟨`` of the text is doubled first, so a text that contains a placeholder-like string never
    has the skeleton of a text with a slot there. ``slots``: the slots of ``text`` (by default
    ``find_slots(text)``); they must not overlap."""
    text = text or ""
    if slots is None:
        slots = find_slots(text)
    parts: list[str] = []
    pos = 0
    for s in sorted(slots, key=lambda s: s.start):
        if s.start < pos:
            raise ValueError(f"overlapping slots at {s.start}")
        parts.append(text[pos:s.start].replace("⟨", "⟨⟨"))
        parts.append(PLACEHOLDERS[s.kind])
        pos = s.end
    parts.append(text[pos:].replace("⟨", "⟨⟨"))
    return " ".join("".join(parts).split())


def _reference_date(reference_iso: str | None) -> date | None:
    if not reference_iso:
        return None
    try:
        dt = datetime.fromisoformat(reference_iso.strip().replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is not None:
        dt = dt.astimezone(UTC)
    return dt.date()


def infer_year(slot: Slot, reference_iso: str | None) -> Slot:
    """``slot`` with the year that puts its date closest to ``reference_iso`` (a market's
    ``end_date``; its UTC calendar day), when that date is at most ``YEAR_WINDOW_DAYS`` (183)
    days away: ``year`` and ``value`` set. Returned unchanged when it is not a date, already has
    a year, lacks a month or day, the reference is missing or unparseable, the nearest valid date
    is farther away, or two years are equally near (ambiguous). Only the reference's year and
    its neighbours are tried (Feb 29 only in leap years)."""
    if slot.kind != DATE or slot.year is not None or slot.month is None or slot.day is None:
        return slot
    ref = _reference_date(reference_iso)
    if ref is None:
        return slot
    best: list[tuple[int, int]] = []  # (distance in days, year)
    for y in (ref.year - 1, ref.year, ref.year + 1):
        try:
            d = date(y, slot.month, slot.day)
        except ValueError:
            continue
        best.append((abs((d - ref).days), y))
    if not best:
        return slot
    best.sort()
    dist, year = best[0]
    if dist > YEAR_WINDOW_DAYS or (len(best) > 1 and best[1][0] == dist):
        return slot
    return replace(slot, year=year, value=_date_value(year, slot.month, slot.day))
