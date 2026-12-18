"""Price links: implications between crypto price markets of different series, found in code.

Polymarket's crypto price markets are written from a handful of fixed rule templates over one
data source, the Binance 1-minute candles of a trading pair. A market whose whole rules text is
one of those templates states one of four things about one pair (a *statement*):

* **reach** - some candle in a window W has a High >= X ("Will Bitcoin reach $100,000 in November?");
* **dip** - some candle in W has a Low <= X ("Will Bitcoin dip to $50,000 in November?");
* **above** - the candle closing at a moment T (noon ET of a day) has a Close > X;
* **range** - that Close lies in a bracket from LO to HI of a negRisk list ("between $70,000 and
  $72,000", "less than $66,000", "greater than $84,000").

Statements of one event with the same kind and the same window (or moment) form a *series* - a
ladder the code ladders (``apab.discovery.ladders``) already chain. This module links statements
of DIFFERENT series of the same pair, which the code ladders cannot (the texts differ in more
than one value) and where the LLM proposers found about half of what a strong model finds
(``benchmarks/coverage/README.md``). With W1 inside W2 and T inside W (``_inside``, ``_holds``):

    reach(X, W1) -> reach(X', W2)    for X' <= X      (the same candle is in W2)
    dip(X, W1)   -> dip(X', W2)      for X' >= X
    above(X, T)  -> reach(X', W)     for X' <= X      (High >= Close > X)
    above(X, T) or dip(X', W)        for X' >= X      (not above: Low <= Close <= X)
    above(X, T)  -> above(X', T)     for X' <= X      (two events about the same candle)
    range(LO, HI, T) -> reach(X', W) for X' <= LO     (Close >= LO)
    range(LO, HI, T) -> dip(X', W)   for X' >= HI     (Close <= HI)
    range(LO, HI, T) -> above(X', T) for X' <  LO     (strictly: a Close of exactly LO is in the
                                                       bracket and not above LO)
    range(LO, HI, T) -> not above(X', T) for X' >= HI

An "above" market and the brackets of the same candle get more than pairwise links when the
brackets present form an unbroken chain (each upper bound the next lower bound) to an open end
(``_covers``): above X implies that one of the brackets reaching above X wins, and not above X
that one of the brackets starting at or below X wins. Each direction is its own relationship
(the "above" market, its chain, "at most one of the chain", the cover and the pairwise links of
that direction), so neither claims that some bracket must win.

Whether a bracket holds its own bounds is never used: every rule holds for both readings. A
bracket's lower bound is used only where a neighbouring bracket ends there (in a list with gaps
the tie-break rule lets a bracket win with a Close below its lower bound). Only
the tightest link of each statement into a series is written (the nearest threshold); the looser
ones follow through the target series' own ladder. Each pair of series with links becomes one
PROPOSED relationship (more when it has over ``MAX_LINK_MARKETS`` markets) (source ``SOURCE`` = "code:price"), checked by the pipeline's deterministic
checks and verified on demand like every other proposal. Nothing here is traded.

Soundness first, as in the code ladders - a wrong link loses money, a missed one costs nothing:

1. The WHOLE rules text must be known (``_read``): the first sentence must be one of the
   templates below word for word (quotes and white space aside), and every sentence after it one
   of the fixed harmless ones (``_REST``: "Otherwise ... No", the resolution source, "prices from
   other exchanges ... will not be considered", price precision). One unknown sentence defers
   the market (``unknown_clause``); the chart settings in the source sentence are a closed list
   too. Markets with a clarification defer, and so does an event whose own description is
   anything but this market's rules, the event's title or a title question of a fixed form
   about the same asset ("What price will Bitcoin hit before 2027?").
2. Pair: base and quote must be the same in the statement and in every later mention. Spot and
   perpetual futures are different pairs, told apart by the resolution source (a Binance
   /futures/ chart is the perpetual, whether or not the text says "perpetual futures"; the words
   over a /trade/ chart defer). The sentence "prices from other exchanges, different trading
   pairs, or spot markets will not be considered" is boilerplate found over spot charts too; the
   chart in the resolution source decides.
3. Thresholds come from the question, which must be one of the fixed question forms
   (``_Q_HIT``, ``_Q_CLOSE``), name the asset of the rules (``_check_asset``) and agree with the
   rules (reach / hit with High, dip with Low, a price written in the rules, the arrow and number
   of the group label). A bracket must belong to a negRisk event and carry the tie-break
   sentence; a reach / dip or "above" market must not.
4. Windows: explicit dates in the rules, or the month / day / date range / year "specified in the
   title" taken from the question; a date without a year gets the year that puts the window's
   end within ``END_TOLERANCE`` of the market's end date, and every computed end must be that
   close to it (``end_date_mismatch`` otherwise). Clock times other than 12:00 AM to 11:59 PM ET
   (noon for a close) are not templates. Window bounds name candles by their open time, so the
   candle that closes at noon is in a window only if the window has started by 11:59.
5. Windows that start "at the creation of this market" (or rules saying earlier price action does
   not count) start somewhere between ``CREATION_BEFORE`` before and ``CREATION_AFTER`` after
   ``Market.created_at``, and not after ``now`` (the market exists); W1 is inside W2 only if W1's
   earliest possible start is not before W2's latest possible one. A creation window of a named
   period (a month, a date range, "in <year>") created before the period began may or may not
   count the days before it: its latest possible start is the period's. An unknown creation time
   defers. That a market still open has not been triggered yet is never assumed: a reach market
   whose price was hit before the other window started would make such a link false.

Stock prices (Pyth). The US-stock markets are written from fixed templates too, over the Pyth
1-minute candles of a ticker during the regular trading hours of its exchange, and are read the
same way (``_read_stock``; the pair is "Pyth TICKER"):

* **reach / dip** - "hit (HIGH) $X" / "hit (LOW) $X" "Week of <Monday>" or "in <month>": some
  regular-hours candle after the market's creation and inside the week (Monday to Friday) or the
  month has a High >= X / a Low <= X;
* **range** - the brackets of "closes week of <Monday> at ___": the Close of the last
  regular-hours candle of the week's final trading day. Which day that is (a holiday can move it)
  is not known, so the close counts as inside a window only when the whole week is.

The links are the ones above (a week's "hit" inside the month's, a weekly close in a bracket
against the week's and the month's "hit" lists), with three cautions an adversarial review asked
for. The rules adjust target prices for a stock split "during the listed time frame", so a list
listed before a split and one listed after it are on different price bases: two stock series
are linked only when their price ranges overlap or nearly do (``_same_base``; a 2:1 split moves
a ladder clear of the other, a 3:2 split may not), and a risk note says so (``STOCK_NOTE``). When Pyth fails late on the final
day the close falls back to the last valid Pyth price and the hit markets to the exchange's
official high / low, which can differ by cents: a bracket is linked only to hit prices at least
``STOCK_MARGIN`` beyond its bound. And the links assume the stock trades during the week. The "closes above X" stock markets resolve 50-50
when the stock does not trade that day, which the other markets do not: they are not read (an
implication into or out of a market that alone can resolve 50-50 is not safe), and neither are
the commodity, index and currency markets on Pyth (other sessions, other fallback sources).

``find_price_links`` is pure; ``build_price_links`` loads the catalog and saves through the same
path as the code ladders (``ladders.save_found``). ``run_discovery`` runs it at the start of
every run when ``discovery.code_price_links``.
"""

from __future__ import annotations

import calendar
import hashlib
import re
from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal, InvalidOperation
from typing import Any
from zoneinfo import ZoneInfo

from apab.config import Settings
from apab.discovery.candidates import candidate_market
from apab.discovery.ladders import LadderReport, LadderResult, save_found
from apab.discovery.negrisk import make_aliases
from apab.discovery.pipeline import (
    NEGRISK_EVENT_MARKETS,
    RULES_FINGERPRINTS,
    llm_relationship_id,
    member_fingerprints,
    negrisk_event_markets,
    relationship_risk_notes,
)
from apab.models import Event, Market, Relationship, RelationshipKind, RelationshipMarket, RelationshipStatus
from apab.storage.db import Database

SOURCE = "code:price"
PRICE = "price"  # key in Relationship.verification
REACH, DIP, ABOVE, RANGE = "reach", "dip", "above", "range"
ET = ZoneInfo("America/New_York")
CANDLE = timedelta(minutes=1)
CREATION_BEFORE = timedelta(hours=1)  # a creation window may have started this long before Market.created_at
CREATION_AFTER = timedelta(hours=24)  # ... or this long after it
CREATION_CLUSTER = timedelta(hours=1)  # creation windows of one event this close together are one series
# Markets per relationship: the members of two series are not chained to each other inside it, so
# its feasible worlds grow like 2^n and strategy.max_states (20,000) allows about 14.
MAX_LINK_MARKETS = 14
END_TOLERANCE = timedelta(hours=36)  # a computed window end / close time must be this near the market's end date
CREATION_NOTE = ("a window of this relationship starts at market creation; the link assumes it had started by "
                 "one day after the market's recorded creation time")

DEFER_REASONS = {
    "not_candidate": "not tradeable, taker-delayed, a placeholder or 'Other'",
    "event_missing": "its event is not in the catalog",
    "event_closed": "its event is closed",
    "ended": "past its end date",
    "clarified": "Polymarket published a clarification for it",
    "unknown_statement": "its first rules sentence is none of the templates",
    "unknown_window": "the window in its rules is none of the known forms",
    "unknown_clause": "a later rules sentence is not one of the known harmless ones",
    "pair_mismatch": "its rules name two different trading pairs",
    "source_mismatch": "the resolution source sentence is missing or names another price than the statement",
    "side_mismatch": "High / Low and the comparator in its rules do not go together",
    "unknown_question": "its question is none of the known forms",
    "question_mismatch": "question and rules disagree (direction, price, date or the group label)",
    "no_end_date": "it has no end date",
    "end_date_mismatch": "the window end computed from its text is not near its end date",
    "creation_unknown": "its window starts at market creation and the creation time is unknown",
    "event_description": "its event's description is neither its own rules nor a plain title",
    "not_a_bracket_list": "a price bracket outside a negRisk event (nothing says at most one bracket wins)",
    "fifty_fifty": "a stock market that resolves 50-50 when the stock does not trade (the markets it would link to do not)",
}

_MONTHS = {name.lower(): i for i, name in enumerate(calendar.month_name) if name}
_MONTH = "(?:" + "|".join(calendar.month_name[1:]) + ")"
_NUM = r"\d[\d,]*(?:\.\d+)?"


def _pair_re(n: int) -> str:
    """A trading pair as the rules write it: "BTC/USDT", "Bitcoin (BTC/USDT)", "HYPEUSDT",
    "Hyperliquid (HYPE/USDT perpetual futures)". Group names carry ``n``."""
    core = rf"(?P<base{n}>[A-Z0-9]{{2,10}}?)/?(?P<quote{n}>USDT|BTC)(?P<perp{n}> perpetual futures)?"
    return (rf"(?:(?P<name{n}>[A-Z][\w.]*(?: [A-Z][\w.]*)?) \({core}\)|"
            rf"{core.replace(str(n) + '>', str(n) + 'b>')})")


def _pair_of(m: re.Match[str], n: int) -> tuple[str, bool, str]:
    """(BASE/QUOTE, the words "perpetual futures" follow it, the name written before it or "")."""
    g = m.groupdict()
    base = g.get(f"base{n}") or g.get(f"base{n}b")
    quote = g.get(f"quote{n}") or g.get(f"quote{n}b")
    perp = g.get(f"perp{n}") or g.get(f"perp{n}b")
    return f"{base}/{quote}", bool(perp), g.get(f"name{n}") or ""


_HIT = re.compile(
    rf"This market will (?:immediately )?resolve to Yes if any Binance 1[- ]minute candle for {_pair_re(0)} "
    r"(?P<window>[^.]+?),? has a final (?P<side>High or Low|High|Low) price "
    r"(?P<cmp>equal to or greater than|equal to or lower than|"
    r"equal to or beyond \(above for ↑ High [Pp]rices, below for ↓ Low [Pp]rices\)) "
    rf"(?P<ref>the price specified in the title|the listed price|\$?{_NUM})\.(?: |$)")
_CLOSE_AT = (rf"Binance 1 minute candle for {_pair_re(0)} closing at 12:00 in the ET timezone \(noon\) on the date "
             "specified in the title")
_ABOVE = re.compile(rf"This market will resolve to Yes if the {_CLOSE_AT} has a final Close price higher than the "
                    r"price specified in the title\.(?: |$)")
_RANGE = re.compile(rf"This market will resolve according to the final Close price of the {_CLOSE_AT}\.(?: |$)")

_DT = rf"(?:{_MONTH}) \d{{1,2}},? \d{{4}},? \d{{1,2}}:\d{{2}}"
_ZONE = r"(?: in the ET timezone| ET)"
_FULL_DAY = r"from (?:12|00):00 AM ET on the first {0} to 11:59 PM ET on the last"
_CREATION = r"(?:from|between) the creation of this market"
# (window form, starts at market creation, regex) - the window text between the pair and "has a final"
_WINDOWS: tuple[tuple[str, bool, re.Pattern[str]], ...] = tuple((k, c, re.compile(p)) for k, c, p in (
    ("month", False, r"during the month specified in the title \(" + _FULL_DAY.format("day") + r"\)"),
    ("month", True, _CREATION + r" through 11:59 PM ET on the last day of the month specified in the title"),
    ("range", False, r"during the (?:date range specified in the title|specified date range) \("
     + _FULL_DAY.format("date") + r"\)"),
    ("range", True, _CREATION + r" through 11:59 PM ET on the last day of the date range specified in the title"),
    ("day", False, r"on the date specified in the title, between 12:00 AM ET and 11:59 PM ET"),
    ("date", True, _CREATION + r" until 11:59 PM ET on the date specified in the title"),
    ("year", True, _CREATION + r" through 11:59 PM ET on the last day of the year specified in the title"),
    ("explicit", False, rf"between (?P<start>{_DT}) and (?P<end>{_DT}){_ZONE}"),
    ("explicit", True, rf"{_CREATION} and (?P<end>{_DT}){_ZONE}"),
))

_SOURCE = re.compile(
    rf"The resolution source for this market is Binance, specifically the {_pair_re(1)} "
    r"(?P<sside>High and Low|High or Low|High|Low|Close) prices (?:currently )?available at:? "
    r"https://www\.binance\.com/[a-z]+/(?P<venue>trade|futures)/(?P<ubase>[A-Z0-9]+?)_?(?P<uquote>USDT|BTC),? "
    r"with (?:1m and Candles selected|the chart settings on 1m for one-minute candles selected|"
    r"the chart set to 1m \(one-minute candles\)|the chart settings on 1m candles selected|"
    r"the chart settings on 1m \(one-minute candles\) selected) on the top bar\.(?: |$)")
_TIE = re.compile(r"If the reported value falls exactly between two brackets, then this market will resolve to the "
                  r"higher range bracket\.(?: |$)")
_PRIOR = re.compile(r"Price action before this market's creation will not be considered\.(?: |$)")
_REST: tuple[re.Pattern[str], ...] = (
    re.compile(r"Otherwise,? (?:this|the) market will resolve to No\.(?: |$)"),
    _PRIOR,
    _SOURCE,
    re.compile(rf"Please note that the outcome of this market depends solely on the price data from the Binance "
               rf"{_pair_re(1)}(?: trading)? pair\.(?: |$)"),
    re.compile(r"Prices from other exchanges,(?: different)? trading pairs, or spot markets will not be considered"
               r"(?: for the resolution of this market)?\.(?: |$)"),
    re.compile(rf"Only the Binance {_pair_re(1)} price feed will be used\.(?: |$)"),
    re.compile(rf"Please note that this market is about the price according to Binance {_pair_re(1)}, not according "
               r"to other (?:exchanges or trading pairs|sources or spot markets)\.(?: |$)"),
    re.compile(r"Price precision is determined by the number of decimal places in the source\.(?: |$)"),
    _TIE,
)

_Q_HIT = re.compile(rf"Will (?P<asset>.+?) (?P<verb>reach|hit|dip to) \$?(?P<price>{_NUM})(?P<scale>k)? (?P<when>.+)\?")
_Q_CLOSE = re.compile(
    rf"Will the price of (?P<asset>.+?) be (?:(?P<above>above) \$(?P<price>{_NUM})|between \$(?P<lo>{_NUM}) and "
    rf"\$(?P<hi>{_NUM})|(?P<edge>less than|greater than) \$(?P<bound>{_NUM})) on (?P<when>.+)\?")
_WHEN: tuple[tuple[str, re.Pattern[str]], ...] = tuple((k, re.compile(p)) for k, p in (
    ("month", rf"in (?P<m>{_MONTH})"),
    ("year", r"in (?P<y>\d{4})"),
    ("day", rf"(?:on )?(?P<m>{_MONTH}) (?P<d>\d{{1,2}})"),
    ("date", rf"by (?P<m>{_MONTH}) (?P<d>\d{{1,2}}), (?P<y>\d{{4}})"),
    ("range", rf"(?P<m>{_MONTH}) (?P<d>\d{{1,2}})-(?:(?P<m2>{_MONTH}) )?(?P<d2>\d{{1,2}})"),
))
_LABEL_ARROW = re.compile(rf"(?P<arrow>[↑↓]) (?P<price>{_NUM})")
_TITLE_ONLY = re.compile(
    rf"(?:What price will (?P<asset>[\w./ ]{{1,40}}?)(?: \((?P<ticker>[A-Z0-9]{{2,10}})\))? hit (?:in {_MONTH}|(?:in|before) \d{{4}}|on {_MONTH} \d{{1,2}}|"
    rf"{_MONTH} \d{{1,2}}-(?:{_MONTH} )?\d{{1,2}})|When will (?P<asset2>[\w./ ]{{1,40}}?) hit \$?{_NUM}k?)\?")
_QUICK = re.compile(r"Binance 1[- ]minute candle")


# Names a question may use for a pair's base besides the ticker and the name the rules write
# before the pair ("Bitcoin (BTC/USDT)"). A question naming anything else defers.
_ASSET_NAMES = {
    "BTC": "Bitcoin", "ETH": "Ethereum", "SOL": "Solana", "XRP": "Ripple", "DOGE": "Dogecoin", "LINK": "Chainlink",
    "ENA": "Ethena", "HYPE": "Hyperliquid", "XPL": "Plasma", "AVAX": "Avalanche", "UNI": "Uniswap", "ZEC": "Zcash",
    "ADA": "Cardano", "LTC": "Litecoin", "SUI": "Sui", "PEPE": "Pepe", "TRX": "Tron", "DOT": "Polkadot",
    "XMR": "Monero", "TON": "Toncoin", "BNB": "BNB",
}


def _check_asset(asset: str, text: _Text) -> None:
    """The asset a question names must be the pair of the rules: its ticker, the name the rules
    write before it, its usual name (``_ASSET_NAMES``) or, for a pair not quoted in USDT, the
    pair itself. Otherwise question and rules may be about different things (``question_mismatch``)."""
    pair = text.pair.removesuffix(" perp")
    base, quote = pair.split("/")
    known = {pair} if quote != "USDT" else {base, text.name, _ASSET_NAMES.get(base, "")}
    if asset.lower() not in {k.lower() for k in known if k}:
        raise _Defer("question_mismatch")


class _Defer(Exception):
    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


@dataclass(frozen=True)
class Statement:
    """What one market states (module docstring). ``lo`` is the threshold of a reach / dip /
    above statement and the lower bound of a range (None: open below), ``hi`` a range's upper
    bound (None: open above, or not a range). A window may start anywhere from ``start_lo`` to
    ``start_hi`` (equal unless it starts at market creation) and ends at ``end``; a close is
    taken at ``end``."""

    market: Market
    pair: str
    kind: str
    lo: Decimal | None
    hi: Decimal | None
    start_lo: datetime | None
    start_hi: datetime | None
    end: datetime
    creation: bool = False  # the window starts at (or not before) the market's creation

    @property
    def window(self) -> tuple[datetime | None, datetime | None, datetime]:
        return (self.start_lo, self.start_hi, self.end)


def _norm(text: str | None) -> str:
    text = (text or "").replace("’", "'").replace("‘", "'")
    return " ".join(re.sub(r"[\"“”]", "", text).split())


def _parse_iso(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
    return dt if dt.tzinfo else dt.replace(tzinfo=UTC)


def _number(text: str, scale: str | None = None) -> Decimal:
    try:
        value = Decimal(text.replace(",", "")) * (1000 if scale else 1)
    except InvalidOperation as exc:  # pragma: no cover - the regexes only pass digits
        raise _Defer("unknown_question") from exc
    if value <= 0:
        raise _Defer("unknown_question")
    return value


def _et(year: int, month: int, day: int, hour: int, minute: int) -> datetime:
    try:
        return datetime(year, month, day, hour, minute, tzinfo=ET).astimezone(UTC)
    except ValueError as exc:
        raise _Defer("question_mismatch") from exc


def _when(text: str) -> tuple[str, dict[str, int]]:
    """The time phrase of a question: its form and its numbers (month as 1-12)."""
    for form, rx in _WHEN:
        m = rx.fullmatch(text)
        if m:
            out: dict[str, int] = {}
            for k, v in m.groupdict().items():
                if v is not None:
                    out[k] = _MONTHS[v.lower()] if k in ("m", "m2") else int(v)
            return form, out
    raise _Defer("unknown_question")


def _near(end: datetime, market_end: datetime) -> bool:
    return abs(end - market_end) <= END_TOLERANCE


def _with_year(market_end: datetime, build: Any) -> tuple[datetime | None, datetime]:
    """(start, end) from ``build(year)`` for the year that puts the end near the market's end date."""
    for year in (market_end.year, market_end.year - 1, market_end.year + 1):
        start, end = build(year)
        if _near(end, market_end):
            return start, end
    raise _Defer("end_date_mismatch")


def _explicit(text: str) -> datetime:
    m = re.fullmatch(rf"(?P<m>{_MONTH}) (?P<d>\d{{1,2}}),? (?P<y>\d{{4}}),? (?P<h>\d{{1,2}}):(?P<min>\d{{2}})", text)
    if m is None or int(m["h"]) > 23 or int(m["min"]) > 59:  # pragma: no cover - _DT matched already
        raise _Defer("unknown_window")
    return _et(int(m["y"]), _MONTHS[m["m"].lower()], int(m["d"]), int(m["h"]), int(m["min"]))


def _window(text: str, form: str, when: dict[str, int], market_end: datetime) -> tuple[bool, datetime | None, datetime]:
    """(starts at creation, start, end) of the window ``text`` of a hit statement, with the
    question's time phrase (``form``, ``when``). ``start`` is the fixed start of a window that
    does not start at creation; for one that does, the start of the period the title names
    (None when it names a deadline only): such a window never starts before either."""
    for kind, creation, rx in _WINDOWS:
        m = rx.fullmatch(text)
        if m is None:
            continue
        if kind == "explicit":
            end = _explicit(m["end"])
            start = None if creation else _explicit(m["start"])
            local = end.astimezone(ET)
            if form == "date":
                ok = (when["y"], when["m"], when["d"]) == (local.year, local.month, local.day)
            else:
                ok = form == "year" and (local.year, local.month, local.day) == (when["y"], 12, 31)
            if not ok or (local.hour, local.minute) != (23, 59):
                raise _Defer("question_mismatch")
        elif kind == "month":
            if form != "month":
                raise _Defer("question_mismatch")
            start, end = _with_year(market_end, lambda y: (
                _et(y, when["m"], 1, 0, 0), _et(y, when["m"], calendar.monthrange(y, when["m"])[1], 23, 59)))
        elif kind == "day":
            if form != "day":
                raise _Defer("question_mismatch")
            start, end = _with_year(market_end, lambda y: (
                _et(y, when["m"], when["d"], 0, 0), _et(y, when["m"], when["d"], 23, 59)))
        elif kind == "range":
            if form != "range":
                raise _Defer("question_mismatch")
            m2 = when.get("m2", when["m"])
            start, end = _with_year(market_end, lambda y, m2=m2: (
                _et(y - (m2 < when["m"]), when["m"], when["d"], 0, 0), _et(y, m2, when["d2"], 23, 59)))
        elif kind == "date":
            if form != "date":
                raise _Defer("question_mismatch")
            start, end = None, _et(when["y"], when["m"], when["d"], 23, 59)
        else:  # year
            if form == "year" or (form == "date" and (when["m"], when["d"]) == (12, 31)):
                start, end = None, _et(when["y"], 12, 31, 23, 59)
            else:
                raise _Defer("question_mismatch")
        if not _near(end, market_end) or (start is not None and start >= end):
            raise _Defer("end_date_mismatch")
        # ``start`` of a creation window: the start of the period its title names (a month, a date
        # range, "in <year>"), None when the title names a deadline only.
        if creation and kind in ("year", "explicit"):
            start = _et(when["y"], 1, 1, 0, 0) if form == "year" else None
        return creation, start, end
    raise _Defer("unknown_window")


def _rest(text: str, pair: str, perp_words: bool, sides: tuple[str, ...]) -> tuple[str, bool, bool]:
    """Read the sentences after the statement: every one a known harmless one, the same pair in
    each, exactly one resolution-source sentence naming one of ``sides``. Returns the pair with
    its venue (" perp" when the source is Binance futures: the words "perpetual futures" are not
    always written, and need a futures source when they are), whether the rules say that price
    action before the market's creation does not count, and whether they hold the tie-break
    sentence of a bracket list."""
    pos, sources, prior, tie, venue = 0, 0, False, False, ""
    while pos < len(text):
        for rx in _REST:
            m = rx.match(text, pos)
            if m is None:
                continue
            if any(k.startswith("base") and v for k, v in m.groupdict().items()):
                other, words, _ = _pair_of(m, 1)
                if other != pair:
                    raise _Defer("pair_mismatch")
                perp_words = perp_words or words
            if rx is _SOURCE:
                sources += 1
                venue = m["venue"]
                if m["sside"] not in sides or f"{m['ubase']}/{m['uquote']}" != pair:
                    raise _Defer("source_mismatch")
            prior = prior or rx is _PRIOR
            tie = tie or rx is _TIE
            pos = m.end()
            break
        else:
            raise _Defer("unknown_clause")
    if sources != 1 or (perp_words and venue != "futures"):
        raise _Defer("source_mismatch")
    return pair + (" perp" if venue == "futures" else ""), prior, tie


@dataclass(frozen=True)
class _Text:
    """A rules text read as a template: its statement family and what it leaves to the question."""

    pair: str
    family: str  # "hit" | ABOVE | RANGE
    side: str = ""  # hit: "High", "Low" or "" (the question decides: the "equal to or beyond" template)
    window: str = ""
    ref: str = ""  # hit: a price written in the rules ("" when the rules point at the title)
    prior: bool = False
    tie: bool = False  # the tie-break sentence of a bracket list is there
    name: str = ""  # the name written before the pair ("Bitcoin (BTC/USDT)"), if any


def _read(description: str | None) -> _Text:
    """Read a whole rules text (rule 1 of the module docstring) or defer."""
    text = _norm(description)
    m = _HIT.match(text)
    if m is not None:
        pair, words, name = _pair_of(m, 0)
        side, cmp = m["side"], m["cmp"]
        if side == "High or Low" and cmp.startswith("equal to or beyond"):
            side, sides = "", ("High and Low", "High or Low")
        elif (side, cmp) in (("High", "equal to or greater than"), ("Low", "equal to or lower than")):
            sides = (side,)
        else:
            raise _Defer("side_mismatch")
        ref = "" if m["ref"].startswith("the ") else m["ref"]
        pair, prior, tie = _rest(text[m.end():], pair, words, sides)
        if tie:
            raise _Defer("unknown_clause")  # a bracket sentence under a reach / dip statement
        return _Text(pair, "hit", side, m["window"], ref, prior, name=name)
    for family, rx in ((ABOVE, _ABOVE), (RANGE, _RANGE)):
        m = rx.match(text)
        if m is not None:
            pair, words, name = _pair_of(m, 0)
            pair, prior, tie = _rest(text[m.end():], pair, words, ("Close",))
            if prior or tie != (family == RANGE):
                raise _Defer("unknown_clause")  # a close needs no creation rule; brackets need their tie-break
            return _Text(pair, family, tie=tie, name=name)
    raise _Defer("unknown_statement")


def price_candidate(m: Market, events: Mapping[str, Event], settings: Settings, now: datetime) -> str | None:
    """Why market ``m`` is not looked at (a ``DEFER_REASONS`` key), None if it is. Unlike a code
    ladder member it may belong to a negRisk event (the range brackets do)."""
    if not candidate_market(m, settings) or m.is_other or m.is_placeholder:
        return "not_candidate"
    ev = events.get(m.event_id)
    if ev is None:
        return "event_missing"
    if ev.closed:
        return "event_closed"
    end = _parse_iso(m.end_date)
    if end is not None and end < now:
        return "ended"
    return None


def read_statement(m: Market, event: Event, now: datetime | None = None) -> Statement:
    """The statement market ``m`` makes, or ``_Defer`` (rules 1-5 of the module docstring).
    ``now``: the current time - a market that exists was created by then, which bounds the
    latest possible start of a window that starts at its creation."""
    if m.clarifications:
        raise _Defer("clarified")
    text = _read(m.description)
    about = _norm(event.description)
    # An event may repeat this market's rules there, or carry a title (its own, or an older one: a
    # single short question). Anything else - other rules included - is not known to be harmless.
    if about and about not in (_norm(m.description), _norm(event.title)):
        title = _TITLE_ONLY.fullmatch(about)
        if title is None:
            raise _Defer("event_description")
        try:
            for name in (title["asset"] or title["asset2"], title["ticker"]):
                if name:
                    _check_asset(name, text)
        except _Defer as exc:
            raise _Defer("event_description") from exc
    market_end = _parse_iso(m.end_date)
    if market_end is None:
        raise _Defer("no_end_date")
    question = " ".join((m.question or "").split())
    label = " ".join((m.group_item_title or "").split())
    created = _parse_iso(m.created_at)
    if text.family == "hit":
        q = _Q_HIT.fullmatch(question)
        if q is None:
            raise _Defer("unknown_question")
        _check_asset(q["asset"], text)
        kind = DIP if q["verb"] == "dip to" else REACH
        if text.side and text.side != ("Low" if kind == DIP else "High"):
            raise _Defer("question_mismatch")
        price = _number(q["price"], q["scale"])
        if text.ref and _number(text.ref.lstrip("$")) != price:
            raise _Defer("question_mismatch")
        arrow = _LABEL_ARROW.fullmatch(label)
        if arrow is not None and (arrow["arrow"] != ("↓" if kind == DIP else "↑") or _number(arrow["price"]) != price):
            raise _Defer("question_mismatch")
        if arrow is None and not text.side:
            raise _Defer("question_mismatch")  # "above for ↑, below for ↓" needs the arrow of the label
        form, when = _when(q["when"])
        creation, start, end = _window(text.window, form, when, market_end)
        if creation or text.prior:
            if created is None:
                raise _Defer("creation_unknown")
            lo, hi = created - CREATION_BEFORE, created + CREATION_AFTER
            if now is not None and now >= created:
                hi = min(hi, now)
            if creation:
                # "From creation through the last day of <period>", created before the period began:
                # read literally it counts the days before; read by its title it does not. The
                # earliest start is the literal one, the latest the period's.
                start_lo, start_hi = lo, (hi if start is None else max(hi, start))
            else:  # a fixed start, and earlier price action does not count
                start_lo, start_hi = max(start, lo), max(start, hi)  # type: ignore[type-var]
            if start_lo >= end:
                raise _Defer("end_date_mismatch")
            return Statement(m, text.pair, kind, price, None, start_lo, start_hi, end, creation=True)
        return Statement(m, text.pair, kind, price, None, start, start, end)
    q = _Q_CLOSE.fullmatch(question)
    if q is None:
        raise _Defer("unknown_question")
    _check_asset(q["asset"], text)
    form, when = _when(q["when"])
    if form != "day":
        raise _Defer("unknown_question")
    _, at = _with_year(market_end, lambda y: (None, _et(y, when["m"], when["d"], 12, 0)))
    plain = label.replace("$", "")
    if text.family == ABOVE:
        if not q["above"] or (plain and plain != q["price"]):
            raise _Defer("question_mismatch")
        return Statement(m, text.pair, ABOVE, _number(q["price"]), None, None, None, at)
    if q["above"]:
        raise _Defer("question_mismatch")
    if not m.neg_risk:
        raise _Defer("not_a_bracket_list")
    if q["edge"]:
        bound = _number(q["bound"])
        if plain and plain != ("<" if q["edge"] == "less than" else ">") + q["bound"]:
            raise _Defer("question_mismatch")
        lo, hi = (None, bound) if q["edge"] == "less than" else (bound, None)
    else:
        lo, hi = _number(q["lo"]), _number(q["hi"])
        if lo >= hi or (plain and plain != f"{q['lo']}-{q['hi']}"):
            raise _Defer("question_mismatch")
    return Statement(m, text.pair, RANGE, lo, hi, None, None, at)


# ------------------------------------------------------------------------------ stocks (Pyth)

STOCK = "Pyth "  # prefix of the pair of a stock statement: "Pyth NVDA"
# A weekly close and a hit market can fall back to different sources when Pyth fails late on the
# final day (the last valid Pyth price against the exchange's official high / low), which can
# differ by cents: a bracket is linked only to hit prices this share beyond its bound.
STOCK_MARGIN = Decimal("0.005")
STOCK_SPREAD = Decimal("1.25")  # two lists of one stock further apart than this are on different price bases
STOCK_NOTE = ("stock price lists: a split between the two listings would put them on different price bases (lists "
              "whose price ranges lie more than 25% apart are not linked); a weekly close is linked to hit prices at least "
              "0.5% beyond the bracket's bound, because the two can fall back to different sources; assumes the "
              "stock trades on at least one day of the week")
RTH_OPEN, RTH_CLOSE = (9, 30), (16, 0)  # regular trading hours never start before / end after these (ET)
_ABBR = {name[:3].lower(): i for name, i in _MONTHS.items()}
_STOCK_NAME = r"(?P<name>[A-Z][^()]{0,60}?) \((?P<ticker>[A-Z][A-Z.]{0,6})\)"


def _template(text: str) -> re.Pattern[str]:
    """A whole rules text as a pattern: literal but for ``{NAME}`` (the security as first written,
    "NVIDIA (NVDA)"; later mentions must repeat it), ``{TICKER}`` (its ticker again), ``{WHEN}``
    (the period of a hit market) and ``{DIGITS}``."""
    rx = re.escape(" ".join(text.split()))
    rx = rx.replace(re.escape("{NAME}"), _STOCK_NAME, 1).replace(re.escape("{NAME}"), r"(?P=name) \((?P=ticker)\)")
    rx = rx.replace(re.escape("{TICKER}"), "(?P=ticker)").replace(re.escape("{DIGITS}"), r"\d+")
    return re.compile(rx.replace(re.escape("{WHEN}"), rf"(?P<when>the week of {_MONTH} \d{{1,2}} \d{{4}}|{_MONTH} \d{{4}})"))


_STOCK_SPLITS = (
    "In the event of a stock split, reverse stock split, or similar corporate action affecting the listed "
    "{WHAT} during the listed time frame, this market will resolve based on split-adjusted prices as displayed on "
    "Pyth. The target price will be adjusted proportionally to reflect any stock splits. Resolution will be based "
    "on the historical price data as shown on Pyth after any adjustments have been applied.")
_STOCK_HIT = _template(
    "This market will resolve to Yes if, at any point after market creation and during {WHEN}, any 1-minute candle "
    "for {NAME} has a final High or Low price equal to or beyond (above for ↑ High Prices, below for ↓ Low Prices) "
    "the listed price. Otherwise, this market will resolve to No. Only prices achieved during the regular trading "
    "hours of the primary exchange on which the listed security trades (typically 9:30 AM – 4:00 PM ET) will be "
    "considered. Prices occurring during pre-market or after-hours trading will not qualify. Prices will be used "
    "exactly as published by Pyth, without rounding. " + _STOCK_SPLITS.replace("{WHAT}", "company") + " The "
    "resolution source for this market is Pyth — specifically, the {NAME} High and Low prices available at "
    "https://pythdata.app/explore/Equity.US.{TICKER}%2FUSD, with the chart settings configured for 1-minute "
    "candles. Historical 1-minute candles may be accessed by appending a Unix timestamp (seconds) to the Pyth chart "
    "URL using the t= parameter. Any timestamp within the listed market time frame may be used to view the relevant "
    "candle data (e.g., https://pythdata.app/explore/Equity.US.{TICKER}%2FUSD?t={DIGITS}) If the relevant Pyth data "
    "is unavailable due to a system outage, data failure, or other technical disruption that prevents verification "
    "of the required 1-minute candle data, the official daily high/low price published by the primary exchange on "
    "which the listed security trades will be used to determine whether the listed price was reached during the "
    "applicable trading session.")
_STOCK_WEEK = _template(
    "This market will resolve according to the Close price for {NAME} on the final day of trading of the week "
    "specified in the title (normally Friday). If the reported value falls exactly between two brackets, then this "
    "market will resolve to the higher range bracket. Closing prices will be used exactly as published by Pyth, "
    "without rounding. For a standard full trading session, the closing price refers to the Pyth Close value of the "
    "1-minute candle corresponding to the final minute of regular trading hours on the primary exchange. If the "
    "relevant session is shortened (for example, due to a market-holiday schedule), the Pyth Close value of the "
    "1-minute candle corresponding to the final minute of that shortened session will be used. If the relevant day "
    "has no valid Pyth Close value for the 1-minute candle corresponding to the end of regular trading hours on the "
    "primary exchange, the market will use the last valid Pyth price achieved during the regular trading hours of "
    "the primary exchange as the effective closing price. If no valid Pyth price exists for that trading day due to "
    "a system outage, data failure, or other technical disruption, the official closing price published by the "
    "primary exchange on which the listed security trades will be used to determine the closing price for that "
    "day. " + _STOCK_SPLITS.replace("{WHAT}", "security") + " The resolution source for this market will be Pyth, "
    "specifically the Close values for the relevant 1-minute candle for {NAME} available at "
    "https://pythdata.app/explore/Equity.US.{TICKER}%2FUSD.")
_QUICK_STOCK = re.compile(r"https://pythdata\.app/explore/Equity\.US\.")
_Q_STOCK_HIT = re.compile(rf"Will (?P<name>.+?) \((?P<ticker>[A-Z.]+)\) hit \((?P<side>HIGH|LOW)\) \$(?P<price>{_NUM}) "
                          rf"(?:Week of (?P<wm>{_MONTH}) (?P<wd>\d{{1,2}}) (?P<wy>\d{{4}})|in (?P<m>{_MONTH}))\?")
_Q_STOCK_WEEK = re.compile(
    rf"Will (?P<name>.+?) \((?P<ticker>[A-Z.]+)\) close at (?:\$(?P<lo>{_NUM})-\$(?P<hi>{_NUM})|(?P<edge>[<>])\$"
    rf"(?P<bound>{_NUM})) on the final day of trading of the week of (?P<m1>[A-Z][a-z]{{2}}) (?P<d1>\d{{1,2}}) – "
    r"(?P<m2>[A-Z][a-z]{2}) (?P<d2>\d{1,2})\?")


def _stock_week(year: int, month: int, day: int) -> tuple[datetime, datetime]:
    """Monday 12:00 AM ET to Friday 11:59 PM ET of the week that starts on this Monday."""
    try:
        monday = datetime(year, month, day)
    except ValueError as exc:
        raise _Defer("question_mismatch") from exc
    if monday.weekday() != 0:
        raise _Defer("question_mismatch")
    friday = monday + timedelta(days=4)
    return _et(year, month, day, 0, 0), _et(friday.year, friday.month, friday.day, 23, 59)


def read_stock_statement(m: Market, event: Event, now: datetime | None = None) -> Statement:
    """The statement a US-stock market on Pyth makes (module docstring, "Stock prices"), or
    ``_Defer``. Read like ``read_statement``: the whole rules text one of the two templates, the
    question of the fixed form and in agreement with rules, label and end date."""
    if m.clarifications:
        raise _Defer("clarified")
    text = _norm(m.description)
    hit, week = _STOCK_HIT.fullmatch(text), _STOCK_WEEK.fullmatch(text)
    if hit is None and week is None:
        raise _Defer("fifty_fifty" if "resolve 50-50" in text else "unknown_statement")
    if _norm(event.description) not in ("", text, _norm(event.title)):
        raise _Defer("event_description")
    market_end = _parse_iso(m.end_date)
    if market_end is None:
        raise _Defer("no_end_date")
    question = " ".join((m.question or "").split())
    label = " ".join((m.group_item_title or "").split())
    if hit is not None:
        q = _Q_STOCK_HIT.fullmatch(question)
        if q is None:
            raise _Defer("unknown_question")
        if (q["name"], q["ticker"]) != (hit["name"], hit["ticker"]) or m.neg_risk:
            raise _Defer("question_mismatch")
        kind = DIP if q["side"] == "LOW" else REACH
        price = _number(q["price"])
        arrow = _LABEL_ARROW.fullmatch(label.replace("$", ""))
        if arrow is None or arrow["arrow"] != ("↓" if kind == DIP else "↑") or _number(arrow["price"]) != price:
            raise _Defer("question_mismatch")
        when = hit["when"].split()
        if q["wm"]:  # "the week of November 16 2026" / "Week of November 16 2026"
            if when[:3] != ["the", "week", "of"] or when[3:] != [q["wm"], q["wd"], q["wy"]]:
                raise _Defer("question_mismatch")
            start, end = _stock_week(int(q["wy"]), _MONTHS[q["wm"].lower()], int(q["wd"]))
        else:  # "November 2026" / "in November"
            if len(when) != 2 or when[0] != q["m"]:
                raise _Defer("question_mismatch")
            year, month = int(when[1]), _MONTHS[q["m"].lower()]
            start, end = _et(year, month, 1, 0, 0), _et(year, month, calendar.monthrange(year, month)[1], 23, 59)
        if not _near(end, market_end):
            raise _Defer("end_date_mismatch")
        created = _parse_iso(m.created_at)
        if created is None:
            raise _Defer("creation_unknown")
        lo, hi = created - CREATION_BEFORE, created + CREATION_AFTER
        if now is not None and now >= created:
            hi = min(hi, now)
        if max(start, lo) >= end:
            raise _Defer("end_date_mismatch")
        # "after market creation and during <period>": the window starts at the later of the two
        return Statement(m, STOCK + hit["ticker"], kind, price, None, max(start, lo), max(start, hi), end,
                         creation=True)
    assert week is not None
    q = _Q_STOCK_WEEK.fullmatch(question)
    if q is None:
        raise _Defer("unknown_question")
    if q["ticker"] != week["ticker"]:
        raise _Defer("question_mismatch")
    if not m.neg_risk:
        raise _Defer("not_a_bracket_list")
    if q["m1"].lower() not in _ABBR or q["m2"].lower() not in _ABBR:
        raise _Defer("unknown_question")
    month, day = _ABBR[q["m1"].lower()], int(q["d1"])

    def bounds(year: int) -> tuple[datetime | None, datetime]:
        return _stock_week(year, month, day)

    first = last = None
    for year in (market_end.year, market_end.year - 1, market_end.year + 1):
        try:
            first, last = bounds(year)
        except _Defer:
            continue
        if _near(last, market_end):
            break
        first = last = None
    if first is None or last is None:
        raise _Defer("end_date_mismatch")
    friday = last.astimezone(ET)
    if (friday.month, friday.day) != (_ABBR[q["m2"].lower()], int(q["d2"])):
        raise _Defer("question_mismatch")
    plain = label.replace("$", "")
    if q["edge"]:
        bound = _number(q["bound"])
        if plain != q["edge"] + q["bound"]:
            raise _Defer("question_mismatch")
        lo_p, hi_p = (None, bound) if q["edge"] == "<" else (bound, None)
    else:
        lo_p, hi_p = _number(q["lo"]), _number(q["hi"])
        if lo_p >= hi_p or plain != f"{q['lo']}-{q['hi']}":
            raise _Defer("question_mismatch")
    # The close is the last regular-hours candle of the week's final trading day, whichever day
    # that is: not before Monday's open, not after Friday's close.
    local = first.astimezone(ET)
    opens = _et(local.year, local.month, local.day, *RTH_OPEN)
    closes = _et(friday.year, friday.month, friday.day, *RTH_CLOSE)
    return Statement(m, STOCK + week["ticker"], RANGE, lo_p, hi_p, opens, opens, closes)


# ------------------------------------------------------------------------------------- series


@dataclass
class _Series:
    """Statements of one event with one kind and one window (or close time), by threshold."""

    pair: str
    kind: str
    event_id: str
    start_lo: datetime | None
    start_hi: datetime | None
    end: datetime
    members: list[Statement]
    creation: bool = False

    @property
    def key(self) -> tuple[Any, ...]:
        return (self.pair, self.event_id, self.kind, self.end.isoformat(),
                self.start_lo.isoformat() if self.start_lo else "", self.members[0].market.condition_id)


def _series(statements: Sequence[Statement]) -> list[_Series]:
    groups: dict[tuple[Any, ...], list[Statement]] = {}
    for s in statements:
        fixed = None if s.creation else s.start_lo
        groups.setdefault((s.pair, s.market.event_id, s.kind, s.end, s.creation, fixed), []).append(s)
    out: list[_Series] = []
    for (pair, event_id, kind, end, creation, _), members in sorted(groups.items(), key=lambda kv: repr(kv[0])):
        clusters: list[list[Statement]] = []
        if creation:  # windows that start at creation: one series per burst of creations
            for s in sorted(members, key=lambda s: (s.start_lo, s.market.condition_id)):
                if clusters and s.start_lo - clusters[-1][0].start_lo <= CREATION_CLUSTER:  # type: ignore[operator]
                    clusters[-1].append(s)
                else:
                    clusters.append([s])
        else:
            clusters = [members]
        for cl in clusters:
            lo = min((s.start_lo for s in cl if s.start_lo), default=None)
            hi = max((s.start_hi for s in cl if s.start_hi), default=None)
            cl = sorted(cl, key=lambda s: (s.lo if s.lo is not None else Decimal("-Infinity"), s.market.condition_id))
            out.append(_Series(pair, kind, event_id, lo, hi, end, cl, creation))
    return out


def _inside(inner: _Series, outer: _Series) -> bool:
    """Every candle of ``inner``'s window is in ``outer``'s, whatever the two creation times were."""
    return (inner.start_lo is not None and outer.start_hi is not None
            and inner.start_lo >= outer.start_hi and inner.end <= outer.end)


def _holds(window: _Series, close: _Series) -> bool:
    """The candle whose Close the series ``close`` reads is in ``window``. Window bounds name
    candles by their open time (a day runs from the 12:00 AM candle to the 11:59 PM one); the
    candle that closes at ``close.end`` opened a minute earlier. A close whose day is not known
    (a stock's weekly close: the final trading day of the week) carries the open time of the
    earliest candle it can be in ``start_lo``; every candle it can be must be in the window."""
    last = close.end - CANDLE
    first = close.start_lo if close.start_lo is not None else last
    return window.start_hi is not None and window.start_hi <= first and last <= window.end


def _floor(targets: Sequence[Statement], x: Decimal, *, strict: bool = False) -> Statement | None:
    """The target with the highest threshold <= x (< x when ``strict``)."""
    ok = [t for t in targets if t.lo is not None and (t.lo < x if strict else t.lo <= x)]
    return max(ok, key=lambda t: (t.lo, t.market.condition_id), default=None)


def _ceil(targets: Sequence[Statement], x: Decimal) -> Statement | None:
    """The target with the lowest threshold >= x."""
    ok = [t for t in targets if t.lo is not None and t.lo >= x]
    return min(ok, key=lambda t: (t.lo, t.market.condition_id), default=None)


def _links(a: _Series, b: _Series) -> list[tuple[Statement, str, Statement, str]]:
    """The tightest links from the statements of ``a`` into ``b``: (source, form, target, rule),
    form "->" (source implies target), "or" (one of the two holds) or "-> !" (source excludes
    target)."""
    out: list[tuple[Statement, str, Statement, str]] = []

    def add(s: Statement, form: str, t: Statement | None, rule: str) -> None:
        if t is not None and t.market.condition_id != s.market.condition_id:
            out.append((s, form, t, rule))

    # A bracket's lower bound is used only where another bracket of its list ends exactly there:
    # with a gap between two brackets the tie-break rule ("between two brackets: the higher one")
    # lets the higher bracket win with a Close below its lower bound (never above its upper one).
    shared_hi = {s.hi for s in a.members if s.hi is not None} if a.kind == RANGE else set()
    margin = STOCK_MARGIN if a.pair.startswith(STOCK) else Decimal(0)
    for s in a.members:
        if a.kind == REACH and b.kind == REACH and _inside(a, b):
            add(s, "->", _floor(b.members, s.lo), "a High >= X inside the window is a High >= X' <= X in the wider one")  # type: ignore[arg-type]
        elif a.kind == DIP and b.kind == DIP and _inside(a, b):
            add(s, "->", _ceil(b.members, s.lo), "a Low <= X inside the window is a Low <= X' >= X in the wider one")  # type: ignore[arg-type]
        elif a.kind == ABOVE and b.kind == REACH and _holds(b, a):
            add(s, "->", _floor(b.members, s.lo), "a Close > X is a High >= X' <= X of a candle in the window")  # type: ignore[arg-type]
        elif a.kind == ABOVE and b.kind == DIP and _holds(b, a):
            add(s, "or", _ceil(b.members, s.lo), "a Close <= X is a Low <= X' >= X of a candle in the window")  # type: ignore[arg-type]
        elif a.kind == ABOVE and b.kind == ABOVE and a.end == b.end:
            add(s, "->", _floor(b.members, s.lo), "the same Close above X is above X' <= X")  # type: ignore[arg-type]
        elif a.kind == RANGE and b.kind == REACH and _holds(b, a) and s.lo in shared_hi:
            add(s, "->", _floor(b.members, s.lo * (1 - margin)), "a Close >= LO is a High >= X' <= LO of a candle in the window")  # type: ignore[operator]
        elif a.kind == RANGE and b.kind == DIP and _holds(b, a) and s.hi is not None:
            add(s, "->", _ceil(b.members, s.hi * (1 + margin)), "a Close <= HI is a Low <= X' >= HI of a candle in the window")
        elif a.kind == RANGE and b.kind == ABOVE and a.end == b.end:
            if s.lo in shared_hi:
                add(s, "->", _floor(b.members, s.lo, strict=True), "a Close >= LO is above X' < LO")  # type: ignore[arg-type]
            if s.hi is not None:
                add(s, "-> !", _ceil(b.members, s.hi), "a Close <= HI is not above X' >= HI")
    return out


def _same_base(a: _Series, b: _Series) -> bool:
    """Two stock series are written on the same price base: their price ranges overlap or lie
    within ``STOCK_SPREAD`` of each other. A list listed before a stock split of 2 for 1 or more
    (or a reverse split) and one listed after it do not (the rules adjust the targets of the
    earlier one)."""
    if not a.pair.startswith(STOCK):
        return True
    ra, rb = ([x for s in ser.members for x in (s.lo, s.hi) if x is not None] for ser in (a, b))
    return bool(ra and rb) and max(min(ra), min(rb)) <= min(max(ra), max(rb)) * STOCK_SPREAD


def _chain(brackets: Sequence[Statement]) -> bool:
    """The brackets, sorted, are unbroken: each upper bound is the next one's lower bound."""
    return all(x.hi is not None and x.hi == y.lo for x, y in zip(brackets, brackets[1:], strict=False))


def _covers(ranges: _Series, aboves: _Series) -> list[tuple[Statement, str, list[Statement]]]:
    """(above statement, "top" | "bottom", chain) for every "above" market of the same candle
    whose side the brackets cover: "top" - the brackets that reach above X, unbroken up to one
    without an upper bound (above X: one of them wins); "bottom" - the brackets that start at or
    below X, unbroken from one without a lower bound (not above X: one of them wins)."""
    out: list[tuple[Statement, str, list[Statement]]] = []
    if ranges.kind != RANGE or aboves.kind != ABOVE or ranges.end != aboves.end:
        return out
    order = sorted(ranges.members, key=lambda r: (r.lo is not None, r.lo or Decimal(0), r.market.condition_id))
    for a in aboves.members:
        x = a.lo
        assert x is not None
        top = [r for r in order if r.hi is None or r.hi > x]
        if top and top[-1].hi is None and (top[0].lo is None or top[0].lo <= x) and _chain(top):
            out.append((a, "top", top))
        bottom = [r for r in order if r.lo is None or r.lo <= x]
        if bottom and bottom[0].lo is None and (bottom[-1].hi is None or bottom[-1].hi > x) and _chain(bottom):
            out.append((a, "bottom", bottom))
    return out


def _cover_constraints(a: Statement, side: str, chain: Sequence[Statement]) -> tuple[list[tuple[str, list[str]]], str]:
    """The constraints of one cover as (pattern over positions, condition ids) and its rule."""
    x, ac = a.lo, a.market.condition_id
    assert x is not None
    ids = [r.market.condition_id for r in chain]
    some = " or ".join(f"{{{i + 1}}}" for i in range(len(ids)))
    cons: list[tuple[str, list[str]]] = []
    if len(ids) > 1:
        cons.append(("at_most_one(" + ", ".join(f"{{{i}}}" for i in range(len(ids))) + ")", ids))
    if side == "top":
        cons.append(("{0} -> " + (f"({some})" if len(ids) > 1 else some), [ac, *ids]))
        cons += [("{0} -> {1}", [r.market.condition_id, ac]) for r in chain if r.lo is not None and r.lo > x]
        rule = ("a Close above X lies in one of the brackets that reach above X (an unbroken chain up to the open "
                "one), at most one bracket wins, and a Close in a bracket that starts above X is above X")
    else:
        cons.append(("{0} or " + some, [ac, *ids]))
        cons += [("{0} -> !{1}", [r.market.condition_id, ac]) for r in chain if r.hi is not None and r.hi <= x]
        rule = ("a Close not above X lies in one of the brackets that start at or below X (an unbroken chain from "
                "the open one), at most one bracket wins, and a Close in a bracket that ends at or below X is not "
                "above X")
    return cons, rule


def _describe(s: Statement) -> dict[str, Any]:
    out: dict[str, Any] = {"kind": s.kind, "pair": s.pair, "end": s.end.isoformat()}
    if s.kind == RANGE:
        out["lo"], out["hi"] = (str(s.lo) if s.lo is not None else None), (str(s.hi) if s.hi is not None else None)
    else:
        out["price"] = str(s.lo)
    if s.kind in (REACH, DIP):
        out["start"] = [s.start_lo.isoformat() if s.start_lo else None, s.start_hi.isoformat() if s.start_hi else None]
        out["from_creation"] = s.creation
    return out


def _relationship(a: _Series, b: _Series, members: Sequence[Statement], cons: Sequence[tuple[str, list[str]]],
                  rules: Sequence[str], events: Mapping[str, Event], extra: Mapping[str, Any]) -> Relationship:
    """One PROPOSED relationship over ``members`` (statements of series ``a`` and ``b``) with the
    constraints ``cons`` ((pattern over positions, condition ids): "{0} -> {1}", ...)."""
    markets = [s.market for s in members]
    aliases = make_aliases(markets)
    alias = {m.condition_id: al for al, m in zip(aliases, markets, strict=True)}
    alias_to_cid = {al: m.condition_id for al, m in zip(aliases, markets, strict=True)}
    constraints = list(dict.fromkeys(pattern.format(*(alias[c] for c in cids)) for pattern, cids in cons))
    cid_markets = {m.condition_id: m for m in markets}
    titles = [events[s.event_id].title for s in (a, b)]
    rel = Relationship(
        id=llm_relationship_id(alias_to_cid, constraints),
        kind=RelationshipKind.INTRA_EVENT if a.event_id == b.event_id else RelationshipKind.CROSS_EVENT,
        title=f"Price links ({a.pair}): {a.kind} of '{titles[0]}' and {b.kind} of '{titles[1]}'",
        markets=[RelationshipMarket(al, alias_to_cid[al]) for al in aliases],
        constraints=constraints,
        reasoning=(
            "Code price links: every market here is one of the fixed "
            + ("Pyth 1-minute-candle (regular trading hours) rule templates for the stock "
               + a.pair.removeprefix(STOCK) if a.pair.startswith(STOCK) else
               f"Binance 1-minute-candle rule templates for {a.pair}")
            + ", read in full. " + "; ".join(dict.fromkeys(rules)) + ". The windows and close times "
            "were computed from the rules and the questions and nest as required."),
        status=RelationshipStatus.PROPOSED,
        source=SOURCE,
    )
    notes = relationship_risk_notes(rel, cid_markets)
    if any(s.creation for s in members):
        notes.append(CREATION_NOTE)
    if a.pair.startswith(STOCK):
        notes.append(STOCK_NOTE)
    rel.risks = list(dict.fromkeys(notes))
    rel.verification = {
        PRICE: {
            "pair": a.pair,
            "series": [{"event": s.event_id, "kind": s.kind, "end": s.end.isoformat(),
                        "start": [s.start_lo.isoformat() if s.start_lo else None,
                                  s.start_hi.isoformat() if s.start_hi else None]} for s in (a, b)],
            "statements": {alias[s.market.condition_id]: _describe(s) for s in members},
            **extra,
        },
        "checks": {"problems": [], "risk_notes": list(rel.risks)},
        RULES_FINGERPRINTS: member_fingerprints(rel, cid_markets, events),
        NEGRISK_EVENT_MARKETS: negrisk_event_markets(rel, cid_markets, events),
    }
    return rel


def _relationships(a: _Series, b: _Series, links: Sequence[tuple[Statement, str, Statement, str]],
                   events: Mapping[str, Event], max_size: int) -> list[Relationship]:
    """The pairwise links between two series as relationships of at most ``max_size`` markets."""
    chunks: list[list[tuple[Statement, str, Statement, str]]] = [[]]
    seen: set[str] = set()
    for link in links:
        new = {link[0].market.condition_id, link[2].market.condition_id} - seen
        if chunks[-1] and len(seen) + len(new) > max_size:
            chunks.append([])
            seen = set()
        chunks[-1].append(link)
        seen |= {link[0].market.condition_id, link[2].market.condition_id}
    patterns = {"->": "{0} -> {1}", "or": "{0} or {1}", "-> !": "{0} -> !{1}"}
    rels: list[Relationship] = []
    for n, chunk in enumerate(chunks, 1):
        used = {x.market.condition_id for s, _, t, _ in chunk for x in (s, t)}
        members = [s for s in [*a.members, *b.members] if s.market.condition_id in used]
        cons = [(patterns[form], [s.market.condition_id, t.market.condition_id]) for s, form, t, _ in chunk]
        rels.append(_relationship(a, b, members, cons, [rule + " (each market is linked to the nearest threshold "
                                                        "of the other series only)" for *_, rule in chunk], events,
                                  {"chunk": n, "chunks": len(chunks)}))
    return rels


def find_price_links(markets: Sequence[Market], events: Mapping[str, Event], settings: Settings, *,
                     now: datetime | None = None) -> LadderResult:
    """Price links among ``markets`` (``events``: event id -> Event) - see the module docstring.
    Pure: the same input and ``now`` give the same result. Relationships are PROPOSED, source
    ``SOURCE``, sorted by id; ``stats``: markets read by kind, deferred by reason, series,
    relationships, links."""
    now = now or datetime.now(UTC)
    if now.tzinfo is None:
        now = now.replace(tzinfo=UTC)
    max_size = max(2, min(MAX_LINK_MARKETS, settings.discovery.max_ladder_size))
    deferred: Counter[str] = Counter()
    kinds: Counter[str] = Counter()
    statements: list[Statement] = []
    seen: set[str] = set()
    price_markets = 0
    for m in sorted(markets, key=lambda m: m.condition_id):
        if m.condition_id in seen:
            continue
        text = _norm(m.description)
        stock = not _QUICK.search(text[:400]) and bool(_QUICK_STOCK.search(text))
        if not stock and not _QUICK.search(text[:400]):
            continue
        seen.add(m.condition_id)
        price_markets += 1
        why = price_candidate(m, events, settings, now)
        if why is not None:
            deferred[why] += 1
            continue
        try:
            s = (read_stock_statement if stock else read_statement)(m, events[m.event_id], now)
        except _Defer as exc:
            deferred[exc.reason] += 1
            continue
        statements.append(s)
        kinds[s.kind] += 1
    series = _series(statements)
    by_pair: dict[str, list[_Series]] = {}
    for s in series:
        by_pair.setdefault(s.pair, []).append(s)
    rels: dict[str, Relationship] = {}
    families = links_total = cover_count = apart = 0
    forms: Counter[str] = Counter()
    for pair in sorted(by_pair):
        group = sorted(by_pair[pair], key=lambda s: s.key)
        for i, a in enumerate(group):
            for b in group[i + 1:]:
                if not _same_base(a, b):
                    apart += 1
                    continue
                links = [*_links(a, b), *_links(b, a)]
                covers = [*_covers(a, b), *_covers(b, a)]
                # a cover holds the pairwise links of its "above" market in its direction
                done = {(x.market.condition_id, "->" if side == "top" else "-> !") for x, side, _ in covers}
                links = [ln for ln in links if (ln[2].market.condition_id, ln[1]) not in done]
                if not links and not covers:
                    continue
                families += 1
                built = _relationships(a, b, links, events, max_size) if links else []
                for x, side, chain in covers:
                    cons, rule = _cover_constraints(x, side, chain)
                    built.append(_relationship(a, b, [x, *chain], cons, [rule], events, {"cover": side}))
                    cover_count += 1
                for rel in built:
                    if rel.id not in rels:
                        rels[rel.id] = rel
                        links_total += len(rel.constraints)
                        forms[f"{a.kind}/{b.kind}"] += len(rel.constraints)
    out = [rels[k] for k in sorted(rels)]
    stats = {
        "price_markets": price_markets,
        "read": len(statements),
        "kinds": dict(sorted(kinds.items())),
        "deferred": dict(sorted(deferred.items())),
        "pairs": len(by_pair),
        "series": len(series),
        "families_found": families,
        "relationships": len(out),
        "links": links_total,
        "covers": cover_count,
        "stock_ranges_apart": apart,
        "links_by_kinds": dict(sorted(forms.items())),
        "markets_covered": len({rm.condition_id for r in out for rm in r.markets}),
        "cross_event": sum(r.kind == RelationshipKind.CROSS_EVENT for r in out),
    }
    return LadderResult(out, stats)


def build_price_links(db: Database, settings: Settings, *, dry_run: bool = False,
                      now: datetime | None = None) -> LadderReport:
    """Find the price links of the catalog and save the new ones PROPOSED, exactly as
    ``ladders.build_code_ladders`` saves ladders (deterministic checks first; a stored id is a
    duplicate unless its rules changed or automation suspended it). ``families`` counts the
    pairs of series with links, ``deferred`` the price markets not read, by reason."""
    report = LadderReport(dry_run=dry_run)
    events = {e.event_id: e for e in db.list_events(active_only=False)}
    markets = db.list_markets(active_only=True)
    result = find_price_links(markets, events, settings, now=now)
    report.families = int(result.stats["families_found"])
    report.relationships = len(result.relationships)
    report.deferred = dict(result.stats["deferred"])
    report.stats = result.stats
    save_found(db, settings, result.relationships, markets, events, report, dry_run=dry_run, what="price link")
    return report


def family_id(rel: Relationship) -> str:
    """A short stable id of the two series a price-link relationship joins."""
    info = rel.verification.get(PRICE) or {}
    return hashlib.sha1(repr(info.get("series")).encode()).hexdigest()[:12]
