"""Price links (discovery/prices.py): reading the Binance-candle rule templates, the windows, the
link rules, what defers, and saving through the code-ladder path. Offline."""

import json
import re
from dataclasses import replace
from datetime import UTC, datetime
from decimal import Decimal

import pytest
from typer.testing import CliRunner

import apab.cli as cli
from apab.config import Settings
from apab.discovery.ladders import _event_markets
from apab.discovery.llm import FakeBackend
from apab.discovery.pipeline import check_relationship, run_discovery
from apab.discovery.prices import (
    ABOVE,
    DIP,
    MAX_LINK_MARKETS,
    PRICE,
    RANGE,
    REACH,
    SOURCE,
    STOCK_NOTE,
    _Defer,
    build_price_links,
    find_price_links,
    read_statement,
    read_stock_statement,
)
from apab.models import Event, Market, RelationshipKind, RelationshipStatus
from apab.storage.db import Database

NOW = datetime(2026, 11, 16, 6, 0, tzinfo=UTC)
URL = "https://www.binance.com/en/trade/{b}_USDT"
TAIL = (' Otherwise, this market will resolve to "No."\n\nThe resolution source for this market is Binance, '
        'specifically the {b}/USDT "{side}" prices available at ' + URL + ', with the chart settings on "1m" for '
        "one-minute candles selected on the top bar.\n\nPlease note that the outcome of this market depends solely on "
        "the price data from the Binance {b}/USDT trading pair. Prices from other exchanges, different trading pairs, "
        "or spot markets will not be considered for the resolution of this market.")
HIT = ('This market will immediately resolve to "Yes" if any Binance 1 minute candle for {b}/USDT {window} has a '
       'final {side} price equal to or {cmp} the price specified in the title.' + TAIL)
MONTH = "during the month specified in the title (from 12:00 AM ET on the first day to 11:59 PM ET on the last),"
MONTH_CR = "from the creation of this market through 11:59 PM ET on the last day of the month specified in the title"
WEEK = ("during the date range specified in the title (from 12:00 AM ET on the first date to 11:59 PM ET on the "
        "last)")
DAY = "on the date specified in the title, between 12:00 AM ET and 11:59 PM ET"
YEAR = "between November 24, 2025, 14:00 and December 31, 2026, 23:59 in the ET timezone"
DATE_CR = "from the creation of this market until 11:59 PM ET on the date specified in the title"
CLOSE_TAIL = (' Otherwise, this market will resolve to "No".\n\nThe resolution source for this market is Binance, '
              'specifically the {b}/USDT "Close" prices currently available at ' + URL + ' with "1m" and "Candles" '
              "selected on the top bar.{extra}\n\nPlease note that this market is about the price according to "
              "Binance {b}/USDT, not according to other exchanges or trading pairs.")
CANDLE = ("the Binance 1 minute candle for {b}/USDT closing at 12:00 in the ET timezone (noon) on the date specified "
          "in the title")
ABOVE_TEXT = ('This market will resolve to "Yes" if ' + CANDLE + ' has a final "Close" price higher than the price '
              "specified in the title." + CLOSE_TAIL)
RANGE_TEXT = ('This market will resolve according to the final "Close" price of ' + CANDLE + "." + CLOSE_TAIL)
BRACKETS = (" If the reported value falls exactly between two brackets, then this market will resolve to the higher "
            "range bracket.")
BEYOND = ("This market will immediately resolve to “Yes” if any Binance 1-minute candle for Avalanche (AVAX/USDT) "
          "between the creation of this market and December 31, 2026, 23:59 ET has a final \"High\" or \"Low\" price "
          "equal to or beyond (above for ↑ High Prices, below for ↓ Low Prices) the listed price. Otherwise, the "
          "market will resolve to “No”.\n\nThe resolution source for this market is Binance, specifically the "
          "AVAX/USDT “High” and \"Low\" prices available at:\nhttps://www.binance.com/en/trade/AVAX_USDT\nwith the "
          "chart set to “1m” (one-minute candles) on the top bar.\n\nOnly the Binance AVAX/USDT price feed will be "
          "used.\nPrices from other exchanges, trading pairs, or spot markets will not be considered.")


def settings(**kw) -> Settings:
    s = Settings()
    for k, v in kw.items():
        setattr(s.discovery, k, v)
    return s


def mk(cid, event, question, description, label="", *, end, created="2026-11-01T05:07:00Z", **kw) -> Market:
    return Market(condition_id=cid, question=question, yes_token_id=f"{cid}y", no_token_id=f"{cid}n",
                  event_id=event, event_title=f"Event {event}", description=description, end_date=end,
                  group_item_title=label, created_at=created, **kw)


def hit(cid, event, verb, price, when, window, *, end, b="BTC", coin="Bitcoin", **kw) -> Market:
    low = verb == "dip to"
    text = HIT.format(b=b, window=window, side='"Low"' if low else '"High"',
                      cmp="lower than" if low else "greater than").replace('""', '"')
    return mk(cid, event, f"Will {coin} {verb} ${price} {when}?", text, f"{'↓' if low else '↑'} {price}", end=end, **kw)


def above(cid, event, price, day, *, b="BTC", coin="Bitcoin", **kw) -> Market:
    return mk(cid, event, f"Will the price of {coin} be above ${price} on November {day}?",
              ABOVE_TEXT.format(b=b, extra=" Price precision is determined by the number of decimal places in the "
                                           "source."), price, end=f"2026-11-{day}T17:00:00Z", **kw)


def bracket(cid, event, lo, hi, day, *, b="BTC", coin="Bitcoin", **kw) -> Market:
    if lo is None:
        q, label = f"less than ${hi}", f"<{hi}"
    elif hi is None:
        q, label = f"greater than ${lo}", f">{lo}"
    else:
        q, label = f"between ${lo} and ${hi}", f"{lo}-{hi}"
    return mk(cid, event, f"Will the price of {coin} be {q} on November {day}?",
              RANGE_TEXT.format(b=b, extra=BRACKETS), label, end=f"2026-11-{day}T17:00:00Z", neg_risk=True, **kw)


def events_of(markets, **kw) -> dict[str, Event]:
    return {m.event_id: Event(event_id=m.event_id, slug=m.event_id, title=f"Event {m.event_id}",
                              neg_risk=m.neg_risk, **kw) for m in markets}


def read(m, **kw):
    return read_statement(m, events_of([m], **kw)[m.event_id])


def reason(m, **kw) -> str:
    with pytest.raises(_Defer) as exc:
        read(m, **kw)
    return exc.value.reason


def links(markets, **kw):
    """Every constraint found, as "question -> question" strings with the prices only."""
    res = find_price_links(markets, events_of(markets), settings(**kw), now=NOW)
    out = set()
    for rel in res.relationships:
        cid = {rm.alias: rm.condition_id for rm in rel.markets}
        for c in rel.constraints:
            out.add(re.sub(r"[A-Za-z_][A-Za-z0-9_]*", lambda m, cid=cid: cid.get(m.group(), m.group()), c))
    return out, res


def utc(*a) -> datetime:
    return datetime(*a, tzinfo=UTC)


# ------------------------------------------------------------------------------------------ reading


def test_reads_the_hit_templates_and_their_windows():
    s = read(hit("m", "e", "reach", "100,000", "in November", MONTH, end="2026-12-01T05:00:00Z"))
    assert (s.pair, s.kind, s.lo, s.hi, s.creation) == ("BTC/USDT", REACH, Decimal(100000), None, False)
    # November 2026 in ET (EDT until Nov 1 02:00, EST after): midnight Nov 1 is 04:00Z, 23:59 Nov 30 is 04:59Z
    assert s.window == (utc(2026, 11, 1, 4), utc(2026, 11, 1, 4), utc(2026, 12, 1, 4, 59))
    s = read(hit("m", "e", "dip to", "0.90", "November 16-22", WEEK, end="2026-11-23T05:00:00Z", b="XRP", coin="XRP"))
    assert (s.pair, s.kind, s.lo) == ("XRP/USDT", DIP, Decimal("0.90"))
    assert s.window == (utc(2026, 11, 16, 5), utc(2026, 11, 16, 5), utc(2026, 11, 23, 4, 59))
    s = read(hit("m", "e", "reach", "70,000", "on November 16", DAY, end="2026-11-17T05:00:00Z"))
    assert s.window == (utc(2026, 11, 16, 5), utc(2026, 11, 16, 5), utc(2026, 11, 17, 4, 59))
    s = read(hit("m", "e", "reach", "160,000", "by December 31, 2026", YEAR, end="2027-01-01T05:00:00Z"))
    assert s.window == (utc(2025, 11, 24, 19), utc(2025, 11, 24, 19), utc(2027, 1, 1, 4, 59))
    # a window that starts at market creation: somewhere from 1 h before to 24 h after the recorded time
    s = read(hit("m", "e", "reach", "67,500", "in November", MONTH_CR, end="2026-12-01T05:00:00Z",
                 created="2026-11-13T17:17:00Z"))
    assert s.creation and s.window == (utc(2026, 11, 13, 16, 17), utc(2026, 11, 14, 17, 17), utc(2026, 12, 1, 4, 59))
    s = read(replace(hit("m", "e", "hit", "150", "by March 31, 2027", DATE_CR, end="2027-04-01T04:00:00Z", b="SOL",
                         coin="Solana", created="2026-08-20T18:30:00Z"), group_item_title="by March 31, 2027"))
    assert (s.kind, s.lo, s.end, s.creation) == (REACH, Decimal(150), utc(2027, 4, 1, 3, 59), True)
    # "$150k", and a rule that earlier price action does not count turns a fixed start into a creation start
    m = hit("m", "e", "hit", "150k", "in November", MONTH, end="2026-12-01T05:00:00Z", created="2026-11-10T00:00:00Z")
    m = replace(m, group_item_title="", description=m.description.replace(
        "The resolution source", "Price action before this market's creation will not be considered. The resolution "
                                 "source"))
    s = read(m)
    assert s.lo == Decimal(150000) and s.creation and s.start_lo == utc(2026, 11, 9, 23)
    assert s.start_hi == utc(2026, 11, 11)


def test_reads_the_high_or_low_template_by_question_and_arrow():
    up = mk("u", "e", "Will AVAX reach $14 by December 31, 2026?", BEYOND, "↑ 14", end="2027-01-01T05:00:00Z",
            created="2026-08-25T05:22:29Z")
    down = replace(up, condition_id="d", question="Will AVAX dip to $6 by December 31, 2026?", group_item_title="↓ 6")
    assert (read(up).kind, read(up).lo, read(up).pair) == (REACH, Decimal(14), "AVAX/USDT")
    assert (read(down).kind, read(down).lo, read(down).creation) == (DIP, Decimal(6), True)
    assert reason(replace(up, group_item_title="↓ 14")) == "question_mismatch"  # arrow against the verb
    assert reason(replace(up, group_item_title="")) == "question_mismatch"  # no arrow: the side is not stated


def test_reads_the_close_templates():
    s = read(above("a", "e", "2,400", 16, b="ETH", coin="Ethereum"))
    assert (s.pair, s.kind, s.lo, s.end, s.start_lo) == ("ETH/USDT", ABOVE, Decimal(2400), utc(2026, 11, 16, 17), None)
    s = read(bracket("r", "e", "70,000", "72,000", 16))
    assert (s.kind, s.lo, s.hi, s.end) == (RANGE, Decimal(70000), Decimal(72000), utc(2026, 11, 16, 17))
    assert (read(bracket("r", "e", None, "66,000", 16)).lo, read(bracket("r", "e", None, "66,000", 16)).hi) == (
        None, Decimal(66000))
    assert (read(bracket("r", "e", "84,000", None, 16)).lo, read(bracket("r", "e", "84,000", None, 16)).hi) == (
        Decimal(84000), None)


def test_event_description_may_be_a_title_or_the_same_rules():
    m = hit("m", "e", "reach", "100,000", "in November", MONTH, end="2026-12-01T05:00:00Z")
    for text in ("Event e", "What price will Bitcoin hit before 2027?", "What price will BTC hit November 16-22?",
                 "What price will Bitcoin (BTC) hit before 2027?",
                 "When will Bitcoin hit $150k?", m.description):
        assert read(m, description=text).kind == REACH
    # anything else is not known to be harmless: other rules (another market's, with another window), a rule
    # dressed as a question, free text
    other = hit("x", "e", "dip to", "50,000", "in November", MONTH_CR, end="2026-12-01T05:00:00Z").description
    for text in (other, "Resolves on Coinbase BTC-USD instead of Binance, otherwise per the market rules?",
                 "What price will Bitcoin hit, counting Coinbase too?", "Markets in this event resolve early.",
                 "What price will Bitcoin hit in November according to Coinbase BTC-USD instead of Binance?",
                 "When will Bitcoin hit $100k (only daily closes count)?", "What price will Ethereum hit before 2027?",
                 "What price will Bitcoin (ETH) hit before 2027?",
                 above("a", "e", "70,000", 16).description):
        assert reason(m, description=text) == "event_description"


@pytest.mark.parametrize("change, why", [
    (lambda m: replace(m, description=m.description + " If Binance is unavailable, Coinbase prices are used."),
     "unknown_clause"),
    (lambda m: replace(m, description=m.description.replace("the BTC/USDT \"High\" prices", "the ETH/USDT \"High\" prices")),
     "pair_mismatch"),
    (lambda m: replace(m, description=m.description.replace("trade/BTC_USDT", "trade/ETH_USDT")), "source_mismatch"),
    (lambda m: replace(m, description=m.description.replace("the BTC/USDT \"High\" prices", "the BTC/USDT \"Low\" prices")),
     "source_mismatch"),
    (lambda m: replace(m, description=m.description.replace("The resolution source", "The settlement source")),
     "unknown_clause"),
    (lambda m: replace(m, description=m.description.replace("equal to or greater than", "equal to or lower than")),
     "side_mismatch"),
    (lambda m: replace(m, description=m.description.replace("has a final", "does not have a final")),
     "unknown_statement"),
    (lambda m: replace(m, description=m.description.replace("1 minute candle", "1 hour candle")), "unknown_statement"),
    (lambda m: replace(m, description=m.description.replace("12:00 AM ET on the first day", "9:30 AM ET on the first day")),
     "unknown_window"),
    (lambda m: replace(m, description=m.description.replace(
        "equal to or greater than the price specified in the title",
        "that is higher than any previous Binance 1 minute candle's \"High\" price on any prior date")),
     "unknown_statement"),
    (lambda m: replace(m, description=m.description.replace('on "1m" for one-minute candles',
                                                            'on "1m" and "Mark Price"')), "unknown_clause"),
    (lambda m: replace(m, description=m.description.replace('on "1m" for', 'on "1h" for')), "unknown_clause"),
    (lambda m: replace(m, description=m.description.replace("trade/BTC_USDT,", "trade/BTC_USDT?type=mark,")),
     "unknown_clause"),
    (lambda m: replace(m, description=m.description.replace("for BTC/USDT during", "for BTC/USDT perpetual futures "
                                                            "during")), "source_mismatch"),  # a spot source
    (lambda m: replace(m, description=m.description + " If the reported value falls exactly between two brackets, "
                       "then this market will resolve to the higher range bracket."), "unknown_clause"),
    (lambda m: replace(m, question="Will Ethereum reach $100,000 in November?"), "question_mismatch"),
    (lambda m: replace(m, question="Will Bitcoin not reach $100,000 in November?"), "question_mismatch"),
    (lambda m: replace(m, question="Will Bitcoin dip to $100,000 in November?"), "question_mismatch"),
    (lambda m: replace(m, question="Will Bitcoin close above $100,000 in November?"), "unknown_question"),
    (lambda m: replace(m, question="Will Bitcoin reach $100,000 on November 16?"), "question_mismatch"),
    (lambda m: replace(m, question="Will Bitcoin reach $100,000 in the first week of November?"), "unknown_question"),
    (lambda m: replace(m, group_item_title="↑ 110,000"), "question_mismatch"),
    (lambda m: replace(m, group_item_title="↓ 100,000"), "question_mismatch"),
    (lambda m: replace(m, end_date="2027-02-01T05:00:00Z"), "end_date_mismatch"),
    (lambda m: replace(m, end_date=None), "no_end_date"),
    (lambda m: replace(m, clarifications=("Binance means Binance.com.",)), "clarified"),
    (lambda m: replace(m, description=m.description.replace(MONTH, MONTH_CR), created_at=None), "creation_unknown"),
    (lambda m: replace(m, description=m.description.replace(
        "equal to or greater than the price specified in the title", "equal to or greater than $90,000")),
     "question_mismatch"),
])
def test_anything_unclear_defers(change, why):
    m = hit("m", "e", "reach", "100,000", "in November", MONTH, end="2026-12-01T05:00:00Z")
    assert read(m).kind == REACH
    assert reason(change(m)) == why


def test_close_templates_defer_on_mismatches():
    a, r = above("a", "e", "70,000", 16), bracket("r", "e", "70,000", "72,000", 16)
    assert reason(replace(a, question=r.question)) == "question_mismatch"  # a bracket question under the above rules
    assert reason(replace(r, question=a.question)) == "question_mismatch"
    assert reason(replace(a, group_item_title="72,000")) == "question_mismatch"
    assert reason(replace(r, group_item_title="70,000-74,000")) == "question_mismatch"
    assert reason(replace(r, question=r.question.replace("$72,000", "$68,000"), group_item_title="")) == "question_mismatch"
    assert reason(replace(a, end_date="2026-11-19T17:00:00Z")) == "end_date_mismatch"
    assert reason(replace(a, description=a.description.replace("12:00 in the ET timezone (noon)", "16:00 in the ET "
                                                               "timezone"))) == "unknown_statement"
    assert reason(replace(a, description=a.description.replace("higher than", "lower than"))) == "unknown_statement"
    # brackets: only a negRisk list (at most one wins) with its tie-break sentence; a close has no creation rule
    assert reason(replace(r, neg_risk=False)) == "not_a_bracket_list"
    assert reason(replace(r, description=r.description.replace(BRACKETS, ""))) == "unknown_clause"
    assert reason(replace(a, description=a.description.replace(" Price precision", BRACKETS + " Price precision"))) == \
        "unknown_clause"
    assert reason(replace(a, question=a.question.replace("Bitcoin", "Solana"))) == "question_mismatch"
    assert read(replace(a, question=a.question.replace("Bitcoin", "BTC"))).kind == ABOVE  # the ticker names it too


# ------------------------------------------------------------------------------------------ links


def catalog():
    """Bitcoin on November 18: the close above 68k / 70k / 72k and in brackets, the week's and the
    month's reach and dip lists, and the year's reach list."""
    return [
        above("a68", "above18", "68,000", 18), above("a70", "above18", "70,000", 18), above("a72", "above18", "72,000", 18),
        bracket("r_lo", "price18", None, "68,000", 18), bracket("r68", "price18", "68,000", "70,000", 18),
        bracket("r70", "price18", "70,000", "72,000", 18), bracket("r_hi", "price18", "72,000", None, 18),
        hit("w69", "week", "reach", "69,000", "November 16-22", WEEK, end="2026-11-23T05:00:00Z"),
        hit("w71", "week", "reach", "71,000", "November 16-22", WEEK, end="2026-11-23T05:00:00Z"),
        hit("wd67", "week", "dip to", "67,000", "November 16-22", WEEK, end="2026-11-23T05:00:00Z"),
        hit("m70", "month", "reach", "70,000", "in November", MONTH, end="2026-12-01T05:00:00Z"),
        hit("m80", "month", "reach", "80,000", "in November", MONTH, end="2026-12-01T05:00:00Z"),
        hit("md60", "month", "dip to", "60,000", "in November", MONTH, end="2026-12-01T05:00:00Z"),
        hit("md68", "month", "dip to", "68,000", "in November", MONTH, end="2026-12-01T05:00:00Z"),
        hit("y65", "year", "reach", "65,000", "by December 31, 2026", YEAR, end="2027-01-01T05:00:00Z"),
    ]


def test_links_between_series():
    got, res = links(catalog())
    assert got == {
        # the close above X at noon of the 18th: a High >= X' <= X in the week, the month and the year ...
        "a70 -> w69", "a72 -> w71", "a70 -> m70", "a72 -> m70", "a68 -> y65", "a70 -> y65", "a72 -> y65",
        # ... or else a Low <= X' >= X
        "a68 or md68",
        # a bracket: its lower bound was reached, its upper bound dipped to
        "r68 -> y65", "r70 -> w69", "r70 -> m70", "r70 -> y65", "r_hi -> w71", "r_hi -> m70", "r_hi -> y65",
        "r_lo -> md68",
        # the brackets against the same candle's "above" list, one relationship per "above" market and side.
        # Above X: one of the brackets reaching above X; a bracket starting above X (strictly) is above X
        "at_most_one(r68, r70, r_hi)", "a68 -> (r68 or r70 or r_hi)", "r70 -> a68", "r_hi -> a68",
        "at_most_one(r70, r_hi)", "a70 -> (r70 or r_hi)", "r_hi -> a70",
        "a72 -> r_hi",
        # not above X: one of the brackets starting at or below X; a bracket ending at or below X is not above X
        "at_most_one(r_lo, r68)", "a68 or r_lo or r68", "r_lo -> !a68",
        "at_most_one(r_lo, r68, r70)", "a70 or r_lo or r68 or r70", "r_lo -> !a70", "r68 -> !a70",
        "at_most_one(r_lo, r68, r70, r_hi)", "a72 or r_lo or r68 or r70 or r_hi", "r_lo -> !a72", "r68 -> !a72",
        "r70 -> !a72",
        # a narrower window into a wider one: reach down the thresholds, dip up
        "w71 -> m70", "w69 -> y65", "w71 -> y65", "m70 -> y65", "m80 -> y65", "wd67 -> md68",
    }
    assert res.stats["read"] == 15 and res.stats["deferred"] == {} and res.stats["covers"] == 6
    assert sum(len(r.constraints) for r in res.relationships) == res.stats["links"] >= len(got)
    covers = [r for r in res.relationships if r.verification[PRICE].get("cover")]
    assert len(covers) == 6 and all(sum(rm.condition_id.startswith("a") for rm in r.markets) == 1 for r in covers)
    assert res.stats["kinds"] == {ABOVE: 3, DIP: 3, RANGE: 4, REACH: 5}
    assert all(r.source == SOURCE and r.status is RelationshipStatus.PROPOSED and r.kind is RelationshipKind.CROSS_EVENT
               for r in res.relationships)
    assert find_price_links(list(reversed(catalog())), events_of(catalog()), settings(), now=NOW).relationships == \
        res.relationships  # deterministic, whatever the input order


def test_every_relationship_passes_the_deterministic_checks():
    ms = catalog()
    res = find_price_links(ms, events_of(ms), settings(), now=NOW)
    by_cid = {m.condition_id: m for m in ms}
    by_event: dict[str, list[Market]] = {}
    for m in ms:
        by_event.setdefault(m.event_id, []).append(m)
    for rel in res.relationships:
        assert check_relationship(rel, by_cid, settings(), event_markets=_event_markets(by_event, rel, by_cid),
                                  events=events_of(ms)) == []
        info = rel.verification[PRICE]
        assert info["pair"] == "BTC/USDT" and set(info["statements"]) == {rm.alias for rm in rel.markets}


def test_no_link_outside_the_window_or_across_pairs():
    day19 = [above("b70", "above19", "70,000", 19), bracket("s70", "price19", "70,000", "72,000", 19)]
    got, _ = links([*catalog(), *day19])
    assert not any(("a70" in c or "r70" in c) and ("b70" in c or "s70" in c) for c in got)  # two different candles
    assert "b70 -> w69" in got and "s70 -> !b70" not in got and "a70 -> (s70" not in " ".join(got)
    # the 23rd is after the week of November 16-22
    late = above("c70", "above23", "70,000", 23)
    got, _ = links([*catalog(), late])
    assert "c70 -> m70" in got and not any("c70" in c and c.endswith(("w69", "w71")) for c in got)
    # another coin, and the perpetual future of the same coin, are other pairs
    eth = above("e70", "eth18", "70,000", 18, b="ETH", coin="Ethereum")
    perp = hit("p69", "perp", "reach", "69,000", "November 16-22", WEEK, end="2026-11-23T05:00:00Z")
    perp = replace(perp, description=perp.description.replace("BTC/USDT", "BTC/USDT perpetual futures")
                   .replace("trade/BTC_USDT", "futures/BTCUSDT"))
    # the source decides spot or futures: the same words "BTCUSDT" over a futures chart are the perpetual too
    bare = hit("p68", "perp2", "reach", "68,000", "in November", MONTH, end="2026-12-01T05:00:00Z")
    bare = replace(bare, description=bare.description.replace("BTC/USDT", "BTCUSDT")
                   .replace("trade/BTC_USDT", "futures/BTCUSDT"))
    assert read(perp).pair == read(bare).pair == "BTC/USDT perp"
    got, res = links([a for a in catalog() if a.event_id in ("above18",)] + [eth, perp, bare])
    assert got == {"p69 -> p68"} and res.stats["pairs"] == 3 and res.stats["read"] == 6


def test_the_noon_candle_opens_a_minute_before_noon():
    day = above("a70", "above18", "70,000", 18)  # the candle that closes at 12:00 ET opened at 11:59

    def since(clock):
        window = f"between November 18, 2026, {clock} and December 31, 2026, 23:59 in the ET timezone"
        return hit("y69", "year", "reach", "69,000", "by December 31, 2026", window, end="2027-01-01T05:00:00Z")
    assert links([day, since("11:59")])[0] == {"a70 -> y69"}
    assert links([day, since("12:00")])[0] == set()  # the window's first candle opens at noon
    # the last candle of a window is the one that opens at 11:59 PM; noon of the last day is inside
    week = hit("w69", "week", "reach", "69,000", "November 12-18", WEEK, end="2026-11-19T05:00:00Z")
    assert links([day, week])[0] == {"a70 -> w69"}


def test_a_creation_window_made_before_its_period_does_not_cover_the_days_before():
    # "reach $100,000 in December", from the creation of the market, created on November 28: read literally it
    # counts November 28-30, read by its title it does not - so nothing of November is linked into it
    dec = hit("d100", "dec", "reach", "100,000", "in December", MONTH_CR, end="2027-01-01T05:00:00Z",
              created="2026-11-28T17:17:00Z")
    s = read(dec)
    assert (s.start_lo, s.start_hi) == (utc(2026, 11, 28, 16, 17), utc(2026, 12, 1, 5))
    nov30 = above("a100", "above30", "100,000", 30)
    week = hit("w101", "week", "reach", "101,000", "November 30-December 6", WEEK, end="2026-12-07T05:00:00Z")
    dec2 = replace(above("b100", "above2", "100,000", 30), question="Will the price of Bitcoin be above $100,000 on "
                   "December 2?", end_date="2026-12-02T17:00:00Z")
    res = find_price_links([dec, nov30, week, dec2], events_of([dec, nov30, week, dec2]), settings(),
                           now=utc(2026, 11, 30, 6))
    assert [r.constraints for r in res.relationships] == [["M_100_000 -> M_100_000_2"]]
    assert [rm.condition_id for rm in res.relationships[0].markets] == ["b100", "d100"]


def test_creation_windows_nest_only_with_a_margin():
    def week(created):
        return hit("w", "week", "reach", "69,000", "November 16-22", MONTH_CR.replace("month", "date range"),
                   end="2026-11-23T05:00:00Z", created=created)
    day = above("a70", "above18", "70,000", 18)  # noon ET of the 18th: 17:00Z
    assert links([day, week("2026-11-17T16:00:00Z")])[0] == {"a70 -> w"}  # created 25 h before the close
    assert links([day, week("2026-11-17T18:00:00Z")])[0] == set()  # 23 h before: its window may not have started
    # ... unless the market is known to exist by then: at 06:00Z of the 18th it had been created
    late = find_price_links([day, week("2026-11-17T18:00:00Z")], events_of([day, week("")]), settings(),
                            now=utc(2026, 11, 18, 6))
    assert [r.constraints for r in late.relationships] == [["M_70_000 -> M_69_000"]]
    # a creation window into a fixed one: its earliest possible start must be inside
    month = hit("m60", "month", "reach", "60,000", "in November", MONTH, end="2026-12-01T05:00:00Z")
    got, res = links([week("2026-11-16T08:00:00Z"), month])
    assert got == {"w -> m60"} and any("market creation" in n for n in res.relationships[0].risks)
    # ... and never the other way round, nor between two creation windows created together
    year_cr = hit("y60", "year", "hit", "60k", "by December 31, 2026", DATE_CR, end="2027-01-01T05:00:00Z",
                  created="2026-11-16T08:30:00Z")
    year_cr = replace(year_cr, group_item_title="by December 31, 2026")
    assert links([week("2026-11-16T08:00:00Z"), year_cr])[0] == set()
    assert links([week("2026-11-18T08:00:00Z"), year_cr])[0] == {"w -> y60"}  # created two days later
    # one event, markets added later with a creation window: the late one implies the early list's lower rungs
    early = hit("d60", "month", "dip to", "60,000", "in November", MONTH_CR, end="2026-12-01T05:00:00Z",
                created="2026-11-05T16:49:00Z")
    late = hit("d48", "month", "dip to", "48,000", "in November", MONTH_CR, end="2026-12-01T05:00:00Z",
               created="2026-11-14T16:49:00Z")
    got, res = links([early, late])
    assert got == {"d48 -> d60"} and res.relationships[0].kind is RelationshipKind.INTRA_EVENT


def test_markets_not_looked_at():
    ms = catalog()
    ms[0] = replace(ms[0], end_date="2026-11-10T17:00:00Z", question=ms[0].question.replace("18", "10"))  # ended
    ms[1] = replace(ms[1], active=False)
    other = mk("x", "sports", "Will the Jets win?", "Resolves Yes if the Jets win.", end="2026-12-01T00:00:00Z")
    res = find_price_links([*ms, other], events_of([*ms, other]), settings(), now=NOW)
    assert res.stats["price_markets"] == 15 and res.stats["deferred"] == {"ended": 1, "not_candidate": 1}
    closed = events_of(ms)
    closed["week"] = replace(closed["week"], closed=True)
    res = find_price_links(ms, closed, settings(), now=NOW)
    assert res.stats["deferred"]["event_closed"] == 3


def test_covers_need_an_unbroken_chain_to_an_open_end():
    a = above("a70", "above18", "70,000", 18)
    lo, mid, hi, top = (bracket("r_lo", "price18", None, "68,000", 18), bracket("r68", "price18", "68,000", "70,000", 18),
                        bracket("r70", "price18", "70,000", "72,000", 18), bracket("r_hi", "price18", "72,000", None, 18))
    full = {"at_most_one(r70, r_hi)", "a70 -> (r70 or r_hi)", "r_hi -> a70",
            "at_most_one(r_lo, r68, r70)", "a70 or r_lo or r68 or r70", "r_lo -> !a70", "r68 -> !a70"}
    assert links([a, lo, mid, hi, top])[0] == full
    # the open top bracket is missing (not tradeable, say): nothing says where a Close above 72k lands
    assert links([a, lo, mid, hi])[0] == {"at_most_one(r_lo, r68, r70)", "a70 or r_lo or r68 or r70", "r_lo -> !a70",
                                          "r68 -> !a70"}
    # a hole below: only the top side is covered; the bottom keeps its nearest pairwise link
    assert links([a, lo, hi, top])[0] == {"at_most_one(r70, r_hi)", "a70 -> (r70 or r_hi)", "r_hi -> a70", "r_lo -> !a70"}
    # an "above" threshold inside a bracket: that bracket is in both chains and linked to neither side
    inside = above("a71", "above18", "71,000", 18)
    got = links([inside, lo, mid, hi, top])[0]
    assert got == {"at_most_one(r70, r_hi)", "a71 -> (r70 or r_hi)", "r_hi -> a71",
                   "at_most_one(r_lo, r68, r70)", "a71 or r_lo or r68 or r70", "r_lo -> !a71", "r68 -> !a71"}
    # the two sides are never one relationship (together they would claim that some bracket must win)
    res = links([a, lo, mid, hi, top])[1]
    assert sorted(r.verification[PRICE]["cover"] for r in res.relationships) == ["bottom", "top"]


def test_a_bracket_bound_counts_only_where_a_neighbour_shares_it():
    # a list with gaps: a Close of 71,999.50 lies between two brackets and the tie-break gives it to the higher one,
    # which then wins with a Close below its lower bound
    g1, g2 = bracket("g1", "price18", "70,000", "71,999", 18), bracket("g2", "price18", "72,000", "73,999", 18)
    week = hit("w72", "week", "reach", "72,000", "November 16-22", WEEK, end="2026-11-23T05:00:00Z")
    low = hit("w70", "week", "reach", "70,000", "November 16-22", WEEK, end="2026-11-23T05:00:00Z")
    dip = hit("d74", "week", "dip to", "74,000", "November 16-22", WEEK, end="2026-11-23T05:00:00Z")
    a = above("a69", "above18", "69,000", 18)
    assert links([g1, g2, week, low, dip, a])[0] == {"a69 or d74", "g1 -> d74", "g2 -> d74"}  # upper bounds only
    # the same list without gaps: the shared lower bound is used, the lowest one (no neighbour shown) is not
    h1, h2 = bracket("h1", "price18", "70,000", "72,000", 18), bracket("h2", "price18", "72,000", "74,000", 18)
    assert links([h1, h2, week, low, dip, a])[0] == {"a69 or d74", "h1 -> d74", "h2 -> d74", "h2 -> w72", "h2 -> a69"}


def test_long_series_are_split_into_small_relationships():
    prices = [f"{60 + i},000" for i in range(12)]
    ms = [above(f"a{i}", "above18", p, 18) for i, p in enumerate(prices)]
    ms += [hit(f"m{i}", "month", "reach", p, "in November", MONTH, end="2026-12-01T05:00:00Z")
           for i, p in enumerate(prices)]
    got, res = links(ms)
    assert got == {f"a{i} -> m{i}" for i in range(12)}
    assert len(res.relationships) == 2 and all(len(r.markets) <= MAX_LINK_MARKETS for r in res.relationships)
    assert [r.verification[PRICE]["chunks"] for r in res.relationships] == [2, 2]


# ------------------------------------------------------------------------------------------ catalog


@pytest.fixture
def db(tmp_path):
    d = Database(tmp_path / "prices.db")
    yield d
    d.close()


def store(db: Database, markets) -> None:
    db.upsert_events(events_of(markets).values())
    db.upsert_markets(markets)


def test_build_saves_proposed_and_rerun_is_idempotent(db):
    store(db, catalog())
    s = settings()
    report = build_price_links(db, s, dry_run=True, now=NOW)
    assert report.relationships >= 5 and report.saved == report.relationships and db.list_relationships() == []
    report = build_price_links(db, s, now=NOW)
    assert report.saved == report.relationships and report.check_failed == 0 and report.deferred == {}
    stored = db.list_relationships()
    assert {r.id for r in stored} == set(report.saved_ids)
    assert all(r.status is RelationshipStatus.PROPOSED and r.source == SOURCE for r in stored)
    again = build_price_links(db, s, now=NOW)
    assert again.saved == 0 and again.duplicates == report.saved


async def test_run_discovery_runs_the_price_links_unless_switched_off(db, monkeypatch):
    import apab.discovery.prices as prices

    real = prices.find_price_links
    monkeypatch.setattr(prices, "find_price_links", lambda *a, **kw: real(*a, **{**kw, "now": NOW}))
    store(db, catalog())
    quiet = {"title_screen": False, "code_ladders": False}
    off = await run_discovery(db, settings(code_price_links=False, **quiet), FakeBackend([]), max_groups=0)
    assert off.price_links_saved == 0 and db.list_relationships() == []
    rep = await run_discovery(db, settings(**quiet), FakeBackend([]), max_groups=0)
    assert rep.price_links_saved == len(rep.price_link_ids) > 0 and rep.price_links_check_failed == 0
    assert rep.price_families > 0 and rep.errors == []
    assert {r.id for r in db.list_relationships() if r.source == SOURCE} == set(rep.price_link_ids)


def test_cli_discover_prices(tmp_path, monkeypatch):
    import apab.discovery.prices as prices

    real = prices.find_price_links
    monkeypatch.setattr(prices, "find_price_links", lambda *a, **kw: real(*a, **{**kw, "now": NOW}))
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("APAB_CONFIG", raising=False)
    cfg = tmp_path / "config.toml"
    cfg.write_text(f'[general]\ndata_dir = "{tmp_path / "data"}"\ndb_path = "{tmp_path / "data" / "x.db"}"\n')
    db = Database(tmp_path / "data" / "x.db")
    store(db, [*catalog(), replace(catalog()[0], condition_id="odd", description=catalog()[0].description + " Unless not.")])
    db.close()
    runner = CliRunner()
    res = runner.invoke(cli.app, ["--config", str(cfg), "discover", "prices", "--dry-run", "--json"],
                        env={"COLUMNS": "250"})
    assert res.exit_code == 0, res.output
    data = json.loads(res.output)
    assert data["dry_run"] is True and data["saved"] == data["relationships"] > 0 and data["saved_ids"] == []
    assert data["deferred"] == {"unknown_clause": 1}
    res = runner.invoke(cli.app, ["--config", str(cfg), "discover", "prices"], env={"COLUMNS": "250"})
    assert res.exit_code == 0, res.output
    assert "15 of 16 price market(s) read" in res.output and "unknown_clause" in res.output
    res = runner.invoke(cli.app, ["--config", str(cfg), "discover", "prices"], env={"COLUMNS": "250"})
    assert "saved: 0; already stored:" in res.output


# ------------------------------------------------------------------------------------ stocks (Pyth)

SPLITS = ("In the event of a stock split, reverse stock split, or similar corporate action affecting the listed {what} "
          "during the listed time frame, this market will resolve based on split-adjusted prices as displayed on "
          "Pyth.\n\nThe target price will be adjusted proportionally to reflect any stock splits. Resolution will be "
          "based on the historical price data as shown on Pyth after any adjustments have been applied.")
STOCK_HIT = (
    'This market will resolve to "Yes" if, at any point after market creation and during {when}, any 1-minute '
    'candle for {name} ({t}) has a final "High" or "Low" price equal to or beyond (above for ↑ High Prices, below '
    'for ↓ Low Prices) the listed price. Otherwise, this market will resolve to "No".\n\nOnly prices achieved '
    "during the regular trading hours of the primary exchange on which the listed security trades (typically 9:30 "
    "AM – 4:00 PM ET) will be considered. Prices occurring during pre-market or after-hours trading will not "
    "qualify.\n\nPrices will be used exactly as published by Pyth, without rounding.\n\n"
    + SPLITS.format(what="company") + "\n\nThe resolution source for this market is Pyth — specifically, the "
    '{name} ({t}) "High" and "Low" prices available at https://pythdata.app/explore/Equity.US.{t}%2FUSD, with the '
    "chart settings configured for 1-minute candles.\n\nHistorical 1-minute candles may be accessed by appending a "
    'Unix timestamp (seconds) to the Pyth chart URL using the "t=" parameter. Any timestamp within the listed '
    "market time frame may be used to view the relevant candle data (e.g., "
    "https://pythdata.app/explore/Equity.US.{t}%2FUSD?t=1773432000)\n\nIf the relevant Pyth data is unavailable due "
    "to a system outage, data failure, or other technical disruption that prevents verification of the required "
    "1-minute candle data, the official daily high/low price published by the primary exchange on which the listed "
    "security trades will be used to determine whether the listed price was reached during the applicable trading "
    "session.")
STOCK_WEEK = (
    "This market will resolve according to the Close price for {name} ({t}) on the final day of trading of the week "
    "specified in the title (normally Friday).\n\nIf the reported value falls exactly between two brackets, then "
    "this market will resolve to the higher range bracket.\n\nClosing prices will be used exactly as published by "
    "Pyth, without rounding.\n\nFor a standard full trading session, the closing price refers to the Pyth "
    '"Close" value of the 1-minute candle corresponding to the final minute of regular trading hours on the primary '
    'exchange. If the relevant session is shortened (for example, due to a market-holiday schedule), the Pyth '
    '"Close" value of the 1-minute candle corresponding to the final minute of that shortened session will be '
    'used.\n\nIf the relevant day has no valid Pyth Close value for the 1-minute candle corresponding to the end of '
    "regular trading hours on the primary exchange, the market will use the last valid Pyth price achieved during "
    "the regular trading hours of the primary exchange as the effective closing price. If no valid Pyth price "
    "exists for that trading day due to a system outage, data failure, or other technical disruption, the official "
    "closing price published by the primary exchange on which the listed security trades will be used to determine "
    "the closing price for that day.\n\n" + SPLITS.format(what="security") + "\n\nThe resolution source for this "
    'market will be Pyth, specifically the "Close" values for the relevant 1-minute candle for {name} ({t}) '
    "available at https://pythdata.app/explore/Equity.US.{t}%2FUSD.")
WEEK_END, MONTH_END, LISTED = "2026-11-20T21:00:00Z", "2026-12-01T04:59:59Z", "2026-11-13T23:00:00Z"


def stock_hit(cid, event, side, price, *, week=True, name="NVIDIA", t="NVDA", **kw) -> Market:
    when, q = (("the week of November 16 2026", "Week of November 16 2026") if week else ("November 2026", "in November"))
    kw.setdefault("end", WEEK_END if week else MONTH_END)
    kw.setdefault("created", LISTED)
    return mk(cid, event, f"Will {name} ({t}) hit ({side}) ${price} {q}?", STOCK_HIT.format(when=when, name=name, t=t),
              f"{'↓' if side == 'LOW' else '↑'} ${price}", **kw)


def stock_week(cid, event, lo, hi, *, name="NVIDIA", t="NVDA", **kw) -> Market:
    if lo is None:
        q, label = f"<${hi}", f"<${hi}"
    elif hi is None:
        q, label = f">${lo}", f">${lo}"
    else:
        q, label = f"${lo}-${hi}", f"${lo}-${hi}"
    kw.setdefault("end", WEEK_END)
    kw.setdefault("created", LISTED)
    return mk(cid, event, f"Will {name} ({t}) close at {q} on the final day of trading of the week of Nov 16 – Nov 20?",
              STOCK_WEEK.format(name=name, t=t), label, neg_risk=True, **kw)


def stock_catalog() -> list[Market]:
    return [stock_hit("wh164", "wk", "HIGH", 164), stock_hit("wh172", "wk", "HIGH", 172),
            stock_hit("wl148", "wk", "LOW", 148), stock_hit("wl156", "wk", "LOW", 156),
            stock_hit("mh160", "mo", "HIGH", 160, week=False, created="2026-11-02T15:00:00Z"),
            stock_hit("ml150", "mo", "LOW", 150, week=False, created="2026-11-02T15:00:00Z"),
            stock_week("c1", "cl", None, 150), stock_week("c2", "cl", 150, 160), stock_week("c3", "cl", 160, 170),
            stock_week("c4", "cl", 170, None)]


def sread(m, **kw):
    return read_stock_statement(m, events_of([m], **kw)[m.event_id], NOW)


def sreason(m, **kw) -> str:
    with pytest.raises(_Defer) as exc:
        sread(m, **kw)
    return exc.value.reason


def test_reads_the_stock_templates():
    s = sread(stock_hit("a", "wk", "HIGH", "427.50"))
    assert (s.pair, s.kind, s.lo, s.creation) == ("Pyth NVDA", REACH, Decimal("427.50"), True)
    # "after market creation and during the week": from Monday 12:00 AM ET (listed the Friday before) to Friday night
    assert (s.start_lo, s.start_hi, s.end) == (utc(2026, 11, 16, 5), utc(2026, 11, 16, 5), utc(2026, 11, 21, 4, 59))
    s = sread(stock_hit("a", "mo", "LOW", 150, week=False, created="2026-11-10T17:41:00Z"))
    assert (s.kind, s.lo) == (DIP, 150)
    assert (s.start_lo, s.start_hi, s.end) == (utc(2026, 11, 10, 16, 41), utc(2026, 11, 11, 17, 41), utc(2026, 12, 1, 4, 59))
    s = sread(stock_week("a", "cl", 150, 160, name="Micron Technology, Inc.", t="MU"))
    assert (s.pair, s.kind, s.lo, s.hi, s.creation) == ("Pyth MU", RANGE, 150, 160, False)
    # the close: not before Monday's open (9:30 ET), not after Friday's close (4:00 PM ET)
    assert (s.start_lo, s.end) == (utc(2026, 11, 16, 14, 30), utc(2026, 11, 20, 21))
    assert (sread(stock_week("a", "cl", None, 150)).hi, sread(stock_week("a", "cl", 170, None)).lo) == (150, 170)


@pytest.mark.parametrize("change, why", [
    (lambda m: replace(m, description=m.description + " Unless trading is halted."), "unknown_statement"),
    (lambda m: replace(m, description=m.description.replace("9:30 AM", "4:00 AM")), "unknown_statement"),
    (lambda m: replace(m, description=m.description.replace("Equity.US.NVDA%2FUSD,", "Equity.US.AMD%2FUSD,")), "unknown_statement"),
    (lambda m: replace(m, description=m.description + " If NVIDIA (NVDA) does not trade, this market will resolve 50-50."),
     "fifty_fifty"),
    (lambda m: replace(m, clarifications=("Halts count.",)), "clarified"),
    (lambda m: replace(m, question=m.question.replace("NVIDIA (NVDA)", "NVIDIA (AMD)")), "question_mismatch"),
    (lambda m: replace(m, question=m.question.replace("NVIDIA", "Nvidia Corp")), "question_mismatch"),
    (lambda m: replace(m, question=m.question.replace("(HIGH)", "(LOW)")), "question_mismatch"),  # label says ↑
    (lambda m: replace(m, group_item_title="↑ $165"), "question_mismatch"),
    (lambda m: replace(m, question=m.question.replace("November 16 2026", "November 23 2026")), "question_mismatch"),
    (lambda m: replace(m, question=m.question.replace("Week of November 16 2026", "in November")), "question_mismatch"),
    (lambda m: replace(m, question=m.question.replace("hit (HIGH)", "reach")), "unknown_question"),
    (lambda m: replace(m, end_date="2026-11-27T21:00:00Z"), "end_date_mismatch"),
    (lambda m: replace(m, end_date=None), "no_end_date"),
    (lambda m: replace(m, created_at=None), "creation_unknown"),
    (lambda m: replace(m, neg_risk=True), "question_mismatch"),
])
def test_stock_hits_defer_on_anything_unclear(change, why):
    assert sreason(change(stock_hit("a", "wk", "HIGH", 164))) == why


def test_stock_weeks_start_on_a_monday_and_closes_defer_on_mismatches():
    odd = stock_hit("a", "wk", "HIGH", 164)
    odd = replace(odd, question=odd.question.replace("November 16", "November 17"),
                  description=odd.description.replace("November 16", "November 17"))
    assert sreason(odd) == "question_mismatch"
    c = stock_week("a", "cl", 150, 160)
    assert sread(replace(c, question=c.question.replace("NVIDIA", "Nvidia"))).pair == "Pyth NVDA"  # the ticker names it
    for change, why in (
            (lambda m: replace(m, question=m.question.replace("(NVDA)", "(AMD)")), "question_mismatch"),
            (lambda m: replace(m, group_item_title="$150-$165"), "question_mismatch"),
            (lambda m: replace(m, question=m.question.replace("$150-$160", "$160-$150"), group_item_title="$160-$150"),
             "question_mismatch"),
            (lambda m: replace(m, question=m.question.replace("Nov 20", "Nov 27")), "question_mismatch"),
            (lambda m: replace(m, question=m.question.replace("Nov 16", "Nov 17")), "end_date_mismatch"),
            (lambda m: replace(m, neg_risk=False), "not_a_bracket_list"),
            (lambda m: replace(m, end_date="2026-12-20T21:00:00Z"), "end_date_mismatch"),
            (lambda m: replace(m, description=m.description.replace(BRACKETS.strip(), "")), "unknown_statement")):
        assert sreason(change(c)) == why
    assert sreason(c, description="Some other rules.") == "event_description"


def test_stock_links():
    got, res = links(stock_catalog())
    assert res.stats["read"] == 10 and res.stats["deferred"] == {}
    assert got == {
        # a week's hit is the month's hit (the week lies inside the month; the month list was listed earlier)
        "wh164 -> mh160", "wh172 -> mh160", "wl148 -> ml150",
        # the weekly close in a bracket: every "hit (HIGH)" below its lower bound was reached and every "hit
        # (LOW)" above its upper bound dipped to, that week and that month (the nearest one is written)
        "c4 -> wh164", "c4 -> mh160", "c1 -> wl156",
    }
    # ... but only at least 0.5% beyond the bound: late on the final day the close can fall back to the last
    # Pyth price and the hit markets to the exchange's high / low, which differ by cents
    assert "c3 -> mh160" not in got and "c1 -> ml150" not in got
    assert "c3 -> wh164" not in got and "c2 -> wl156" not in got  # 164 is above c3's lower bound, 156 below c2's upper
    assert all(STOCK_NOTE in r.risks for r in res.relationships)
    assert all("Pyth 1-minute-candle" in r.reasoning and "NVDA" in r.title for r in res.relationships)
    by_cid = {m.condition_id: m for m in stock_catalog()}
    by_event: dict[str, list[Market]] = {}
    for m in stock_catalog():
        by_event.setdefault(m.event_id, []).append(m)
    for rel in res.relationships:
        assert check_relationship(rel, by_cid, settings(), event_markets=_event_markets(by_event, rel, by_cid),
                                  events=events_of(stock_catalog())) == []


def test_stock_links_need_the_whole_week_inside_the_window_and_one_ticker():
    late = [stock_hit("wh164", "wk", "HIGH", 164, created="2026-11-17T15:00:00Z"),  # listed on Tuesday
            stock_week("c3", "cl", 160, 170), stock_week("c2", "cl", 150, 160), stock_week("c4", "cl", 170, None),
            stock_week("c1", "cl", None, 150)]
    assert links(late, )[0] == set()  # the close may be Monday's (a holiday week): before the hit market existed
    other = [stock_hit("wh164", "wk", "HIGH", 164, name="AMD", t="AMD"), *late[1:]]
    assert links(other)[0] == set()
    # a month's hit list against the close of a week that ends in the next month
    q = "Will NVIDIA (NVDA) close at {} on the final day of trading of the week of Nov 30 – Dec 4?"
    nxt = [replace(stock_week(f"n{i}", "cl2", lo, hi, end="2026-12-04T21:00:00Z"),
                   question=q.format(f"${lo}-${hi}" if lo and hi else (f"<${hi}" if hi else f">${lo}")))
           for i, (lo, hi) in enumerate([(None, 150), (150, 160), (160, None)])]
    month = stock_hit("mh150", "mo", "HIGH", 150, week=False, created="2026-11-02T15:00:00Z")
    assert sread(nxt[1]).end == utc(2026, 12, 4, 21) and links([month, *nxt])[0] == set()


def test_stock_lists_on_different_price_bases_are_not_linked():
    # a 10-for-1 split on Nov 9: the month list (listed Nov 2, before it) has its targets divided by ten under
    # the rules, the week list (listed Nov 13, after it) is written in the new prices
    month = [stock_hit("ml900", "mo", "LOW", 900, week=False, created="2026-11-02T15:00:00Z"),
             stock_hit("ml1000", "mo", "LOW", 1000, week=False, created="2026-11-02T15:00:00Z")]
    week = [stock_hit("wl105", "wk", "LOW", 105), stock_hit("wl110", "wk", "LOW", 110)]
    close = [stock_week("c1", "cl", None, 110), stock_week("c2", "cl", 110, 115), stock_week("c3", "cl", 115, None)]
    got, res = links([*month, *week, *close])
    assert not any("ml" in c for c in got) and res.stats["stock_ranges_apart"] >= 2
    assert "c1 -> wl110" not in got  # 110 is the bound itself: inside the margin
    near = [stock_hit("ml120", "mo", "LOW", 120, week=False, created="2026-11-02T15:00:00Z")]
    assert "wl110 -> ml120" in links([*near, *week])[0]  # ladders a few percent apart are one price base
