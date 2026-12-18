"""Value slots (apab.discovery.slots): numbers, dates and times found in market texts."""

from __future__ import annotations

from datetime import date

import pytest

from apab.discovery.slots import (
    DATE,
    NUMBER,
    PLACEHOLDERS,
    TIME,
    YEAR_WINDOW_DAYS,
    Slot,
    find_slots,
    infer_year,
    skeleton,
)


def kinds(text: str) -> list[tuple[str, str]]:
    return [(s.kind, s.raw) for s in find_slots(text)]


def only(text: str) -> Slot:
    (slot,) = find_slots(text)
    return slot


def ordinal(y: int, m: int, d: int) -> float:
    return float(date(y, m, d).toordinal())


# --------------------------------------------------------------------------------------
# numbers
# --------------------------------------------------------------------------------------


@pytest.mark.parametrize(("text", "raw", "value", "unit"), [
    ("$1.5B", "$1.5B", 1.5e9, "$"),
    ("$100k", "$100k", 1e5, "$"),
    ("$100K", "$100K", 1e5, "$"),
    ("2.5m", "2.5m", 2.5e6, ""),
    ("$3M", "$3M", 3e6, "$"),
    ("$2mn", "$2mn", 2e6, "$"),
    ("$4bn", "$4bn", 4e9, "$"),
    ("1.2T", "1.2T", 1.2e12, ""),
    ("$5 million", "$5 million", 5e6, "$"),
    ("7 Billion", "7 Billion", 7e9, ""),
    ("3 trillion", "3 trillion", 3e12, ""),
    ("12 thousand", "12 thousand", 12e3, ""),
    ("$120,000", "$120,000", 120_000.0, "$"),
    ("1,000,000.50", "1,000,000.50", 1_000_000.5, ""),
    ("US$5", "US$5", 5.0, "$"),
    (".5", ".5", 0.5, ""),
    ("0.1k", "0.1k", 100.0, ""),  # scaled exactly (decimal), not 100.00000000000001
])
def test_money_and_scaled_numbers(text, raw, value, unit):
    slot = only(f"reach {text} by then")
    assert (slot.kind, slot.raw, slot.value, slot.unit, slot.sign) == (NUMBER, raw, value, unit, 1)
    assert (slot.year, slot.month, slot.day) == (None, None, None)


@pytest.mark.parametrize(("text", "value", "unit"), [
    ("3.5%", 3.5, "%"),
    ("3.5 %", 3.5, "%"),
    ("4 percent", 4.0, "%"),
    ("4 per cent", 4.0, "%"),
    ("99c", 99.0, "c"),
    ("99¢", 99.0, "c"),
    ("5 cents", 5.0, "c"),
    ("25 bps", 25.0, "bps"),
    ("25bps", 25.0, "bps"),
    ("50 basis points", 50.0, "bps"),
    ("90°F", 90.0, "°F"),
    ("30 °C", 30.0, "°C"),
    ("90°", 90.0, "°"),
    ("100 degrees", 100.0, "°"),
])
def test_units(text, value, unit):
    slot = only(f"above {text} at close")
    assert (slot.kind, slot.raw, slot.value, slot.unit) == (NUMBER, text, value, unit)


def test_signs_and_spreads():
    spread = find_slots("Lakers (-5.5) vs Celtics (+3.5), total -0, swing −3 points")
    assert [(s.raw, s.value, s.sign) for s in spread] == [
        ("-5.5", -5.5, -1), ("+3.5", 3.5, 1), ("-0", 0.0, 0), ("−3", -3.0, -1)]
    assert str(spread[2].value) == "0.0"  # no negative zero
    assert [(s.raw, s.value, s.unit) for s in find_slots("lose $-5 or -$5")] == [("$-5", -5.0, "$"), ("-$5", -5.0, "$")]


def test_hyphens_are_not_signs():
    # a score / range: two numbers, the hyphen is a separator
    assert [(s.raw, s.value) for s in find_slots("a 2-0 win")] == [("2", 2.0), ("0", 0.0)]
    assert [(s.raw, s.value) for s in find_slots("between 100-200 votes")] == [("100", 100.0), ("200", 200.0)]
    assert [(s.raw, s.value) for s in find_slots("the 2026-27 season")] == [("2026", 2026.0), ("27", 27.0)]
    assert [s.value for s in find_slots("Trump - 5")] == [5.0]


def test_ordinals_are_numbers_with_unit_ord():
    for text, value in (("the 12th", 12.0), ("1st place", 1.0), ("2nd", 2.0), ("3rd", 3.0), ("21st", 21.0)):
        slot = only(text)
        assert (slot.kind, slot.value, slot.unit) == (NUMBER, value, "ord")
    assert kinds("a 1st-round pick") == [(NUMBER, "1st")]


@pytest.mark.parametrize(("text", "expected"), [
    ("COVID-19 cases", []),  # part of a name (letter + hyphen)
    ("Q3 earnings", []),  # attached to a letter
    ("FY2026 revenue", []),
    ("H5N1 outbreak", []),
    ("5G phones", []),  # followed by a letter that is no scale/unit
    ("3D printing", []),
    ("100ms latency", []),
    ("a 10x return", []),
    ("version 1.2.3", []),  # a dotted version
    ("dated 12.11.2026", []),  # dotted dates are not recognised (stay literal: conservative)
    ("S&P 500 above 6,000", [(NUMBER, "6,000")]),  # the index name's number is part of the name
    ("S&P500 index", []),
    ("Nasdaq-100 above 20,000", [(NUMBER, "20,000")]),
    ("NASDAQ 100 closes", []),
    ("Russell 2000 up", []),
    ("FTSE 100 and Nikkei 225 and Euro Stoxx 50", []),
    ("S&P 5000", [(NUMBER, "5000")]),  # not an index name
    ("Top 10 finish", [(NUMBER, "10")]),  # a count: a slot
    ("Over 2.5 goals", [(NUMBER, "2.5")]),
    ("Game 7", [(NUMBER, "7")]),
    ("Over/Under 215.5", [(NUMBER, "215.5")]),
    ("A$5 or US$5", [(NUMBER, "US$5")]),  # a currency sign glued to a letter is not ours
    ("in 2026", [(NUMBER, "2026")]),  # a bare year is a number (a date needs a month)
    ("3+ goals", [(NUMBER, "3")]),  # the "+" postfix stays text
    ("$100k+", [(NUMBER, "$100k")]),
    ("above 100.", [(NUMBER, "100")]),  # a sentence's full stop is not a decimal point
    ("5 millions", [(NUMBER, "5")]),  # not a scale word: unscaled
])
def test_numbers_inside_words_and_names(text, expected):
    assert kinds(text) == expected


# --------------------------------------------------------------------------------------
# dates
# --------------------------------------------------------------------------------------


@pytest.mark.parametrize(("text", "y", "m", "d"), [
    ("November 12, 2026", 2026, 11, 12),
    ("November 12 2026", 2026, 11, 12),
    ("Nov. 12, 2026", 2026, 11, 12),
    ("Nov 12th, 2026", 2026, 11, 12),
    ("12 November 2026", 2026, 11, 12),
    ("12th of November, 2026", 2026, 11, 12),
    ("2026-11-12", 2026, 11, 12),
    ("Sept. 3rd 2026", 2026, 9, 3),
    ("SEPT 30, 2026", 2026, 9, 30),
    ("december 31, 2026", 2026, 12, 31),
    ("May 5, 2026", 2026, 5, 5),
    ("Feb 29, 2028", 2028, 2, 29),
])
def test_dates_with_year(text, y, m, d):
    slot = only(f"by {text} at the latest")
    assert (slot.kind, slot.raw, slot.year, slot.month, slot.day) == (DATE, text, y, m, d)
    assert slot.value == ordinal(y, m, d)
    assert (slot.unit, slot.sign) == ("", 0)


@pytest.mark.parametrize(("text", "m", "d"), [
    ("Nov. 12", 11, 12),
    ("Nov 12", 11, 12),
    ("November 12th", 11, 12),
    ("12th of Nov", 11, 12),
    ("3 November", 11, 3),
    ("5 Nov.", 11, 5),
    ("Jan 1", 1, 1),
])
def test_dates_without_year_have_no_value(text, m, d):
    slot = only(f"before {text}?")
    assert (slot.kind, slot.raw, slot.year, slot.month, slot.day, slot.value) == (DATE, text, None, m, d, None)


def test_month_year_and_invalid_dates():
    slot = only("by November 2026")
    assert (slot.kind, slot.raw, slot.year, slot.month, slot.day, slot.value) == (DATE, "November 2026", 2026, 11,
                                                                                 None, None)
    feb30 = only("on Feb 30, 2026")  # a date that does not exist: kept as a date, never ordered
    assert (feb30.kind, feb30.month, feb30.day, feb30.year, feb30.value) == (DATE, 2, 30, 2026, None)
    assert kinds("Nov 45") == [(NUMBER, "45")]  # no such day: not a date
    assert kinds("2026-13-01") == [(NUMBER, "2026"), (NUMBER, "13"), (NUMBER, "01")]  # no month 13
    assert kinds("Jan 1, 1899") == [(DATE, "Jan 1"), (NUMBER, "1899")]  # years 1900-2199 only


def test_slash_dates_are_dates_without_any_order():
    for text in ("11/12/2026", "11/12/26", "1/2/2027"):
        slot = only(f"on {text}")
        assert (slot.kind, slot.raw) == (DATE, text)
        assert (slot.value, slot.year, slot.month, slot.day) == (None, None, None, None)
    assert kinds("2026/11/12") == [(NUMBER, "2026"), (NUMBER, "11"), (NUMBER, "12")]  # not a slash date


def test_month_names_must_be_words_and_may_must_be_capitalised():
    assert kinds("Novak 3") == [(NUMBER, "3")]
    assert kinds("Mayor 5") == [(NUMBER, "5")]
    assert kinds("it may 5 times") == [(NUMBER, "5")]
    assert kinds("MAY 5") == [(DATE, "MAY 5")]
    assert kinds("March Madness 2026") == [(NUMBER, "2026")]
    assert kinds("Augusta 12") == [(NUMBER, "12")]


def test_day_and_year_digits_are_never_number_slots():
    text = "between November 3, 2026, 12:00 AM ET and November 30, 2026, 11:59 PM ET"
    assert kinds(text) == [(DATE, "November 3, 2026"), (TIME, "12:00 AM ET"), (DATE, "November 30, 2026"),
                           (TIME, "11:59 PM ET")]
    assert kinds("Nov 12-14") == [(DATE, "Nov 12"), (NUMBER, "14")]  # a range's end stays a number
    assert kinds("between 1 and 2 March 2026") == [(NUMBER, "1"), (DATE, "2 March 2026")]


def test_iso_datetime_splits_into_date_and_time():
    assert kinds("ends 2026-11-12T23:59:00Z") == [(DATE, "2026-11-12"), (TIME, "23:59:00Z")]
    assert skeleton("ends 2026-11-12T23:59:00Z") == "ends ⟨D⟩T⟨T⟩"


# --------------------------------------------------------------------------------------
# times
# --------------------------------------------------------------------------------------


@pytest.mark.parametrize("text", [
    "11:59 PM ET", "11:59 pm", "11:59PM EST", "12:00 UTC", "23:59:59", "0:30", "11 PM ET", "12 PM", "10am",
    "10 a.m. ET", "9:30 AM EDT", "12:00 UTC+3", "24:00 ET", "12:00:00.5 GMT",
])
def test_times(text):
    slot = only(f"at {text}")
    assert (slot.kind, slot.raw, slot.value) == (TIME, text, None)


def test_invalid_times_are_not_times():
    assert kinds("25:00") == [(NUMBER, "25"), (NUMBER, "00")]
    assert kinds("13 PM") == [(NUMBER, "13")]
    assert kinds("12:75") == [(NUMBER, "12"), (NUMBER, "75")]


def test_a_time_never_becomes_a_number():
    assert all(s.kind != NUMBER for s in find_slots("by 11:59 PM ET on Nov 14"))


# --------------------------------------------------------------------------------------
# skeleton
# --------------------------------------------------------------------------------------


def test_skeleton_replaces_slots_and_normalises_whitespace():
    text = "  Will Bitcoin reach\n$1.5B  before Nov. 12, 2026 at 11:59 PM ET?  "
    assert skeleton(text) == "Will Bitcoin reach ⟨N⟩ before ⟨D⟩ at ⟨T⟩?"
    assert skeleton(text, find_slots(text)) == skeleton(text)
    assert PLACEHOLDERS == {NUMBER: "⟨N⟩", DATE: "⟨D⟩", TIME: "⟨T⟩"}
    assert skeleton("") == "" and find_slots("") == [] and skeleton("no digits here") == "no digits here"


def test_skeletons_of_a_ladder_agree():
    a = "Will X happen before Nov 12? Resolves YES if X happens by November 12, 2026, 11:59 PM ET."
    b = "Will X happen before Nov 14? Resolves YES if X happens by November 14, 2026, 11:59 PM ET."
    assert skeleton(a) == skeleton(b)
    assert [s.raw for s in find_slots(a)] != [s.raw for s in find_slots(b)]


def test_literal_placeholders_cannot_imitate_a_slot():
    assert skeleton("above ⟨N⟩") == "above ⟨⟨N⟩"
    assert skeleton("above ⟨N⟩") != skeleton("above 5")
    assert skeleton("⟨5") == "⟨⟨⟨N⟩"  # a literal "⟨" before a slot
    assert skeleton("⟨⟨N⟩") != skeleton("⟨5")


def test_skeleton_rejects_overlapping_slots():
    text = "above 5"
    (s,) = find_slots(text)
    with pytest.raises(ValueError, match="overlapping"):
        skeleton(text, [s, s])


def test_find_slots_is_deterministic_and_returns_fresh_lists():
    text = "Will ETH hit $5,000 by Dec 31, 2026?"
    first = find_slots(text)
    first.clear()  # the cache hands out copies
    assert find_slots(text) == find_slots(text) and len(find_slots(text)) == 2
    for s in find_slots(text):
        assert text[s.start:s.end] == s.raw
    with pytest.raises(AttributeError):
        find_slots(text)[0].value = 1.0  # type: ignore[misc]  # frozen


# --------------------------------------------------------------------------------------
# infer_year
# --------------------------------------------------------------------------------------


def test_infer_year_picks_the_nearest_year_within_the_window():
    nov12 = only("before Nov 12")
    got = infer_year(nov12, "2026-11-30T00:00:00Z")
    assert (got.year, got.value) == (2026, ordinal(2026, 11, 12))
    assert (got.raw, got.month, got.day, got.start, got.end) == (nov12.raw, 11, 12, nov12.start, nov12.end)


def test_infer_year_rolls_over_the_new_year():
    dec31, jan15 = find_slots("by Dec 31 or by Jan 15")
    assert infer_year(dec31, "2027-01-02").year == 2026
    assert infer_year(jan15, "2026-12-20T12:00:00Z").year == 2027
    assert infer_year(jan15, "2026-12-20T12:00:00Z").value == ordinal(2027, 1, 15)
    assert infer_year(jan15, "2026-06-01").year == 2026  # 151 days back beats 214 ahead
    assert infer_year(jan15, "2026-07-20").year == 2027  # 179 days ahead beats 186 back


def test_infer_year_leaves_far_or_ambiguous_dates_alone():
    assert YEAR_WINDOW_DAYS == 183
    jun1 = only("on June 1")
    # Dec 1 2026: June 1 2026 is 183 days back, June 1 2027 182 ahead -> the nearer one
    assert infer_year(jun1, "2026-12-01").year == 2027
    jul1 = only("on Jul 1")
    # Jan 1 2027: Jul 1 2026 is 184 days back, Jul 1 2027 is 181 ahead
    assert infer_year(jul1, "2027-01-01").year == 2027
    # equally far both ways (leap year 2028 ahead): ambiguous, no year
    mar1 = only("on Mar 1")
    assert (date(2027, 8, 31) - date(2027, 3, 1)).days == (date(2028, 3, 1) - date(2027, 8, 31)).days == 183
    assert infer_year(mar1, "2027-08-31") is mar1
    assert infer_year(mar1, "2027-09-15").year == 2028  # 198 days back, 168 ahead
    # farther than the window: Feb 29 exists only in leap years
    feb29 = only("by Feb 29")
    assert infer_year(feb29, "2026-12-31") is feb29  # Feb 29 2028 is 425 days away; 2026/2027 have none
    assert infer_year(feb29, "2027-12-31").year == 2028  # 60 days ahead


def test_infer_year_only_touches_dates_missing_a_year():
    with_year = only("by Nov 12, 2026")
    assert infer_year(with_year, "2027-11-12") is with_year
    number = only("above 5")
    assert infer_year(number, "2026-11-12") is number
    month_year = only("by November 2026")
    assert infer_year(month_year, "2026-11-12") is month_year
    slash = only("on 11/12/2026")
    assert infer_year(slash, "2026-11-12") is slash
    nov12 = only("before Nov 12")
    for bad in (None, "", "not a date", "2026-13-40"):
        assert infer_year(nov12, bad) is nov12


def test_infer_year_uses_the_utc_day_of_the_reference():
    jan1 = only("by Jan 1")
    # 2026-12-31T23:00-05:00 is 2027-01-01 04:00 UTC
    assert infer_year(jan1, "2026-12-31T23:00:00-05:00").year == 2027


# --------------------------------------------------------------------------------------
# realistic rules texts
# --------------------------------------------------------------------------------------

RULES = ('This market will resolve to "Yes" if Bitcoin reaches $120,000 or more on Binance BTC/USDT at any time '
         "between November 3, 2026, 12:00 AM ET and November 30, 2026, 11:59 PM ET. The resolution source is "
         'Binance, with the chart settings on "1m" for one-minute candles selected.')


def test_realistic_rules_text():
    got = [(s.kind, s.raw, s.value) for s in find_slots(RULES)]
    assert got == [
        (NUMBER, "$120,000", 120_000.0),
        (DATE, "November 3, 2026", ordinal(2026, 11, 3)),
        (TIME, "12:00 AM ET", None),
        (DATE, "November 30, 2026", ordinal(2026, 11, 30)),
        (TIME, "11:59 PM ET", None),
        (NUMBER, "1m", 1e6),  # "1m" (one minute) reads as one million: a constant, harmless in skeletons
    ]
    assert skeleton(RULES).startswith('This market will resolve to "Yes" if Bitcoin reaches ⟨N⟩ or more')


def test_fdv_threshold_in_question_and_rules():
    q = "Will Monad's FDV be above $5B one day after launch?"
    rules = ('This market resolves to "Yes" if the fully diluted valuation (FDV) of Monad is greater than '
             "$5,000,000,000 one day after launch. The FDV is computed as price x 100 billion tokens.")
    slots = find_slots(q + "\x1f" + rules)
    assert [(s.raw, s.value) for s in slots] == [("$5B", 5e9), ("$5,000,000,000", 5e9), ("100 billion", 1e11)]


def test_find_slots_is_fast_enough_for_the_catalog():
    import time

    texts = [RULES.replace("120,000", f"{100 + i},000") for i in range(400)]
    t0 = time.perf_counter()
    for t in texts:
        skeleton(t, find_slots(t))
    per_text = (time.perf_counter() - t0) / len(texts)
    assert per_text < 0.005  # ~0.1 ms here; generous bound for slow CI machines
