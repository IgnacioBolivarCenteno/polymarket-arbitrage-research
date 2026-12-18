"""Number links (discovery/numbers.py): reading bracket lists, when two lists are about the same
number, the links between them and to a family's "above" markets, what defers, and saving through
the code-ladder path. Offline."""

import contextlib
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
from apab.discovery.numbers import (
    ARENA_LAB_NOTE,
    ARENA_READ_NOTE,
    ARENA_UNCHECKED_NOTE,
    AWARD_NOTE,
    AWARD_PRACTICE_NOTE,
    COUNT_MONTH_NOTE,
    COUNT_READ_NOTE,
    GRID_NOTE,
    NUMBER,
    PLACE_DATES_NOTE,
    PLACE_EARLY_NOTE,
    PLACE_LEAGUE_NOTE,
    PLACE_SLOT_NOTE,
    SOURCE,
    STAGE_FORMAT_NOTE,
    STAGE_READ_NOTE,
    STAGE_TEAM_NOTE,
    UEFA_FORMAT_NOTE,
    UEFA_NATION_NOTE,
    UEFA_READ_NOTE,
    _Defer,
    _same_wording,
    build_number_links,
    find_number_links,
    read_list,
    same_number,
)
from apab.discovery.pipeline import check_relationship, run_discovery
from apab.logic.dsl import evaluate, parse_constraint
from apab.models import Event, Market, RelationshipKind, RelationshipStatus
from apab.storage.db import Database

NOW = datetime(2026, 11, 16, 6, 0, tzinfo=UTC)
END = "2028-01-01T04:59:00Z"
SHARED = ("Market capitalization expresses the monetary value of a company’s outstanding shares, stated in its "
          "pricing currency. It is calculated as the number of shares outstanding multiplied by the closing share "
          "price on the first trading day.")
SOURCE_TEXT = ("Resolution will be based on the primary exchange’s official listing page. In the event that the "
               "relevant figure is not displayed, another reliable source will be used.")
TIE = ("If the relevant value falls exactly between two brackets, then this market will resolve to the higher "
       "range bracket.")
IPO = ("This market will resolve based on Acme's market capitalization at the closing price on its first day of "
       'trading.\n\nIf no IPO occurs by December 31, 2027, 11:59 PM ET, the market will resolve to "No IPO by '
       f'December 31, 2027".\n\n{SHARED}\n\n{TIE}\n\n{SOURCE_TEXT}')
IPO_ABOVE = ('This market will resolve to "Yes" if the official closing price for Acme\'s market capitalization on '
             'its first trading day is above the value specified in the title. Otherwise, it will resolve to "No".'
             '\n\nIf no IPO occurs by December 31, 2027, 11:59 PM ET, this market will resolve to "No".\n\n'
             f"{SHARED}\n\n{SOURCE_TEXT}")
RATE = ("This market will resolve according to the official wholesale USD to ARS exchange rate at market close on "
        "the final business day of December 2026, as published by the BCRA, which reports it to two decimal points.")
COUNT = "This market will resolve according to the number of posts counted by the tracker, a whole number."


def settings(**kw) -> Settings:
    s = Settings()
    for k, v in kw.items():
        setattr(s.discovery, k, v)
    return s


def mk(cid, event, question, label, text=IPO, *, end=END, neg_risk=True, **kw) -> Market:
    return Market(condition_id=cid, question=question, yes_token_id=f"{cid}y", no_token_id=f"{cid}n",
                  event_id=event, event_title=f"Event {event}", description=text, end_date=end,
                  group_item_title=label, neg_risk=neg_risk, **{"created_at": "2026-11-01T05:07:00Z", **kw})


def ipo_list(event, cuts, *, unit="T", tail=" by December 31, 2027", text=IPO, default=True, **kw) -> list[Market]:
    """An IPO market-cap bracket list cut at ``cuts`` (strings, in ``unit``)."""
    q = "Will Acme’s market cap be {} at market close on IPO day" + tail + "?"
    out = [mk(f"{event}-lt", event, q.format(f"less than ${cuts[0]}{unit}"), f"<{cuts[0]}{unit}", text, **kw)]
    for lo, hi in zip(cuts, cuts[1:], strict=False):
        out.append(mk(f"{event}-{lo}", event, q.format(f"between ${lo}{unit} and ${hi}{unit}"),
                      f"{lo}–{hi}{unit}", text, **kw))
    out.append(mk(f"{event}-ge", event, q.format(f"${cuts[-1]}{unit} or greater"), f"{cuts[-1]}{unit}+", text, **kw))
    if default:
        out.append(mk(f"{event}-no", event, "Will Acme not IPO by December 31, 2027?", "No IPO by December 31, 2027",
                      text, **kw))
    return out


def above_list(event, xs, **kw) -> list[Market]:
    return [mk(f"{event}-{x}", event, f"Acme IPO closing market cap above ${x}T?", f"${x}T", IPO_ABOVE,
               neg_risk=False, **kw) for x in xs]


def rate_list(event, lows, *, top, **kw) -> list[Market]:
    """A list written to the last digit: "between 1250.00 and 1299.99", ..."""
    q = "Will the official USD to ARS exchange rate be {} at the end of December 2026?"
    out = [mk(f"{event}-lt", event, q.format(f"less than {lows[0]}.00"), f"<{lows[0]}.00", RATE, **kw)]
    for lo, hi in zip(lows, [*lows[1:], top], strict=False):
        out.append(mk(f"{event}-{lo}", event, q.format(f"between {lo}.00 and {hi - 1}.99"),
                      f"{lo}.00–{hi - 1}.99", RATE, **kw))
    out.append(mk(f"{event}-ge", event, q.format(f"{top}.00 or higher"), f"{top}.00+", RATE, **kw))
    return out


TITLES = {"low": "Acme IPO Closing Market Cap (Lower Brackets)", "mid": "Acme IPO Closing Market Cap (Middle Brackets)",
          "main": "Acme IPO Closing Market Cap", "above": "Acme IPO closing market cap above ___ ?",
          "r1": "USD/ARS end of 2026?", "r2": "USD/ARS end of 2026? (Higher Brackets)",
          "v1": "Trump vetoes by 2028?", "v2": "Trump vetoes by 2028? (Higher Brackets)",
          "c1": "Trump vetoes?", "c2": "Trump vetoes?", "ta": "Acme cap?", "tb": "Acme cap? (More Brackets)"}


def events_of(markets, **kw) -> dict[str, Event]:
    return {m.event_id: Event(event_id=m.event_id, slug=m.event_id, title=TITLES.get(m.event_id, f"Event {m.event_id}"),
                              neg_risk=m.neg_risk, **kw) for m in markets}


def lst(markets, **kw):
    ev = events_of(markets, **kw)
    return read_list(ev[markets[0].event_id], markets, ev, settings(), NOW)


def reason(markets, **kw) -> str:
    with pytest.raises(_Defer) as exc:
        lst(markets, **kw)
    return exc.value.reason


def found(markets, **kw):
    return find_number_links(markets, events_of(markets), settings(**kw), now=NOW)


def constraints(res) -> set[str]:
    """Every constraint found, with condition ids for aliases."""
    out = set()
    for rel in res.relationships:
        cid = {rm.alias: rm.condition_id for rm in rel.markets}
        for c in rel.constraints:
            out.add(re.sub(r"[A-Za-z_][A-Za-z0-9_]*", lambda m, cid=cid: cid.get(m.group(), m.group()), c))
    return out


def catalog() -> list[Market]:
    return [*ipo_list("low", ["100", "200", "300", "400", "600"], unit="B"),
            *ipo_list("mid", ["0.6", "0.9", "1.2", "1.5", "1.8"]),
            *ipo_list("main", ["1.25", "1.5", "1.75", "2.0"], tail=""),
            *above_list("above", ["1.0", "1.25", "1.5", "2.25"])]


# ------------------------------------------------------------------------------------------ reading


def test_reads_a_bracket_list_as_a_partition():
    got = lst(ipo_list("mid", ["0.6", "0.9", "1.2"]))
    assert [(b.cut, b.top) for b in got.brackets] == [
        (None, Decimal("6e11")), (Decimal("6e11"), Decimal("9e11")), (Decimal("9e11"), Decimal("1.2e12")),
        (Decimal("1.2e12"), None)]
    assert [m.condition_id for m in got.extras] == ["mid-no"] and got.gaps == []
    assert got.frame == "will acme's market cap be {} at market close on ipo day by december 31 2027?"
    assert got.title == "acme ipo closing market cap"


def test_reads_the_other_bracket_wordings():
    q = "Will NVIDIA (NVDA) close at {} on the final day of trading of the week of Nov 16 – Nov 20?"
    text = "This market resolves by the Close price. " + TIE
    ms = [mk("a", "e", q.format("<$140"), "<$140", text), mk("b", "e", q.format("$140-$145"), "$140-$145", text),
          mk("c", "e", q.format(">$145"), ">$145", text)]
    assert [(b.cut, b.top) for b in lst(ms).brackets] == [(None, 140), (140, 145), (145, None)]
    q = "Will the film's opening weekend be {}?"
    ms = [mk("a", "e", q.format("less than 65m"), "<65m", text), mk("b", "e", q.format("between 65m and 75m"), "65m-75m", text),
          mk("c", "e", q.format("at least 75m"), "75m+", text)]
    assert [b.cut for b in lst(ms).brackets] == [None, Decimal("65e6"), Decimal("75e6")]
    # one unit letter for both ends of a label or a question
    ms = [mk("a", "e", q.format("less than $500B"), "<500B", text), mk("b", "e", q.format("between $500B and $1T"), "500B–1T", text),
          mk("c", "e", q.format("between $1T and $1.25T"), "1–1.25T", text), mk("d", "e", q.format("$1.25T or greater"), "1.25T+", text)]
    assert [b.cut for b in lst(ms).brackets] == [None, Decimal("5e11"), Decimal("1e12"), Decimal("1.25e12")]


def test_a_list_written_to_the_last_digit_is_cut_at_the_upper_bound():
    got = lst(rate_list("r1", [1250, 1300], top=1350))
    assert [b.cut for b in got.brackets] == [None, 1250, 1300, 1350]
    assert got.gaps == [(Decimal("1299.99"), Decimal("1300.00")), (Decimal("1349.99"), Decimal("1350.00"))]
    q = "Will Elon Musk post {} tweets from November 10 to November 17, 2026?"
    ms = [mk("a", "e", q.format("less than 200"), "<200", COUNT), mk("b", "e", q.format("200-219"), "200-219", COUNT),
          mk("c", "e", q.format("220 or more"), "220+", COUNT)]
    assert lst(ms).gaps == [(219, 220)]
    # the same brackets under rules that do not state the precision (or state another one) are a hole
    assert reason([replace(m, description=RATE) for m in ms]) == "unstated_precision"
    assert reason([replace(m, description="Resolves by the count.") for m in ms]) == "unstated_precision"


def test_not_a_bracket_list():
    ms = [mk("a", "e", "Will Alice win?", "Alice"), mk("b", "e", "Will Bob win?", "Bob"),
          mk("c", "e", "Will the cap be between $1T and $2T?", "1–2T")]
    assert lst(ms) is None


@pytest.mark.parametrize("change, why", [
    (lambda ms: [replace(ms[0], taker_delay_ms=500), *ms[1:]], "not_candidate"),
    (lambda ms: [replace(ms[0], is_other=True), *ms[1:]], "not_candidate"),
    (lambda ms: [replace(ms[0], end_date="2026-11-01T00:00:00Z"), *ms[1:]], "not_candidate"),
    (lambda ms: [replace(ms[0], clarifications=("The cap counts all share classes.",)), *ms[1:]], "clarified"),
    (lambda ms: [replace(ms[0], description=IPO + " Unless not."), *ms[1:]], "texts_differ"),
    (lambda ms: [replace(ms[0], resolution_source="https://x.example"), *ms[1:]], "texts_differ"),
    (lambda ms: [replace(ms[0], end_date="2028-02-01T04:59:00Z"), *ms[1:]], "texts_differ"),
    (lambda ms: [replace(ms[0], end_date=None), *ms[1:]], "no_end_date"),
    (lambda ms: [replace(ms[0], question=ms[0].question.replace("on IPO day", "a week after IPO day")), *ms[1:]],
     "frames_differ"),
    (lambda ms: [replace(ms[1], group_item_title="0.6–0.8T"), ms[0], *ms[2:]], "label_mismatch"),
    (lambda ms: [replace(ms[1], group_item_title=""), ms[0], *ms[2:]], "label_mismatch"),
    (lambda ms: [m for m in ms if m.condition_id != "mid-0.9"], "broken_chain"),  # a hole
    (lambda ms: [m for m in ms if m.condition_id != "mid-ge"], "broken_chain"),  # no open top
    (lambda ms: [m for m in ms if m.condition_id != "mid-lt"], "broken_chain"),  # no open bottom
    (lambda ms: [*ms, mk("dup", "mid", ms[1].question, ms[1].group_item_title)], "broken_chain"),
    (lambda ms: [replace(m, description=IPO.replace(TIE, "")) for m in ms], "no_tie_rule"),
    (lambda ms: [replace(m, description=IPO.replace("higher range", "lower range")) for m in ms], "no_tie_rule"),
])
def test_anything_unclear_defers(change, why):
    assert reason(change(ipo_list("mid", ["0.6", "0.9", "1.2"]))) == why


def test_event_gates():
    ms = ipo_list("mid", ["0.6", "0.9"])
    assert reason(ms, neg_risk_augmented=True) == "augmented"
    assert reason(ms, description="Something else entirely.") == "event_description"
    assert lst(ms, description=IPO) is not None and lst(ms, description=TITLES["mid"]) is not None
    res = find_number_links(ms, events_of(ms, closed=True), settings(), now=NOW)
    assert res.stats["bracket_lists"] == 0 and res.stats["deferred"] == {}


def test_a_meeting_point_needs_an_owner():
    text = IPO.replace(TIE, "")
    q = "Will the cap be {}?"
    explicit = [mk("a", "e", q.format("less than $1T"), "<1T", text), mk("b", "e", q.format("$1T or greater"), "1T+", text)]
    assert lst(explicit) is not None  # "less than 1T" below: 1T is the upper one's
    middle = [explicit[0], mk("b", "e", q.format("between $1T and $2T"), "1–2T", text),
              mk("c", "e", q.format("$2T or greater"), "2T+", text)]
    assert reason(middle) == "no_tie_rule"  # 2T: "between 1T and 2T" may hold it as well as "2T or greater"
    assert lst([replace(m, description=IPO) for m in middle]) is not None
    for words in ("Brackets are inclusive of both listed values.", "A tie resolves to the lower bracket."):
        assert reason([replace(m, description=IPO + " " + words) for m in middle]) == "no_tie_rule"
    over = [explicit[0], mk("c", "e", q.format("greater than $1T"), ">1T", text)]
    assert reason(over) == "no_tie_rule"  # exactly 1T is in neither
    assert lst([replace(m, description=IPO) for m in over]) is not None  # the tie-break rule gives it to the upper one


# -------------------------------------------------------------------------------------- same number


def test_same_number_needs_the_same_text_question_and_title():
    low, mid, main = (lst(ipo_list(e, c, unit=u, tail=t)) for e, c, u, t in (
        ("low", ["100", "600"], "B", " by December 31, 2027"), ("mid", ["0.6", "0.9"], "T", " by December 31 2027"),
        ("main", ["1.25", "1.5"], "T", "")))
    assert same_number(low, mid) and same_number(mid, main) and same_number(low, main)
    assert not same_number(low, low)
    other = lst(ipo_list("mid", ["0.6", "0.9"], text=IPO.replace("2027", "2026")))
    assert not same_number(low, other)  # another deadline: another text
    late = lst([replace(m, end_date="2028-06-01T00:00:00Z") for m in ipo_list("mid", ["0.6", "0.9"])])
    assert not same_number(low, late)
    renamed = ipo_list("mid", ["0.6", "0.9"])
    ev = {**events_of(renamed), "mid": Event(event_id="mid", slug="mid", title="Acme IPO Closing Market Cap in Tokyo",
                                             neg_risk=True)}
    assert not same_number(low, read_list(ev["mid"], renamed, ev, settings(), NOW))


def test_wording_may_differ_only_by_a_date_the_rules_state():
    text = "if no ipo occurs by december 31 2027 11:59 pm et the market resolves to no ipo."
    a = "will acme's cap be {} on ipo day?"
    assert _same_wording(a, a, text)
    assert _same_wording(a, "will acme's cap be {} on ipo day by december 31 2027?", text)
    assert not _same_wording(a, "will acme's cap be {} on ipo day by december 31 2026?", text)  # not in the rules
    assert not _same_wording(a, "will acme's cap not be {} on ipo day?", text)  # not a date phrase
    assert not _same_wording("will btc be {} on november 16?", "will btc be {} on november 17?", text)
    pointer = "resolves by the close on the date specified in the title. in november 2026 this ..."
    assert not _same_wording("will btc be {}?", "will btc be {} in november 2026?", pointer)


def test_daily_lists_with_one_text_are_different_numbers():
    text = "This market will resolve according to the Close price at noon ET on the date specified in the title. " + TIE
    q = "Will the price of Bitcoin be {} on November {}?"

    def day(event, d):
        return [mk(f"{event}-a", event, q.format("less than $66,000", d), "<66,000", text),
                mk(f"{event}-b", event, q.format("between $66,000 and $68,000", d), "66,000-68,000", text),
                mk(f"{event}-c", event, q.format("greater than $68,000", d), ">68,000", text)]

    ms = [*day("d16", 16), *day("d17", 17)]
    res = found(ms)
    assert res.stats["bracket_lists"] == 2 and res.relationships == []


def test_a_cut_inside_the_other_lists_last_digit_gap_is_no_match():
    a = lst(rate_list("r1", [1250, 1300], top=1350))
    q = "Will the official USD to ARS exchange rate be {} at the end of December 2026?"
    odd = [mk("x-lt", "r2", q.format("less than 1299.995"), "<1299.995", RATE),
           mk("x-ge", "r2", q.format("1299.995 or higher"), "1299.995+", RATE)]
    assert not same_number(a, lst(odd))


# -------------------------------------------------------------------------------------------- links


def test_links_between_two_lists():
    ms = [*ipo_list("low", ["100", "600"], unit="B"), *ipo_list("mid", ["0.6", "0.9"])]
    res = found(ms)
    assert constraints(res) == {
        # low's top bracket is mid's two upper brackets together
        "at_most_one(mid-0.6, mid-ge)", "low-ge -> (mid-0.6 or mid-ge)", "mid-0.6 -> low-ge", "mid-ge -> low-ge",
        # mid's bottom bracket is low's two lower brackets together
        "at_most_one(low-lt, low-100)", "mid-lt -> (low-lt or low-100)", "low-lt -> mid-lt", "low-100 -> mid-lt",
        # the outcome that is not a bracket
        "low-no -> mid-no", "mid-no -> low-no"}
    assert res.stats["families_found"] == 1 and res.stats["by_form"] == {"covers": 2, "defaults": 1}
    assert all(r.kind is RelationshipKind.CROSS_EVENT and r.source == SOURCE for r in res.relationships)


def test_partial_overlaps_and_equal_brackets():
    ms = [*ipo_list("mid", ["1.2", "1.5"], default=False), *ipo_list("main", ["1.25", "1.5"], tail="", default=False)]
    got = constraints(found(ms))
    assert "mid-1.2 -> (main-lt or main-1.25)" in got and "main-1.25 -> mid-1.2" in got
    assert "main-lt -> (mid-lt or mid-1.2)" in got and "mid-lt -> main-lt" in got
    # the two top brackets are the same bracket: plain implications both ways
    assert {"mid-ge -> main-ge", "main-ge -> mid-ge"} <= got
    assert not any("mid-1.2 -> main-1.25" in c or "main-lt -> mid-lt" in c for c in got)


def test_links_to_a_familys_above_markets():
    ms = [*ipo_list("main", ["1.25", "1.5"], tail=""), *above_list("above", ["1.0", "1.25", "1.5"])]
    res = found(ms)
    got = constraints(res)
    assert res.stats["above_lists"] == 1 and res.stats["by_form"] == {"above_bottom": 3, "above_top": 3}
    # above 1.25T: one of the brackets that reach above it; the bracket starting AT 1.25T does not imply it
    assert "above-1.25 -> (main-1.25 or main-ge)" in got and "main-ge -> above-1.25" in got
    assert "main-1.25 -> above-1.25" not in got
    assert "above-1.0 -> (main-lt or main-1.25 or main-ge)" in got and "main-1.25 -> above-1.0" in got
    # not above 1.25T: a bracket starting at or below it, or no IPO
    assert "above-1.25 or main-lt or main-1.25 or main-no" in got
    assert {"main-lt -> !above-1.25", "main-no -> !above-1.25", "main-no -> !above-1.0"} <= got
    assert "main-1.25 -> !above-1.25" not in got and "main-1.25 -> !above-1.5" in got
    assert "at_most_one(main-lt, main-1.25, main-no)" in got


@pytest.mark.parametrize("change", [
    lambda ms: [replace(m, description=IPO_ABOVE.replace("2027", "2026")) if m.event_id == "above" else m for m in ms],
    lambda ms: [replace(m, description=IPO_ABOVE.replace("Acme", "Apex"), question=m.question.replace("Acme", "Apex"))
                if m.event_id == "above" else m for m in ms],
    lambda ms: [replace(m, description=IPO_ABOVE.replace("official listing page", "investor page"))
                if m.event_id == "above" else m for m in ms],
    lambda ms: [replace(m, description=IPO_ABOVE + " Unless the listing is a direct listing.")
                if m.event_id == "above" else m for m in ms],
    lambda ms: [replace(m, end_date="2027-01-01T04:59:00Z") if m.event_id == "above" else m for m in ms],
    lambda ms: [m for m in ms if m.condition_id != "main-no"],  # no default outcome to name
    lambda ms: [*ms, mk("main-odd", "main", "Will Acme be acquired first?", "Acquired")],  # another outcome
    lambda ms: [replace(m, neg_risk=True) if m.event_id == "above" else m for m in ms],
])
def test_no_above_links_outside_the_family(change):
    ms = change([*ipo_list("main", ["1.25", "1.5"], tail=""), *above_list("above", ["1.0", "1.5"])])
    assert not any("above-" in c for c in constraints(found(ms)))


def test_above_markets_are_read_one_by_one_but_a_clarification_stops_the_event():
    ms = [*ipo_list("main", ["1.25", "1.5"], tail=""), *above_list("above", ["1.0", "1.5"])]
    ms[-1] = replace(ms[-1], group_item_title="$2T")  # label and question disagree
    ms.append(replace(above_list("above", ["2.0"])[0], taker_delay_ms=500))
    ms.append(replace(above_list("above", ["2.5"])[0], question="Acme IPO closing market cap above $2.5?"))  # no unit
    got = constraints(found(ms))
    assert any("above-1.0" in c for c in got) and not any(f"above-{x}" in c for c in got for x in ("1.5", "2.0", "2.5"))
    # a clarification on one "above" market may speak for all of them
    ms.append(replace(above_list("above", ["1.75"])[0], clarifications=("A direct listing does not count.",)))
    assert not any("above-" in c for c in constraints(found(ms)))


def test_family_links_need_the_familys_questions_and_no_shared_outcome_sentence():
    aboves = above_list("above", ["1.0", "1.5"])

    def linked(ms):
        return any("above-" in c for c in constraints(found(ms)))

    assert linked([*ipo_list("main", ["1.25", "1.5"], tail=""), *aboves])
    assert linked([*ipo_list("main", ["1.25", "1.5"]), *aboves])  # "... by December 31, 2027": the rules' deadline
    other = [replace(m, question=m.question.replace("December 31, 2027", "June 30, 2027")) for m in ipo_list("main", ["1.25", "1.5"])]
    assert not linked([*other, *aboves])
    apex = [replace(m, question=m.question.replace("Acme", "Apex")) for m in ipo_list("main", ["1.25", "1.5"], tail="")]
    assert not linked([*apex, *aboves])
    words = [replace(m, question=m.question.replace("T ", " ").replace("T?", "?").replace(" at market", " trillion at market"),
                     group_item_title=m.group_item_title.replace("T", "")) for m in ipo_list("main", ["1.25", "1.5"], tail="")]
    assert lst(words) is not None and not linked([*words, *aboves])  # 1.25 against $1.25T
    # a sentence both texts share word for word, sending a case to "No": every bracket loses / "above" is No
    clause = ' If Acme is acquired before an IPO occurs, this market will resolve to "No".'
    both = [replace(m, description=m.description + clause) for m in [*ipo_list("main", ["1.25", "1.5"], tail=""), *aboves]]
    assert not linked(both)
    src = [replace(m, resolution_source="https://www.nasdaq.com/") for m in ipo_list("main", ["1.25", "1.5"], tail="")]
    assert not linked([*src, *aboves])


def test_an_event_with_markets_nobody_read_is_deferred():
    ms = ipo_list("mid", ["0.6", "0.9"])
    ev = {"mid": Event(event_id="mid", slug="mid", title=TITLES["mid"], neg_risk=True,
                       market_condition_ids=(*[m.condition_id for m in ms], "mid-hidden"))}
    with pytest.raises(_Defer) as exc:
        read_list(ev["mid"], ms, ev, settings(), NOW)
    assert exc.value.reason == "hidden_markets"


def _worlds(markets):
    """Every way the catalog's lists can resolve: the number at, just below and just above every
    cut and threshold, and no number at all (the default outcomes win)."""
    points = set()
    for m in markets:
        for part in (m.group_item_title or "").replace("$", "").replace("<", "").replace("+", "").split("–"):
            with contextlib.suppress(ArithmeticError):
                points.add(Decimal(part.rstrip("TB")) * (Decimal("1e9") if part.endswith("B") else Decimal("1e12")))
    values = sorted({p + d for p in points for d in (Decimal(-1), Decimal(0), Decimal(1))})
    return [None, *values]


def _truth(m: Market, lists, value) -> bool:
    if m.condition_id.endswith("-no"):
        return value is None
    if value is None:
        return False
    if m.event_id == "above":
        return value > Decimal(m.group_item_title.strip("$T")) * Decimal("1e12")
    b = next(b for b in lists[m.event_id].brackets if b.market.condition_id == m.condition_id)
    return (b.cut is None or value >= b.cut) and (b.top is None or value < b.top)


def test_every_constraint_holds_however_the_number_falls():
    ms = catalog()
    ev = events_of(ms)
    lists = {e: read_list(ev[e], [m for m in ms if m.event_id == e], ev, settings(), NOW) for e in ("low", "mid", "main")}
    res = find_number_links(ms, ev, settings(), now=NOW)
    assert res.stats["families_found"] == 6 and len(res.relationships) > 20
    by_cid = {m.condition_id: m for m in ms}
    for value in _worlds(ms):
        for rel in res.relationships:
            world = {rm.alias: _truth(by_cid[rm.condition_id], lists, value) for rm in rel.markets}
            for c in rel.constraints:
                assert evaluate(parse_constraint(c), world) is True, (value, rel.title, c)


def test_every_relationship_passes_the_deterministic_checks():
    ms = [*catalog(), *rate_list("r1", [1250, 1300], top=1350), *rate_list("r2", [1350, 1400], top=1450)]
    res = find_number_links(ms, events_of(ms), settings(), now=NOW)
    by_cid = {m.condition_id: m for m in ms}
    by_event: dict[str, list[Market]] = {}
    for m in ms:
        by_event.setdefault(m.event_id, []).append(m)
    for rel in res.relationships:
        assert check_relationship(rel, by_cid, settings(), event_markets=_event_markets(by_event, rel, by_cid),
                                  events=events_of(ms)) == []
        assert set(rel.verification[NUMBER]["aliases"]) == {rm.alias for rm in rel.markets}
    rate = [r for r in res.relationships if "USD/ARS" in r.title]
    assert rate and all(GRID_NOTE in r.risks for r in rate)
    assert not any(GRID_NOTE in r.risks for r in res.relationships if "USD/ARS" not in r.title)


def test_large_overlaps_are_left_out_and_their_inner_links_written_pairwise():
    cuts = [str(i) for i in range(1, 7)]
    ms = [*ipo_list("low", ["1"], default=False), *ipo_list("mid", cuts, default=False)]
    res = found(ms, max_ladder_size=4)
    got = constraints(res)
    assert res.stats["by_form"]["covers_too_large"] >= 1
    assert not any(" or " in c for c in got)  # no cover fits in 4 markets
    assert {f"mid-{c} -> low-ge" for c in cuts[:-1]} | {"mid-ge -> low-ge", "mid-lt -> low-lt", "low-lt -> mid-lt"} <= got
    assert all(len(r.markets) <= 4 for r in res.relationships)


# ------------------------------------------------------------------------------------------ catalog


@pytest.fixture
def db(tmp_path):
    d = Database(tmp_path / "numbers.db")
    yield d
    d.close()


def store(db: Database, markets) -> None:
    db.upsert_events(events_of(markets).values())
    db.upsert_markets(markets)


def test_build_saves_proposed_and_rerun_is_idempotent(db):
    store(db, catalog())
    s = settings()
    report = build_number_links(db, s, dry_run=True, now=NOW)
    assert report.relationships >= 5 and report.saved == report.relationships and db.list_relationships() == []
    report = build_number_links(db, s, now=NOW)
    assert report.saved == report.relationships and report.check_failed == 0 and report.deferred == {}
    stored = db.list_relationships()
    assert {r.id for r in stored} == set(report.saved_ids)
    assert all(r.status is RelationshipStatus.PROPOSED and r.source == SOURCE for r in stored)
    again = build_number_links(db, s, now=NOW)
    assert again.saved == 0 and again.duplicates == report.saved


async def test_run_discovery_runs_the_number_links_unless_switched_off(db, monkeypatch):
    import apab.discovery.numbers as numbers

    real = numbers.find_number_links
    monkeypatch.setattr(numbers, "find_number_links", lambda *a, **kw: real(*a, **{**kw, "now": NOW}))
    store(db, catalog())
    quiet = {"title_screen": False, "code_ladders": False, "code_price_links": False}
    off = await run_discovery(db, settings(code_number_links=False, **quiet), FakeBackend([]), max_groups=0)
    assert off.number_links_saved == 0 and db.list_relationships() == []
    rep = await run_discovery(db, settings(**quiet), FakeBackend([]), max_groups=0)
    assert rep.number_links_saved == len(rep.number_link_ids) > 0 and rep.number_links_check_failed == 0
    assert rep.number_families == 6 and rep.errors == []
    assert {r.id for r in db.list_relationships() if r.source == SOURCE} == set(rep.number_link_ids)


def test_cli_discover_numbers(tmp_path, monkeypatch):
    import apab.discovery.numbers as numbers

    real = numbers.find_number_links
    monkeypatch.setattr(numbers, "find_number_links", lambda *a, **kw: real(*a, **{**kw, "now": NOW}))
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("APAB_CONFIG", raising=False)
    cfg = tmp_path / "config.toml"
    cfg.write_text(f'[general]\ndata_dir = "{tmp_path / "data"}"\ndb_path = "{tmp_path / "data" / "x.db"}"\n')
    db = Database(tmp_path / "data" / "x.db")
    odd = [replace(m, clarifications=("x",)) for m in ipo_list("odd", ["1", "2"])]
    store(db, [*catalog(), *odd])
    db.close()
    runner = CliRunner()
    res = runner.invoke(cli.app, ["--config", str(cfg), "discover", "numbers", "--dry-run", "--json"],
                        env={"COLUMNS": "250"})
    assert res.exit_code == 0, res.output
    data = json.loads(res.output)
    assert data["dry_run"] is True and data["saved"] == data["relationships"] > 0 and data["saved_ids"] == []
    assert data["deferred"] == {"clarified": 1}
    res = runner.invoke(cli.app, ["--config", str(cfg), "discover", "numbers"], env={"COLUMNS": "250"})
    assert res.exit_code == 0, res.output
    assert "3 bracket list(s) and 1 above list(s) read, 6 pair(s)" in res.output and "clarified" in res.output
    res = runner.invoke(cli.app, ["--config", str(cfg), "discover", "numbers"], env={"COLUMNS": "250"})
    assert "saved: 0; already stored:" in res.output


# ----------------------------------------------------------------- texts that must not link


def test_a_number_counted_from_listing_needs_lists_listed_together():
    text = ("This market will resolve according to the number of bills (a whole number) Donald Trump vetoes between "
            "market creation and December 31, 2027, 11:59 PM ET.")
    q = "Will Trump veto {} bills by December 31, 2027?"

    def vetoes(event, cuts, created):
        ms = [mk(f"{event}-lt", event, q.format(f"fewer than {cuts[0]}"), f"<{cuts[0]}", text, created_at=created)]
        ms += [mk(f"{event}-{lo}", event, q.format(f"{lo}-{hi - 1}"), f"{lo}-{hi - 1}", text, created_at=created)
               for lo, hi in zip(cuts, cuts[1:], strict=False)]
        return [*ms, mk(f"{event}-ge", event, q.format(f"{cuts[-1]} or more"), f"{cuts[-1]}+", text, created_at=created)]

    first = vetoes("v1", [5, 10, 15], "2026-11-04T12:00:00Z")
    later = vetoes("v2", [15, 20], "2026-11-15T12:00:00Z")  # "(Higher Brackets)", added when the count ran up
    assert found([*first, *later]).relationships == []  # 3 vetoes in between: v1 counts 16 when v2 counts 13
    together = vetoes("v2", [15, 20], "2026-11-04T12:30:00Z")
    assert "v1-ge -> (v2-15 or v2-ge)" in constraints(found([*first, *together]))
    unknown = [replace(m, created_at=None) for m in together]
    assert found([*first, *unknown]).relationships == []


def test_lists_written_to_different_precision_are_not_matched():
    q = "Will the official USD to ARS exchange rate be {} at the end of December 2026?"
    coarse = [mk("x-lt", "r2", q.format("less than 1250"), "<1250", RATE),
              mk("x-1250", "r2", q.format("between 1250 and 1299"), "1250–1299", RATE),
              mk("x-ge", "r2", q.format("1300 or higher"), "1300+", RATE)]
    assert reason(coarse) == "unstated_precision"  # the rules say two decimals: 1299.50 falls in a hole
    # a list cut at a value off the grid of a last-digit list, or written to a finer digit
    q2 = "Will Trump post {} times?"
    counts = [mk("c-lt", "c1", q2.format("fewer than 5"), "<5", COUNT), mk("c-5", "c1", q2.format("5-9"), "5-9", COUNT),
              mk("c-ge", "c1", q2.format("10 or more"), "10+", COUNT)]
    halves = [mk("h-lt", "c2", q2.format("less than 7.5"), "<7.5", COUNT), mk("h-ge", "c2", q2.format("7.5 or more"), "7.5+", COUNT)]
    assert found([*counts, *halves]).relationships == []
    finer = [mk("h-lt", "c2", q2.format("less than 10.0"), "<10.0", COUNT), mk("h-ge", "c2", q2.format("10.0 or more"), "10.0+", COUNT)]
    assert found([*counts, *finer]).relationships == []
    whole = [mk("h-lt", "c2", q2.format("fewer than 10"), "<10", COUNT), mk("h-ge", "c2", q2.format("10 or more"), "10+", COUNT)]
    assert "c-5 -> h-lt" in constraints(found([*counts, *whole]))


def test_amounts_and_phrases_that_are_not_read():
    q = "Will the cap be {}?"

    def two(low, low_label, high, high_label):
        return [mk("a", "e", q.format(low), low_label), mk("b", "e", q.format(high), high_label)]

    assert lst(two("less than $1T", "<1T", "$1T or greater", "1T+")) is not None
    assert lst(two("less than 1,5", "<1,5", "1,5 or more", "1,5+")) is None  # a decimal comma is not fifteen
    assert lst(two("less than 1,500", "<1,500", "1,500 or more", "1,500+")).brackets[1].cut == 1500
    assert lst(two("no less than $1T", "<1T", "no more than $1T", ">1T")) is None
    assert lst(two("under 2:05:00", "<2", "over 2:05:00", ">2")) is None
    # the label must say the same as the question, form included
    assert reason(two("less than $1T", "<1T", "$1T or greater", ">1T")) == "label_mismatch"


def test_an_added_date_phrase_must_be_whole_and_at_the_end():
    text = "resolves by the close on november 16 2026. in 2026 the rules changed."
    a = "will x be {} on ipo day?"
    assert _same_wording(a, "will x be {} on ipo day on november 16 2026?", text)
    assert not _same_wording(a, "will x be {} on ipo day on november 16?", text)  # only part of the stated date
    assert not _same_wording(a, "will x be {} on ipo day on november?", text)
    assert not _same_wording(a, "will on november 16 2026 x be {} on ipo day?", text)  # not at the end
    assert _same_wording("acme cap", "acme cap in 2026", text) and not _same_wording("acme cap", "acme cap in tokyo", text)


def test_default_outcomes_must_ask_the_same():
    ms = [*ipo_list("low", ["100", "600"], unit="B"), *ipo_list("mid", ["0.6", "0.9"])]
    assert "low-no -> mid-no" in constraints(found(ms))
    odd = [replace(m, question="Will Acme list directly instead of an IPO?") if m.condition_id == "mid-no" else m
           for m in ms]
    got = constraints(found(odd))
    assert "low-no -> mid-no" not in got and "mid-0.6 -> low-ge" in got


def test_a_top_bracket_worded_greater_than_owns_its_bound_only_by_the_tie_rule():
    q = "Will the cap be {}?"
    a = [mk("a-lt", "ta", q.format("less than $1T"), "<1T"), mk("a-ge", "ta", q.format("greater than $1T"), ">1T")]
    b = [mk("b-lt", "tb", q.format("less than $1T"), "<1T"), mk("b-1", "tb", q.format("between $1T and $2T"), "1–2T"),
         mk("b-ge", "tb", q.format("$2T or greater"), "2T+")]
    assert found([*a, *b]).relationships == []  # exactly 1T: "greater than 1T" or not?
    same = [mk("b-lt", "tb", q.format("less than $1T"), "<1T"), mk("b-ge", "tb", q.format("greater than $1T"), ">1T")]
    assert {"a-ge -> b-ge", "b-ge -> a-ge"} <= constraints(found([*a, *same]))  # worded alike: read alike
    apart = [mk("b-lt", "tb", q.format("less than $2T"), "<2T"), mk("b-ge", "tb", q.format("$2T or greater"), "2T+")]
    assert "a-lt -> b-lt" in constraints(found([*a, *apart]))  # 1T is no cut of the other list


# ---------------------------------------------------------------------------- season stats

STAT_RULES = (
    'This market will resolve to "Yes" if the number of {stat} {who} records during the 2026-27 NFL regular season '
    'equals or exceeds {n}. Otherwise, {this} will resolve to "No".\n\n{only}If {who} does not play in the 2026-27 '
    'NFL regular season for any reason, {this} will resolve to "No".\n\nIf the 2026-27 NFL regular season is '
    "shortened, truncated, or ends early for any reason, the outcome shall be determined using available official "
    "data for completed games.\n\nIf the 2026-27 NFL regular season is cancelled, postponed after {cutoff}, or it "
    'cannot be determined how many {stat} {who} recorded within that timeframe, this market will resolve to "50-50".'
    "\n\nThe resolution source for this market will be official information from the NFL; however, a consensus of "
    "credible reporting may also be used.")
ONLY = ("Only regular season games count. Playoff games, including Wild Card, Divisional, Conference Championship, "
        "and Pro Football Championship games, do not count.\n\n")
CUTOFF = "January 26, 2027, 11:59 PM ET"
STAT_END = "2027-01-27T04:59:00Z"


def player_market(who, n, stat="rushing yards", *, event=None, cutoff=CUTOFF, text=None, **kw) -> Market:
    """One threshold of the player's own event."""
    event = event or f"p-{who}-{stat}"
    text = text or STAT_RULES.format(stat=stat, who=who, n=n, this="this market", only="", cutoff=cutoff)
    return mk(f"{event}:{n}", event, f"Will {who} have {n}+ {stat} in the 2026-27 NFL regular season?",
              f"{n}+ {stat}", text, neg_risk=False, **{"end": STAT_END, **kw})


def listed_market(who, n, stat="rushing yards", *, event=None, cutoff=CUTOFF, text=None, **kw) -> Market:
    """The player's market in the list of players at one threshold."""
    event = event or f"l-{stat}-{n}"
    text = text or STAT_RULES.format(stat=stat, who="the listed player", n=n, this="the associated market",
                                     only=ONLY, cutoff=cutoff)
    return mk(f"{event}:{who}", event, f"Will {who} have {n}+ {stat} in the 2026-27 NFL regular season?", who, text,
              neg_risk=False, **{"end": STAT_END, **kw})


def stat_rels(markets, events=None, **kw):
    res = find_number_links(markets, events or events_of(markets), settings(**kw), now=NOW)
    return res, [r for r in res.relationships if r.verification[NUMBER].get("kind") == "season_stat"]


def test_a_list_threshold_is_linked_to_its_neighbours_in_the_players_event():
    ms = [*(player_market("Kyren Williams", n) for n in ("599.5", "799.5", "974.5", "1,174.5", "1,374.5")),
          listed_market("Kyren Williams", "1,000"), listed_market("James Cook", "1,000")]
    res, rels = stat_rels(ms)
    assert len(rels) == 1 and res.stats["season_stat_subjects"] == 1 and res.stats["season_stats"] == 7
    rel = rels[0]
    assert rel.source == SOURCE and rel.kind == RelationshipKind.CROSS_EVENT
    # the neighbours only: the player's own ladder links the rest
    assert constraints(res) == {"p-Kyren Williams-rushing yards:1,174.5 -> l-rushing yards-1,000:Kyren Williams",
                                "l-rushing yards-1,000:Kyren Williams -> p-Kyren Williams-rushing yards:974.5"}
    assert rel.verification[NUMBER]["player"] == "Kyren Williams"
    assert any("same player" in r for r in rel.risks) and not any("end dates differ" in r for r in rel.risks)
    by_cid = {m.condition_id: m for m in ms}
    assert check_relationship(rel, by_cid, settings(), events=events_of(ms)) == []


def test_whole_number_stats_make_half_thresholds_equal():
    ms = [player_market("Kyren Williams", "9.5", "rushing touchdowns"), player_market("Kyren Williams", "11.5",
                                                                                      "rushing touchdowns"),
          listed_market("Kyren Williams", "10", "rushing touchdowns")]
    res, rels = stat_rels(ms)
    assert constraints(res) == {
        "p-Kyren Williams-rushing touchdowns:9.5 <-> l-rushing touchdowns-10:Kyren Williams",
        "p-Kyren Williams-rushing touchdowns:11.5 -> l-rushing touchdowns-10:Kyren Williams"}
    assert "whole numbers" in rels[0].reasoning
    # a stat that is not counted in whole numbers: 9.5 and 10 are different thresholds
    ms = [player_market("Kyren Williams", "9.5", "fantasy points"), listed_market("Kyren Williams", "10",
                                                                                 "fantasy points")]
    res, _ = stat_rels(ms)
    assert constraints(res) == {"l-fantasy points-10:Kyren Williams -> p-Kyren Williams-fantasy points:9.5"}


def test_names_with_periods_and_event_descriptions_with_the_listed_number():
    ms = [player_market("A.J. Brown Jr.", "999.5", "receiving yards"), listed_market("A.J. Brown Jr.", "1,000",
                                                                                     "receiving yards")]
    ev = events_of(ms)
    generic = STAT_RULES.format(stat="receiving yards", who="A.J. Brown Jr.", n="the listed number",
                                this="this market", only="", cutoff=CUTOFF)
    ev[ms[0].event_id] = replace(ev[ms[0].event_id], description=generic)
    ev[ms[1].event_id] = replace(ev[ms[1].event_id], description=ms[1].description)
    assert len(stat_rels(ms, ev)[1]) == 1
    ev[ms[0].event_id] = replace(ev[ms[0].event_id], description=generic.replace("A.J. Brown Jr.", "A.J. Brown"))
    assert stat_rels(ms, ev)[1] == []  # the event describes another player


@pytest.mark.parametrize("change", [
    lambda p, li: (p, replace(li, group_item_title="James Cook")),  # the list's label names another player
    lambda p, li: (replace(p, group_item_title="899.5+ rushing yards"), li),  # label and question disagree
    lambda p, li: (replace(p, description=p.description.replace("999.5", "899.5")), li),  # rules and question disagree
    lambda p, li: (replace(p, description=p.description.replace("Kyren Williams", "Kyren Williams Sr.")), li),
    lambda p, li: (replace(p, description=p.description.replace("rushing yards", "receiving yards")), li),
    lambda p, li: (replace(p, description=p.description.replace("2026-27", "2025-26")), li),
    lambda p, li: (replace(p, description=p.description.replace("January 26", "January 19")), li),  # another cut-off
    lambda p, li: (replace(p, description=p.description + " Preseason games count."), li),  # not the template
    lambda p, li: (replace(p, description=p.description.replace("does not play", "is traded")), li),
    lambda p, li: (p, replace(li, description=li.description.replace('resolve to "50-50"', 'resolve to "No"'))),
    lambda p, li: (replace(p, clarifications=[{"text": "x"}]), li),
    lambda p, li: (p, replace(li, resolution_source="https://nfl.com")),
    lambda p, li: (replace(p, neg_risk=True), li),
    lambda p, li: (replace(p, end_date=None), li),
    lambda p, li: (replace(p, end_date="2026-11-01T00:00:00Z"), li),  # ended
    lambda p, li: (replace(p, closed=True), li),
    lambda p, li: (replace(p, taker_delay_ms=3000), li),
    lambda p, li: (replace(p, question=p.question.replace("Will Kyren", "Will the Rams' Kyren")), li),
    lambda p, li: (replace(p, question=p.question.replace("NFL regular season", "NFL season")), li),
])
def test_anything_off_the_template_is_not_linked(change):
    p, li = player_market("Kyren Williams", "999.5"), listed_market("Kyren Williams", "1,000")
    assert len(stat_rels([p, li])[1]) == 1
    assert stat_rels(list(change(p, li)))[1] == []


def test_one_event_alone_or_a_repeated_threshold_gives_nothing():
    own = [player_market("Kyren Williams", n) for n in ("799.5", "999.5")]
    assert stat_rels(own)[1] == []  # one event: the code ladders' business
    twice = [*own, replace(own[1], condition_id="dup"), listed_market("Kyren Williams", "1,000")]
    res, rels = stat_rels(twice)
    assert rels == [] and res.stats["by_form"]["stat_duplicate_threshold"] == 1


def test_end_dates_may_differ_with_a_risk_note():
    ms = [player_market("Kyren Williams", "9.5", "rushing touchdowns", end="2027-01-12T23:59:00Z"),
          listed_market("Kyren Williams", "10", "rushing touchdowns")]
    _, rels = stat_rels(ms)
    assert len(rels) == 1 and any("end dates differ" in r for r in rels[0].risks)


def test_three_events_and_equal_thresholds_across_lists():
    ms = [player_market("Kyren Williams", "999.5"), player_market("Kyren Williams", "1,199.5"),
          listed_market("Kyren Williams", "1,000"), listed_market("Kyren Williams", "1,200", event="l2"),
          listed_market("Kyren Williams", "1,500", event="l3")]
    res, rels = stat_rels(ms)
    assert len(rels) == 1
    assert constraints(res) == {
        "p-Kyren Williams-rushing yards:999.5 <-> l-rushing yards-1,000:Kyren Williams",
        "p-Kyren Williams-rushing yards:1,199.5 -> l-rushing yards-1,000:Kyren Williams",
        "p-Kyren Williams-rushing yards:1,199.5 <-> l2:Kyren Williams",
        "l3:Kyren Williams -> l2:Kyren Williams"}


def test_season_stat_constraints_hold_for_every_total():
    ms = [*(player_market("Kyren Williams", n, "rushing touchdowns") for n in ("7.5", "9.5", "11.5")),
          listed_market("Kyren Williams", "10", "rushing touchdowns"),
          listed_market("Kyren Williams", "8", "rushing touchdowns", event="l8")]
    res, rels = stat_rels(ms)
    by_cid = {m.condition_id: m for m in ms}
    threshold = {m.condition_id: Decimal(m.condition_id.split(":")[1]) if m.event_id.startswith("p-")
                 else Decimal(re.search(r"have ([\d.]+)\+", m.question).group(1)) for m in ms}
    for total in range(0, 14):
        for rel in rels:
            world = {rm.alias: total >= threshold[rm.condition_id] for rm in rel.markets}
            for c in rel.constraints:
                assert evaluate(parse_constraint(c), world) is True, (total, c)
    assert all(rm.condition_id in by_cid for rel in rels for rm in rel.markets)


# ---- season-stat links: texts that must not link


def test_a_namesake_that_is_not_a_candidate_still_blocks_the_link():
    p = player_market("Josh Allen", "999.5")
    one = listed_market("Josh Allen", "1,000")
    for other in (replace(one, condition_id="x", clarifications=[{"text": "the other Josh Allen"}]),
                  replace(one, condition_id="x", taker_delay_ms=3000),
                  replace(one, condition_id="x", end_date="2026-11-01T00:00:00Z")):
        assert stat_rels([p, one, other])[1] == []


def test_a_clarification_anywhere_in_either_event_stops_the_link():
    p, li = player_market("Josh Allen", "999.5"), listed_market("Josh Allen", "1,000")
    sibling = replace(player_market("Josh Allen", "799.5"), clarifications=[{"text": "the linebacker"}])
    res, rels = stat_rels([p, li, sibling])
    assert rels == [] and res.stats["by_form"]["stat_clarified"] == 1
    other_player = replace(listed_market("James Cook", "1,000"), clarifications=[{"text": "x"}])
    assert stat_rels([p, li, other_player])[1] == []


@pytest.mark.parametrize("who", ["the featured player", "The featured player", "the player named in the title", "he",
                                 "this event's player", "Player listed in the title"])
def test_a_pointer_is_not_a_name(who):
    ms = [player_market(who, "999.5", event="a"), player_market(who, "1,099.5", event="b")]
    ev = events_of(ms)
    ev["a"] = replace(ev["a"], title=f"Kyren Williams rushing yards ({who})")
    ev["b"] = replace(ev["b"], title=f"James Cook rushing yards ({who})")
    assert stat_rels(ms, ev)[1] == []


def test_the_players_own_event_must_name_the_player_in_its_title():
    ms = [player_market("Kyren Williams", "999.5"), listed_market("Kyren Williams", "1,000")]
    ev = events_of(ms)
    assert len(stat_rels(ms, ev)[1]) == 1
    ev[ms[0].event_id] = replace(ev[ms[0].event_id], title="Pro Football: James Cook 2026-27 Rushing Yards")
    assert stat_rels(ms, ev)[1] == []


@pytest.mark.parametrize("stat", ["average rushing yards", "air yards", "fantasy yards", "expected touchdowns",
                                  "per game receptions", "sacks", "yards per carry"])
def test_only_listed_stats_are_counted_in_whole_numbers(stat):
    ms = [player_market("Kyren Williams", "4.5", stat), listed_market("Kyren Williams", "5", stat)]
    res, _ = stat_rels(ms)
    assert constraints(res) == {f"l-{stat}-5:Kyren Williams -> p-Kyren Williams-{stat}:4.5"}  # never an equality


@pytest.mark.parametrize("end", ["2026-12-01T00:00:00Z", "2030-12-01T00:00:00Z", "2027-02-01T00:00:00Z"])
def test_an_end_date_far_from_the_cutoff_is_not_linked(end):
    ms = [player_market("Kyren Williams", "999.5", end=end), listed_market("Kyren Williams", "1,000")]
    assert stat_rels(ms)[1] == []


@pytest.mark.parametrize("label", ["999.5+ receiving yards", "999.5+1 bonus", "999.5+", "999.5+ rushing yards or more"])
def test_the_label_is_the_threshold_and_stat_exactly(label):
    ms = [replace(player_market("Kyren Williams", "999.5"), group_item_title=label),
          listed_market("Kyren Williams", "1,000")]
    assert stat_rels(ms)[1] == []


def test_touchdown_labels_may_say_tds_and_every_link_carries_the_early_resolution_note():
    ms = [replace(player_market("Kyren Williams", "9.5", "rushing touchdowns"), group_item_title="9.5+ rushing TDs"),
          listed_market("Kyren Williams", "10", "rushing touchdowns")]
    _, rels = stat_rels(ms)
    assert len(rels) == 1 and any("as soon as a threshold is reached" in r for r in rels[0].risks)


def test_a_relationship_over_the_size_limit_is_dropped_and_not_counted():
    ms = [player_market("Kyren Williams", "799.5"), player_market("Kyren Williams", "1,199.5"),
          listed_market("Kyren Williams", "1,000")]
    res, rels = stat_rels(ms, max_ladder_size=2)
    assert rels == [] and res.stats["by_form"] == {"stat_too_large": 1}


def test_the_same_threshold_written_two_ways_in_one_event_is_a_duplicate():
    p = player_market("Kyren Williams", "1,000")
    twin = replace(player_market("Kyren Williams", "1000"), condition_id="twin")
    assert stat_rels([p, twin, listed_market("Kyren Williams", "1,200")])[1] == []


def test_season_stat_constraints_hold_for_totals_that_are_not_whole():
    ms = [player_market("Kyren Williams", "4.5", "yards per carry"), listed_market("Kyren Williams", "5",
                                                                                 "yards per carry")]
    _, rels = stat_rels(ms)
    threshold = {ms[0].condition_id: Decimal("4.5"), ms[1].condition_id: Decimal("5")}
    for total in (Decimal("4.4"), Decimal("4.5"), Decimal("4.7"), Decimal("5"), Decimal("5.3")):
        for rel in rels:
            world = {rm.alias: total >= threshold[rm.condition_id] for rm in rel.markets}
            assert all(evaluate(parse_constraint(c), world) is True for c in rel.constraints), total


# ---------------------------------------------------------------------------- day's extremes

DAY_RULES = (
    "This market will resolve to the temperature range that contains the {kind} temperature reported at {station} "
    "on 15 Nov '26.\n\nThe qualifying value is the {kind} temperature reported in the hourly temperature remark of "
    "any routine (METAR) observation for {station} on that date, in tenths of a degree Celsius as reported.\n\nEach "
    "market in this event states its range in whole degrees. The qualifying value is rounded to the nearest whole "
    "degree, with a value ending in exactly half rounded up to the next higher whole degree.\n\nIn the event that "
    "neither source has published data sufficient to determine a temperature for the observation date, this market "
    "will resolve to the lowest bracket.")
DAY_END = "2026-11-17T12:00:00Z"


def day_list(kind, cuts, *, unit="F", place="New York City", day="November 15", station="LaGuardia Airport (KLGA)",
             event=None, text=None, **kw) -> list[Market]:
    """A "highest" or "lowest" temperature event: "cuts[0] or below", then brackets up to each
    further cut, then "the last cut + 1 or higher" (two degrees to a bracket in °F, one in °C)."""
    event = event or f"{kind}-{place}-{day}"
    text = text or DAY_RULES.format(kind=kind, station=station)
    q = f"Will the {kind} temperature in {place} be {{}} on {day}?"
    out = [mk(f"{event}:le{cuts[0]}", event, q.format(f"{cuts[0]}°{unit} or below"), f"{cuts[0]}°{unit} or below", text,
              **{"end": DAY_END, **kw})]
    for lo, hi in zip(cuts, cuts[1:], strict=False):
        if hi - lo == 1:
            label, phrase = f"{hi}°{unit}", f"{hi}°{unit}"
        else:
            label, phrase = f"{lo + 1}-{hi}°{unit}", f"between {lo + 1}-{hi}°{unit}"
        out.append(mk(f"{event}:{lo + 1}to{hi}", event, q.format(phrase), label, text, **{"end": DAY_END, **kw}))
    top = cuts[-1] + 1
    out.append(mk(f"{event}:ge{top}", event, q.format(f"{top}°{unit} or higher"), f"{top}°{unit} or higher", text,
                  **{"end": DAY_END, **kw}))
    return out


def day_events(markets, **kw) -> dict[str, Event]:
    """Events that list exactly the markets given (a list is complete only when read whole)."""
    return {k: replace(v, market_condition_ids=tuple(m.condition_id for m in markets if m.event_id == k))
            for k, v in events_of(markets, **kw).items()}


def day_rels(markets, events=None, **kw):
    res = find_number_links(markets, events or day_events(markets), settings(**kw), now=NOW)
    return res, [r for r in res.relationships if r.verification[NUMBER].get("kind") == "day_extremes"]


def _day_range(m: Market) -> tuple[float, float]:
    tag = m.condition_id.split(":")[1]
    if tag.startswith("le"):
        return float("-inf"), int(tag[2:])
    if tag.startswith("ge"):
        return int(tag[2:]), float("inf")
    lo, hi = tag.split("to")
    return int(lo), int(hi)


def test_a_days_highest_and_lowest_temperature_are_linked_cut_by_cut():
    high, low = day_list("highest", [39, 41, 43]), day_list("lowest", [37, 39, 41])
    ms = [*high, *low]
    res, rels = day_rels(ms)
    assert res.stats["day_lists"] == 2 and res.stats["day_pairs"] == 1 and res.stats["by_form"] == {
        "day_exclusion": 2, "day_top": 2, "day_bottom": 2}
    h, lo = "highest-New York City-November 15", "lowest-New York City-November 15"
    # no "lowest" bracket starts above 43, so the cut at 43 links nothing
    assert constraints(res) == {
        f"at_most_one({h}:le39, {lo}:40to41, {lo}:ge42)", f"at_most_one({h}:le39, {h}:40to41, {lo}:ge42)",
        # top: the lowest is above 39 (41) -> the highest is; bottom: the highest is 39 (41) or below -> the lowest is
        f"({lo}:40to41 or {lo}:ge42) -> ({h}:40to41 or {h}:42to43 or {h}:ge44)", f"{lo}:ge42 -> ({h}:42to43 or {h}:ge44)",
        f"{h}:le39 -> ({lo}:le37 or {lo}:38to39)", f"({h}:le39 or {h}:40to41) -> ({lo}:le37 or {lo}:38to39 or {lo}:40to41)",
        f"at_most_one({lo}:40to41, {lo}:ge42)", f"at_most_one({h}:40to41, {h}:42to43, {h}:ge44)",
        f"at_most_one({h}:42to43, {h}:ge44)", f"at_most_one({lo}:le37, {lo}:38to39)", f"at_most_one({h}:le39, {h}:40to41)",
        f"at_most_one({lo}:le37, {lo}:38to39, {lo}:40to41)"}
    rel = next(r for r in rels if r.verification[NUMBER]["form"] == "exclusion")
    assert rel.source == SOURCE and rel.kind == RelationshipKind.CROSS_EVENT
    assert any("one by one" in r for r in rel.risks)
    by_cid = {m.condition_id: m for m in ms}
    assert all(check_relationship(r, by_cid, settings(), events=events_of(ms)) == [] for r in rels)


def test_day_constraints_hold_whenever_the_high_is_not_below_the_low_and_miss_no_pair():
    for unit, hi_cuts, lo_cuts in (("F", [39, 41, 43, 45], [33, 35, 37, 39, 41]), ("C", [-4, -3, -2, -1, 0], [-6, -5, -4, -3]),
                                   ("C", [2, 3, 4], [2, 3, 4])):
        high, low = day_list("highest", hi_cuts, unit=unit), day_list("lowest", lo_cuts, unit=unit)
        _, rels = day_rels([*high, *low])
        rng = {m.condition_id: _day_range(m) for m in (*high, *low)}
        is_high = {m.condition_id for m in high}
        for t_low in range(-10, 50):
            for t_high in range(t_low, 50):
                for rel in rels:
                    world = {rm.alias: rng[rm.condition_id][0] <= (t_high if rm.condition_id in is_high else t_low)
                             <= rng[rm.condition_id][1] for rm in rel.markets}
                    assert all(evaluate(parse_constraint(c), world) is True for c in rel.constraints), (t_low, t_high)
        together = {frozenset((a.condition_id, b.condition_id)) for rel in rels
                    if rel.verification[NUMBER]["form"] == "exclusion" for a in rel.markets for b in rel.markets}
        for a in high:
            for b in low:  # every pair that "highest >= lowest" forbids is in some relationship
                assert (rng[a.condition_id][1] < rng[b.condition_id][0]) == (
                    frozenset((a.condition_id, b.condition_id)) in together), (a.condition_id, b.condition_id)


@pytest.mark.parametrize("change", [
    dict(place="Boston"), dict(day="November 16"), dict(unit="C"), dict(station="Newark Airport (KEWR)"),
    dict(end="2026-11-18T12:00:00Z"), dict(resolution_source="https://example.com/other"),
    dict(clarifications=({"text": "x"},)),
    dict(text=DAY_RULES.format(kind="lowest", station="LaGuardia Airport (KLGA)") + " The daily minimum counts."),
    dict(text=DAY_RULES.format(kind="lowest", station="LaGuardia Airport (KLGA)").replace("routine", "special")),
])
def test_a_day_pair_off_the_pattern_is_not_linked(change):
    assert day_rels([*day_list("highest", [39, 41, 43]), *day_list("lowest", [37, 39, 41], **change)])[1] == []


def test_day_lists_that_are_not_read():
    high, low = day_list("highest", [39, 41, 43]), day_list("lowest", [37, 39, 41])
    assert day_rels([*high, *low])[1]
    # the same extreme twice, an augmented event, a label that disagrees, overlapping brackets, another question
    assert day_rels([*high, *day_list("highest", [37, 39, 41], event="again")])[1] == []
    assert day_rels([*high, *low], day_events([*high, *low], neg_risk_augmented=True))[1] == []
    assert day_rels([*high, replace(low[1], group_item_title="36-39°F"), low[0], *low[2:]])[1] == []
    assert day_rels([*high, *low, replace(low[1], condition_id="twin")])[1] == []
    assert day_rels([*high, replace(low[0], question=low[0].question.replace("be ", "reach ")), *low[1:]])[1] == []
    assert day_rels([*high, *(replace(m, neg_risk=False) for m in low)])[1] == []


def test_a_day_member_that_is_not_a_candidate_is_left_out_and_a_large_cut_is_dropped():
    high, low = day_list("highest", [39, 41, 43]), day_list("lowest", [37, 39, 41])
    res, rels = day_rels([*high, *low[:-1], replace(low[-1], active=False)])
    assert rels and all(low[-1].condition_id not in {rm.condition_id for rm in r.markets} for r in rels)
    assert not any(r.verification[NUMBER]["form"] == "top" and low[-1].condition_id in str(r.constraints) for r in rels)
    # a bracket that is not a candidate on the implied side: no implication onto that side at that cut
    res, rels = day_rels([replace(high[-1], active=False), *high[:-1], *low])
    assert "day_top" not in res.stats["by_form"] and res.stats["by_form"]["day_bottom"] == 2
    res, rels = day_rels([*high, *low], max_ladder_size=2)
    assert rels == [] and res.stats["by_form"] == {"day_too_large": 8}
    # an implication too large to write whole is written bracket by bracket of its left side
    whole = constraints(day_rels([*high, *low])[0])
    res, rels = day_rels([*high, *low], max_ladder_size=4)
    h, lo = "highest-New York City-November 15", "lowest-New York City-November 15"
    assert f"({lo}:40to41 or {lo}:ge42) -> ({h}:40to41 or {h}:42to43 or {h}:ge44)" in whole
    assert {f"{lo}:40to41 -> ({h}:40to41 or {h}:42to43 or {h}:ge44)",
            f"{lo}:ge42 -> ({h}:40to41 or {h}:42to43 or {h}:ge44)"} <= constraints(res)
    assert res.stats["by_form"] == {"day_exclusion": 2, "day_top": 3, "day_bottom": 3}


def test_day_markets_past_their_end_date_are_still_linked():
    # the end date of these events is noon UTC of the day itself; they trade until resolved
    high, low = day_list("highest", [39, 41, 43], end="2026-11-15T12:00:00Z"), day_list("lowest", [37, 39, 41],
                                                                                       end="2026-11-15T12:00:00Z")
    res, rels = day_rels([*high, *low])
    assert res.stats["by_form"] == {"day_exclusion": 2, "day_top": 2, "day_bottom": 2}
    by_cid = {m.condition_id: m for m in (*high, *low)}
    assert all(check_relationship(r, by_cid, settings(), events=day_events([*high, *low])) == [] for r in rels)


def test_day_implications_need_a_list_read_whole_and_unbroken():
    high, low = day_list("highest", [39, 41, 43]), day_list("lowest", [37, 39, 41])
    ev = day_events([*high, *low])
    # a market of the "highest" event that nobody read: no "top" link; the "bottom" links stand
    hid = {k: (replace(v, market_condition_ids=(*v.market_condition_ids, "hidden")) if k.startswith("highest") else v)
           for k, v in ev.items()}
    res, _ = day_rels([*high, *low], hid)
    assert "day_top" not in res.stats["by_form"] and res.stats["by_form"]["day_bottom"] == 2
    # a gap in the "lowest" list (38-39 missing from the catalog and from the event): no "bottom" link
    gap = [low[0], *low[2:]]
    res, _ = day_rels([*high, *gap])
    assert "day_bottom" not in res.stats["by_form"] and res.stats["by_form"]["day_top"] == 2


# ---------------------------------------------------------------------------- places of one ranking

PLACE_END = "2027-08-01T03:59:00Z"
PLACE_RULES = (
    'This market will resolve to "Yes" if the listed club finishes in {w} place in the final standings of the Example '
    'League for the 2026-27 season. Otherwise, it will resolve to "No". If multiple teams are officially awarded {w} '
    "place, this market will resolve in favor of the team whose listed name comes first alphabetically. If the season "
    'is cancelled or postponed after July 31, 2027, 11:59 PM ET, this market will resolve to "No". The resolution '
    "source will be official information from the Example League.")
PLACE_WORD = {2: "second", 3: "third", 4: "fourth"}
PLACE_TEXTS = {n: PLACE_RULES.format(w=w) for n, w in PLACE_WORD.items()}
PLACE_ASKS = {2: "finish 2nd in", 3: "finish 3rd in", 4: "finish 4th in"}
TOP_RULES = ('Each market in this event will resolve to "Yes" if the listed quarterback finishes the 2026-27 season among '
             "the top {n} quarterbacks by fantasy points. Otherwise it resolves to \"No\".")
CLUBS = ("Alpha FC", "Beta United", "Gamma City")


def place_list(place, clubs=CLUBS, *, event=None, text=None, league="Example League", **kw) -> list[Market]:
    event = event or f"place{place}-{league}"
    text = text or PLACE_TEXTS[place]
    return [mk(f"{event}:{c}", event, f"Will {c} {PLACE_ASKS[place]} the 2026-27 {league}?", c, text,
               **{"end": PLACE_END, **kw}) for c in clubs]


def top_list(n, who=("Josh Allen", "Jalen Hurts"), *, event=None, text=None, **kw) -> list[Market]:
    event = event or f"top{n}"
    return [mk(f"{event}:{w}", event, f"Will {w} finish as a top-{n} QB in the 2026-27 NFL season?", w,
               text or TOP_RULES.format(n=n), **{"end": PLACE_END, "neg_risk": False, **kw}) for w in who]


def place_rels(markets, **kw):
    res = find_number_links(markets, events_of(markets), settings(**kw), now=NOW)
    return res, [r for r in res.relationships if r.verification[NUMBER].get("kind") == "places"]


def test_two_places_of_one_ranking_exclude_each_other_club_by_club():
    ms = [*place_list(2), *place_list(3, CLUBS[:2] + ("Delta Town",))]
    res, rels = place_rels(ms)
    assert res.stats["place_lists"] == 2 and res.stats["place_pairs"] == 1
    assert res.stats["by_form"] == {"place_exclusion": 2}
    assert {r.verification[NUMBER]["entity"] for r in rels} == {"Alpha FC", "Beta United"}  # listed in both
    for r in rels:
        assert r.kind is RelationshipKind.CROSS_EVENT and len(r.markets) == 2
        assert len(r.constraints) == 1 and r.constraints[0].startswith("at_most_one(")
        assert {tuple(v) for v in r.verification[NUMBER]["places"].values()} == {("at", 2), ("at", 3)}
        assert check_relationship(r, {m.condition_id: m for m in ms}, settings(), events=events_of(ms)) == []


def test_a_smaller_top_n_implies_a_larger_one():
    ms = [*top_list(12), *top_list(5)]
    res, rels = place_rels(ms)
    assert res.stats["by_form"] == {"place_nested": 2}
    for r in rels:
        left, right = r.constraints[0].split(" -> ")
        cid = r.verification[NUMBER]["aliases"]
        assert cid[left].startswith("top5:") and cid[right].startswith("top12:")  # top 5 -> top 12, never back


def test_three_places_are_linked_pair_by_pair():
    ms = [*place_list(2), *place_list(3), *place_list(4)]
    res, rels = place_rels(ms)
    assert res.stats["place_pairs"] == 3 and len(rels) == 9


@pytest.mark.parametrize("change", [
    # another deadline in one of the two rules texts
    lambda a, b: (a, place_list(3, text=PLACE_TEXTS[3].replace("July 31, 2027", "June 30, 2027"))),
    # another definition
    lambda a, b: (a, place_list(3, text=PLACE_TEXTS[3].replace("Example League.", "Example League; a play-off decides."))),
    # the texts do not say which place they speak of
    lambda a, b: (a, place_list(3, text=PLACE_TEXTS[2])),
    # another league in the question
    lambda a, b: (a, place_list(3, league="Example League 2", text=PLACE_TEXTS[3])),
    # another end date
    lambda a, b: (a, place_list(3, end="2027-07-01T03:59:00Z")),
    # another resolution source field
    lambda a, b: (a, place_list(3, resolution_source="https://example.org/other")),
    # a clarification on one market
    lambda a, b: (a, [replace(b[0], clarifications=("see note",)), *b[1:]]),
    # the same place twice
    lambda a, b: (a, place_list(2, event="again")),
    # one market of the event asks something else
    lambda a, b: (a, [replace(b[0], question="Will Alpha FC be relegated from the 2026-27 Example League?"), *b[1:]]),
    # a place word of another place than the question's
    lambda a, b: (a, place_list(3, text=PLACE_TEXTS[3].replace("in third place in", "5th in"))),
    # the differing ordinal is a round, not the place (rule 8)
    lambda a, b: (place_list(2, text=PLACE_TEXTS[2] + " Standings are taken after the second round."),
                  place_list(3, text=PLACE_TEXTS[3] + " Standings are taken after the third round.")),
    # ... or a tie-break criterion
    lambda a, b: (place_list(2, text=PLACE_TEXTS[2] + " Ties are broken by the second criterion."),
                  place_list(3, text=PLACE_TEXTS[3] + " Ties are broken by the third criterion.")),
    # ... or a day of the month
    lambda a, b: (place_list(2, text=PLACE_TEXTS[2] + " The table is checked on December 2."),
                  place_list(3, text=PLACE_TEXTS[3] + " The table is checked on December 3.")),
    # ... or a tie clause that moves with the place
    lambda a, b: (place_list(2, text=PLACE_TEXTS[2] + " Clubs tied at place 2 all count."),
                  place_list(3, text=PLACE_TEXTS[3] + " Clubs tied at place 3 all count.")),
    # a number on one side only
    lambda a, b: (a, place_list(3, text=PLACE_TEXTS[3].replace("in third place in", "in third place 3 in"))),
])
def test_place_lists_that_are_not_clearly_one_ranking_are_not_linked(change):
    a, b = change(place_list(2), place_list(3))
    assert place_rels([*a, *b])[1] == []


def test_winner_and_runner_up_lists_are_not_read():
    """A play-off or a split season can make "champion" and "second-place finisher" two rankings."""
    rules = ('This market will resolve to "Yes" if the listed club is determined as {a} of the Example League for the '
             '2026 season. If multiple teams are declared {many}, the alphabetically first resolves "Yes".')
    win = [mk(f"w:{c}", "w", f"Will {c} win the 2026 Example League?", c,
              rules.format(a="the champion", many="winners"), end=PLACE_END) for c in CLUBS]
    second = [mk(f"r:{c}", "r", f"Will {c} be runner-up in the 2026 Example League?", c,
                 rules.format(a="runner-up", many="as second-place finishers"), end=PLACE_END) for c in CLUBS]
    res, rels = place_rels([*win, *second])
    assert rels == [] and res.stats["place_lists"] == 0


def test_a_single_place_and_a_first_n_are_not_linked():
    text = "The listed player finishes the 2026-27 season {} by fantasy points."
    at = [mk(f"at:{w}", "at", f"Will {w} be the #3 QB in the 2026-27 NFL season?", w, text.format("at place 3"),
             end=PLACE_END) for w in ("Josh Allen", "Jalen Hurts")]
    top = [mk(f"top:{w}", "top", f"Will {w} finish as a top-5 QB in the 2026-27 NFL season?", w,
              text.format("in the top 5"), end=PLACE_END) for w in ("Josh Allen", "Jalen Hurts")]
    assert place_rels([*at, *top])[1] == []


def test_top_lists_over_different_weeks_are_not_nested():
    a = top_list(5, text=TOP_RULES.format(n=5) + " Points count over Weeks 1 through 5.")
    b = top_list(12, text=TOP_RULES.format(n=12) + " Points count over Weeks 1 through 12.")
    assert place_rels([*a, *b])[1] == []


def test_a_leaderboard_setting_in_the_rules_keeps_two_place_lists_apart():
    rules = ("This market will resolve according to the {w}-highest ranked Company on the leaderboard at "
             "https://example.ai/board{page} with style control {s}, checked on December 31, 2026, 12:00 PM ET. If "
             'two labs are tied, "Alpha Lab" would be ranked ahead of "Beta Lab".')

    def labs(word, page, s):
        event = f"{word}-{s}"
        return [mk(f"{event}:{c}", event, f"Will {c} be the {word}-best AI lab at the end of December 2026?", c,
                   rules.format(w=word, page=page, s=s), end="2027-01-01T04:59:00Z") for c in ("Alpha Lab", "Beta Lab")]

    off2, off3, on3 = labs("second", "-no-style", "off"), labs("third", "-no-style", "off"), labs("third", "", "on")
    assert len(place_rels([*off2, *off3])[1]) == 2  # a label inside the one rules text is no entity
    assert place_rels([*off2, *on3])[1] == []  # same question sentence, another leaderboard


def test_rules_texts_that_name_the_listed_club_are_one_text():
    def named(place):
        return [replace(m, description=PLACE_TEXTS[place].replace("the listed club", m.group_item_title))
                for m in place_list(place)]

    assert len(place_rels([*named(2), *named(3)])[1]) == 3


def test_non_candidates_and_other_outcomes_are_in_no_place_link():
    a, b = place_list(2), place_list(3)
    b[0] = replace(b[0], closed=True)
    a.append(replace(a[0], condition_id="place2:other", group_item_title="Other", question="Will Other finish 2nd in "
                     "the 2026-27 Example League?", is_other=True))
    res, rels = place_rels([*a, *b])
    assert {r.verification[NUMBER]["entity"] for r in rels} == {"Beta United", "Gamma City"}


def test_place_constraints_hold_for_every_final_table():
    from itertools import permutations

    clubs = (*CLUBS, "Delta Town", "Epsilon SC")
    ms = [*place_list(2, clubs), *place_list(3, clubs), *place_list(4, clubs)]
    _, rels = place_rels(ms)
    assert len(rels) == 15
    for table in permutations(clubs):
        world = {m.condition_id: table.index(m.group_item_title) + 1 == int(m.event_id[5]) for m in ms}
        for r in rels:
            env = {rm.alias: world[rm.condition_id] for rm in r.markets}
            assert all(evaluate(parse_constraint(c), env) for c in r.constraints)


def test_top_n_constraints_hold_for_every_order():
    from itertools import permutations

    who = ("Josh Allen", "Jalen Hurts", "Joe Burrow", "Lamar Jackson")
    ms = [*top_list(1, who), *top_list(2, who), *top_list(3, who)]
    _, rels = place_rels(ms)
    assert len(rels) == 12
    for order in permutations(who):
        world = {m.condition_id: order.index(m.group_item_title) < int(m.event_id[3:]) for m in ms}
        for r in rels:
            env = {rm.alias: world[rm.condition_id] for rm in r.markets}
            assert all(evaluate(parse_constraint(c), env) for c in r.constraints)


UEFA_FULL = ('This market will resolve to "Yes" if the listed team earns a place in the 2027-28 UEFA {c} League through '
             "the 2026-27 Example League season{won}. Qualifying routes that count include the team's final 2026-27 "
             'Example League league position{routes}. Otherwise, this market will resolve to "No". Resolution is based '
             "on the competition to which the listed team is allocated by the final 2026-27 Example League standings, "
             "the 2026-27 domestic cup results, and the 2026-27 UEFA competition winners. A place obtained by playing "
             "and advancing through the UEFA qualifying rounds held after the domestic season does not count, and "
             "movement between competitions caused by those qualifying rounds has no bearing on resolution. Once it "
             "becomes mathematically impossible for the listed team to earn a 2027-28 UEFA {c} League place by these "
             'routes, the associated market will immediately resolve to "No". If the 2026-27 Example League season is '
             "cancelled or postponed past May 31, 2027, 11:59 PM ET such that the 2027-28 UEFA {c} League places cannot "
             'be determined, this market will resolve to "No". The resolution source for this market will be official '
             "information from UEFA and/or the Example League; however, a consensus of credible reporting may also be "
             "used.")
UEFA_WON = " or by winning a 2026-27 UEFA club competition"
UEFA_CUP = " winning a domestic cup competition that carries a 2027-28 UEFA {c} League place"
UEFA_ROUTES = {
    "Champions": (UEFA_WON, "," + UEFA_CUP + ", and earning a 2027-28 UEFA Champions League place by winning the "
                                             "2026-27 UEFA Champions League or Europa League"),
    "Europa": (UEFA_WON, "," + UEFA_CUP + ", and earning a 2027-28 UEFA Europa League place by winning the 2026-27 "
                                          "UEFA Conference League"),
    "Conference": ("", " or" + UEFA_CUP),
}
UEFA_ALLOCATION = ("standings, the 2026-27 domestic cup results, and the 2026-27 UEFA competition winners")
UEFA_ROUNDS = (" A place obtained by playing and advancing through the UEFA qualifying rounds held after the domestic "
               "season does not count, and movement between competitions caused by those qualifying rounds has no "
               "bearing on resolution.")


def uefa_full(c, **changes) -> str:
    won, routes = UEFA_ROUTES[c]
    text = UEFA_FULL.format(c=c, won=changes.pop("won", won), routes=changes.pop("routes", routes).format(c=c))
    for old, new in changes.pop("replace", {}).items():
        assert old in text
        text = text.replace(old, new)
    return text


def uefa_list(c, *, text=None, **kw) -> list[Market]:
    changes = {k: kw.pop(k) for k in ("won", "routes", "replace") if k in kw}
    return [mk(f"uefa-{c}:{club}", f"uefa-{c}", f"Will {club} qualify for the 2027-28 UEFA {c} League?", club,
               text or uefa_full(c, **changes), **{"end": PLACE_END, "neg_risk": False, **kw}) for club in CLUBS]


def test_a_club_is_allocated_to_one_uefa_competition():
    ms = [*uefa_list("Champions"), *uefa_list("Europa"), *uefa_list("Conference")]  # the three texts count other routes
    res, rels = place_rels(ms)
    assert res.stats["place_pairs"] == 3 and res.stats["by_form"] == {"place_exclusion": 9, "place_slot": 9}
    assert all(r.constraints[0].startswith("at_most_one(") and len(r.markets) == 2 for r in rels)
    assert all(PLACE_SLOT_NOTE in r.risks and PLACE_DATES_NOTE not in r.risks for r in rels)


@pytest.mark.parametrize("other", [
    lambda: uefa_list("Europa", replace={"May 31": "June 7"}),  # another cut-off: it can only turn a market to No
    lambda: uefa_list("Europa", end="2027-09-01T00:00:00Z"),  # another end date
    # markets of one event with two end dates
    lambda: [replace(m, end_date="2027-09-01T00:00:00Z") if i else m
             for i, m in enumerate(uefa_list("Europa"))],
])
def test_uefa_lists_with_other_dates_are_linked_with_a_note(other):
    for first in ("Champions", "Conference"):
        ms = [*uefa_list(first), *other()]
        rels = place_rels(ms)[1]
        assert len(rels) == 3 and all(r.constraints[0].startswith("at_most_one(") for r in rels)
        assert all(PLACE_SLOT_NOTE in r.risks and PLACE_DATES_NOTE in r.risks for r in rels)
        for r in rels:
            assert check_relationship(r, {m.condition_id: m for m in ms}, settings(), events=events_of(ms)) == []


def test_uefa_lists_of_a_league_named_without_an_article():
    plain = {"replace": {"and/or the Example League": "and/or Example League"}}
    assert len(place_rels([*uefa_list("Champions", **plain), *uefa_list("Europa", **plain)])[1]) == 3


@pytest.mark.parametrize("other", [
    lambda: uefa_list("Europa", replace={"Example League": "Sample League"}),  # another league
    lambda: uefa_list("Europa", end="soon"),  # an end date that is no date
    lambda: place_list(2),  # a place list is no competition list
    # a market that also pays for the other competition (rule 8)
    lambda: uefa_list("Europa", replace={"Europa League through": "Europa League or Champions League through"}),
    lambda: uefa_list("Europa", won=" or a UEFA Champions League place by winning a club competition"),
    lambda: uefa_list("Europa", routes="," + UEFA_CUP + ", and earning a 2027-28 UEFA Champions League place by "
                                                        "winning the 2026-27 UEFA Conference League"),
    # ... or for a place in any competition, in the routes' own words (the route reading)
    lambda: uefa_list("Europa", won=" or a 2027-28 UEFA club competition place"),
    lambda: uefa_list("Europa", routes="," + UEFA_CUP + ", and earning a 2027-28 UEFA club competition place"),
    lambda: uefa_list("Europa", won=" or by winning a 2025-26 UEFA club competition"),  # a third season
    lambda: uefa_list("Europa", won=" or through the UEFA qualifying rounds"),  # a route in other words
    lambda: uefa_list("Europa", replace={UEFA_ROUNDS: ""}),  # the qualifying rounds count here
    lambda: uefa_list("Europa", replace={UEFA_ALLOCATION: "standings and the 2026-27 domestic cup results"}),
])
def test_uefa_lists_need_the_one_template_filled_alike(other):
    for first in ("Champions", "Conference"):
        assert place_rels([*uefa_list(first), *other()])[1] == []


@pytest.mark.parametrize("both", [
    # an allocation that does not cover the routes the texts count: second by the table, and winner of a cup
    {"replace": {UEFA_ALLOCATION: "standings"}},
    {"replace": {"Resolution is based on": "For the league position route, resolution is based on"}},
    {"replace": {"Resolution is based on the competition to which the listed team is allocated by the final 2026-27 "
                 "Example League " + UEFA_ALLOCATION + ". ": ""}},
    # a sentence more, the same in both texts, that pays for another competition
    {"replace": {' Otherwise, this market will resolve to "No".': ' A UEL place also counts. Otherwise, this market '
                                                                  'will resolve to "No".'}},
    {"replace": {' Otherwise, this market will resolve to "No".': ' Any UEFA place also counts. Otherwise, this '
                                                                  'market will resolve to "No".'}},
    # the texts speak of another season than the questions
    {"replace": {"2027-28": "2028-29", "2026-27": "2027-28"}},
])
def test_uefa_texts_changed_alike_are_not_the_template(both):
    for pair in (("Champions", "Europa"), ("Europa", "Conference")):
        assert place_rels([m for c in pair for m in uefa_list(c, **both)])[1] == []


# League place lists: winner, runner-up and "finish Nth" of a listed league season, read by whole templates

LEAGUE_WIN = (
    'This market will resolve to "Yes" if the listed club is determined as the champion of the {l} for the {s} season. '
    'Otherwise, it will resolve to "No".\n\nIf at any point it becomes impossible for a listed participant to be named '
    "as the champion of {l} for the {s} season per the rules of {l} (e.g., the participant is eliminated), the "
    'corresponding market will resolve to "No".\n\nIf multiple teams are declared winners, this market will resolve in '
    "favor of the team whose listed name comes first alphabetically.\n\nIf this event is cancelled, postponed after "
    'July 31, 2027, 11:59 PM ET, or a champion has not been declared within this timeframe, this market will resolve '
    'to "Other".\n\nThe resolution source will be official information from the {l}; however, a consensus of credible '
    "reporting may also be used.")
LEAGUE_RU = (
    'This market will resolve to "Yes" if the listed club is determined as the runner-up of the {l} for the {s} '
    'season. Otherwise, it will resolve to "No".\n\nIf at any point it becomes impossible for a listed participant to '
    "finish as runner-up of {l} for the {s} season per the rules of {l} (e.g., the participant is eliminated), the "
    'corresponding market will resolve to "No".\n\nIf multiple teams are declared as second-place finishers, this '
    "market will resolve in favor of the team whose listed name comes first alphabetically.\n\nIf this event is "
    "cancelled, postponed after July 31, 2027, 11:59 PM ET, or a runner-up has not been declared within this "
    'timeframe, this market will resolve to "Other".\n\nThe resolution source will be official information from the '
    "{l}; however, a consensus of credible reporting may also be used.")
LEAGUE_THIRD = (
    'This market will resolve to "Yes" if the listed team finishes {n} in the final standings of the {s} {l} season. '
    'Otherwise, it will resolve to "No".\n\nIn the event of a tie, this market will resolve to the team officially '
    "recognized by {l} as finishing in third place. If multiple teams are officially awarded third place, the market "
    "will resolve to the team whose listed name comes first alphabetically.\n\nIf at any point it becomes impossible "
    'for the listed club to finish {n} in the {s} {l} season, the market will resolve to "No".\n\nIf the {s} {l} season '
    "is cancelled, postponed after June 30, 2027, 11:59 PM ET, or there is otherwise no {n} place team declared "
    'within that timeframe, this market will resolve to "Other".\n\nThe primary resolution source will be official '
    "information from {l}. A consensus of credible reporting may also be used.")
LEAGUE_NTH = (
    'This market will resolve to "Yes" if the listed team finishes {n} in the {s} {l}. Otherwise, the associated '
    'market will resolve to "No".\n\nIf at any point it becomes impossible for the listed team to finish {n} in the '
    '{s} {l}, the associated market will resolve to "No".\n\nIf the {s} {l} season is cancelled, postponed after June '
    "30, 2027, 11:59 PM ET, or there is otherwise no {n} place team declared within that timeframe, this market will "
    'resolve to "Other".\n\nThe resolution source for this market will be official information from {l}; however, a '
    "consensus of credible reporting may also be used.")
LEAGUE_FORMS = {"win": ("win", LEAGUE_WIN, "2027-08-01T03:59:00Z"), "ru": ("be runner-up in", LEAGUE_RU, PLACE_END),
                "3rd": ("finish 3rd in", LEAGUE_THIRD, "2027-07-01T03:59:00Z"),
                "15th": ("finish 15th in", LEAGUE_NTH, "2027-07-01T03:59:00Z")}


def league_list(form, *, league="Eredivisie", season="2026-27", text=None, replace=None, asked=None, n=None,
                clubs=CLUBS, event=None, **kw) -> list[Market]:
    ask, template, end = LEAGUE_FORMS[form]
    text = text or template.format(l=league, s=season, n=n or form)
    for old, new in (replace or {}).items():
        assert old in text
        text = text.replace(old, new)
    event = event or f"league-{form}-{league}-{season}"
    return [mk(f"{event}:{c}", event, f"Will {c} {asked or ask} the {season} {league}?", c, text,
               **{"end": end, "resolution_source": "" if form in ("3rd", "15th") else "https://example.com", **kw})
            for c in clubs]


def test_winner_runner_up_and_places_of_a_listed_league_exclude_each_other():
    ms = [m for form in LEAGUE_FORMS for m in league_list(form)]
    res, rels = place_rels(ms)
    assert res.stats["place_lists"] == 4 and res.stats["place_pairs"] == 6
    assert res.stats["by_form"] == {"place_exclusion": 18, "place_league": 18}
    places = {frozenset(n for _, n in r.verification[NUMBER]["places"].values()) for r in rels}
    assert places == {frozenset(pair) for pair in ([1, 2], [1, 3], [1, 15], [2, 3], [2, 15], [3, 15])}
    for r in rels:
        assert len(r.markets) == 2 and r.constraints[0].startswith("at_most_one(")
        assert PLACE_LEAGUE_NOTE in r.risks and PLACE_EARLY_NOTE in r.risks
        dated = {n for _, n in r.verification[NUMBER]["places"].values()} not in ({1, 2}, {3, 15})
        assert (PLACE_DATES_NOTE in r.risks) == dated  # winner and runner-up end 31 July, the places 30 June
        assert check_relationship(r, {m.condition_id: m for m in ms}, settings(), events=events_of(ms)) == []


def test_league_names_with_dots_and_brackets_are_read():
    for league, season in (("2. Bundesliga", "2026-27"), ("NB I (Hungary)", "2026-27"), ("Allsvenskan (Sweden)", "2026")):
        ms = [*league_list("win", league=league, season=season), *league_list("3rd", league=league, season=season)]
        assert len(place_rels(ms)[1]) == 3


@pytest.mark.parametrize("other", [
    lambda: league_list("ru", league="A League Soccer"),  # a play-off league: not on the list
    lambda: league_list("ru", league="Serbian SuperLiga"),  # format of the season not certain
    lambda: [m for form in ("win", "ru") for m in league_list(form, league="Uzbekistan Super League", season="2026")],
    lambda: league_list("ru", league="Eredivisie Women"),  # a listed name inside another league's name
    lambda: [m for form in ("win", "ru") for m in league_list(form, league="Premier League 2")],
    lambda: [m for form in ("win", "ru") for m in league_list(form, season="2026")],  # listed for 2026-27 only
    lambda: league_list("3rd", asked="finish 1st in", n="1st"),  # the same place asked twice
    lambda: league_list("ru", season="2027-28"),  # a season whose format nobody checked
    lambda: league_list("ru", league="Ligue 1"),  # another league
    lambda: league_list("ru", replace={"for the 2026-27 season. Otherwise": "for the 2025-26 season. Otherwise"}),
    lambda: league_list("ru", replace={"runner-up of the Eredivisie": "runner-up of the Eredivisie play-offs"}),
    lambda: league_list("ru", replace={'Otherwise, it will resolve to "No".':
                                       'The play-off final decides the runner-up. Otherwise, it will resolve to "No".'}),
    lambda: league_list("ru", replace={"runner-up": "champion"}),  # the winner's text under the runner-up's question
    lambda: league_list("ru", replace={"If multiple teams are declared as second-place finishers, this market will "
                                       "resolve in favor of the team whose listed name comes first alphabetically."
                                       "\n\n": ""}),
    lambda: league_list("ru", clarifications="The runner-up is the loser of the final."),
    lambda: league_list("3rd", n="4th"),  # the question asks for 3rd, the text for 4th
    lambda: league_list("3rd", asked="finish 4th in", n="4th"),  # the tie-break text is written for third place only
    lambda: league_list("15th", replace={"finishes 15th in the": "finishes 15th in the Apertura of the"}),
    lambda: league_list("15th", replace={"June 30, 2027, 11:59 PM ET": "the final"}),
    lambda: league_list("15th", league="Example League"),  # an unlisted league in the listed template
])
def test_league_lists_need_a_listed_season_and_the_whole_template(other):
    assert place_rels([*league_list("win"), *other()])[1] == []


def test_unlisted_leagues_are_still_read_word_by_word():
    ms = [*league_list("15th", league="Example League"), *league_list("15th", league="Example League", n="14th",
                                                                      asked="finish 14th in", event="fourteenth")]
    rels = place_rels(ms)[1]
    assert len(rels) == 3 and all(PLACE_LEAGUE_NOTE not in r.risks for r in rels)


# ---------------------------------------------------------------------------- nominee and winner lists

AWARD_INTRO = ("The Example Awards are presented annually by the Example Academy. For the 9th Example Awards, "
               "nominations are scheduled for January 21, 2027, and the ceremony for March 14, 2027.\n\n")
AWARD_NOT = (' If a film is not officially nominated for {short} when the 2027 nominees are announced, the '
             'corresponding market will immediately resolve to "No".')
AWARD_NOMINEE = (
    'This market will resolve to "Yes" if the listed film is nominated for {a}. Otherwise, this market will resolve to '
    '"No".{nn}\n\nIf, for any reason, no nominations are declared by March 14, 2027, 11:59 PM ET, this market will '
    'resolve to "No".\n\nThe primary resolution source for this market will be official information from the Example '
    "Academy; however, a consensus of credible reporting may also be used.")
AWARD_WINNER = (
    "This market will resolve according to the listed film that wins {a}.{nn}\n\nIn case of a tie for the winner, this "
    "market will resolve in favor of the nominated film whose listed title comes first in alphabetical order.\n\nIf, "
    'for any reason, no winner is declared by June 30, 2027, 11:59 PM ET, this market will resolve to "Other".\n\nThe '
    "resolution source will be the television broadcast of the awards; however, other credible reporting may be used.")
FILMS = ("Alpha", "Beta Rising", "Gamma", "Delta")


def award_list(form, films=FILMS, *, asked="Best Picture at the 9th Example Awards", a="the 9th Example Award for "
               "Best Picture", short="the Example Award for Best Picture", intro=AWARD_INTRO, replace=None, event=None,
               quote='"{}"', label=str, **kw) -> list[Market]:
    template, verb = (AWARD_NOMINEE, "be nominated for") if form == "nominee" else (AWARD_WINNER, "win")
    text = intro + template.format(a=a, nn=AWARD_NOT.format(short=short) if short else "")
    for old, new in (replace or {}).items():
        assert old in text
        text = text.replace(old, new)
    event = event or f"award-{form}"
    return [mk(f"{event}:{f}", event, f"Will {quote.format(f)} {verb} {asked}?", label(f), text,
               **{"neg_risk": form == "winner", "end": "2027-03-15T04:00:00Z", **kw}) for f in films]


def award_rels(markets, **kw):
    res = find_number_links(markets, events_of(markets), settings(**kw), now=NOW)
    return res, [r for r in res.relationships if r.verification[NUMBER].get("kind") == "award"]


def test_a_winner_is_a_nominee_unless_no_nominee_market_pays():
    ms = [*award_list("nominee"), *award_list("winner", FILMS[:3] + ("Epsilon",))]
    res, rels = award_rels(ms)
    assert res.stats["award_lists"] == 2 and res.stats["award_pairs"] == 1
    assert res.stats["by_form"] == {"award_winner_nominee": 3}  # Delta has no winner market, Epsilon no nominee market
    for r in rels:
        cid = r.verification[NUMBER]["aliases"]
        left, right = r.constraints[0].split(" -> ")
        own, rest = right.split(" or not ")
        name = cid[left].split(":")[1]
        assert cid[left] == f"award-winner:{name}" and cid[own] == f"award-nominee:{name}"
        others = {cid[a] for a in rest.strip("()").split(" or ")}
        assert others == {f"award-nominee:{f}" for f in FILMS if f != name}  # never the plain "wins -> nominated"
        assert AWARD_NOTE in r.risks and AWARD_PRACTICE_NOTE not in r.risks and len(r.markets) == 5
        assert check_relationship(r, {m.condition_id: m for m in ms}, settings(), events=events_of(ms)) == []
        # the worlds the rules allow: nominations in time (the winner is a nominee) or late (no nominee market pays)
        tree = parse_constraint(r.constraints[0])
        alias = {v: k for k, v in cid.items()}
        for winner in FILMS:
            for in_time in (True, False):
                nominated = {winner, "Beta Rising"} if in_time else set()
                world = {alias[c]: (c == f"award-winner:{winner}" if c.startswith("award-winner") else
                                    c.split(":")[1] in nominated) for c in cid.values()}
                assert evaluate(tree, world) is True


def test_a_long_nominee_list_is_linked_in_parts():
    films = tuple(f"Film {i:02d}" for i in range(30))
    res, rels = award_rels([*award_list("nominee", films), *award_list("winner", films[:2])])
    assert res.stats["by_form"] == {"award_winner_nominee": 6}  # 29 other nominee markets, 12 to a relationship
    assert all(len(r.markets) <= 14 for r in rels)
    for film in films[:2]:
        seen = [c for r in rels if r.verification[NUMBER]["entity"] == film
                for c in r.verification[NUMBER]["aliases"].values() if c.startswith("award-nominee") and film not in c]
        assert len(seen) == len(set(seen)) == 29


def test_award_names_are_matched_by_their_words():
    ms = [*award_list("nominee", ("Rosé (The Artist)", "Beta"), quote="{}", label=lambda f: f.replace(" (", " - ")[:-1]
                      if "(" in f else f),
          *award_list("winner", ("Rose (The Artist)", "Beta"), quote='"{}"')]
    assert len(award_rels(ms)[1]) == 2


@pytest.mark.parametrize("other", [
    lambda: award_list("winner", a="the 9th Example Award for Best Director"),  # another award in the rules
    lambda: award_list("winner", asked="Best Picture at the 10th Example Awards"),  # another year in the question
    lambda: award_list("winner", intro=AWARD_INTRO.replace("9th", "10th")),  # another introduction
    lambda: award_list("winner", short="the Example Award for Best Director"),  # "not nominated" for another award
    lambda: award_list("winner", replace={"In case of a tie": "A special award also counts. In case of a tie"}),
    lambda: award_list("winner", replace={"that wins": "that wins or is runner-up for"}),
    lambda: award_list("winner", clarifications="An honorary award counts."),
    lambda: award_list("winner", label=lambda f: "Other film"),  # the label is not the question's name
    lambda: award_list("nominee", event="award-nominee-2"),  # two nominee lists, no winner list
    # rule 9: a rule in the source sentence's tail, another year, a list of people against a list of films
    lambda: award_list("winner", replace={"other credible reporting may be used.": "other credible reporting may be "
                                          "used. An honorary award to the listed film also counts as a win."}),
    lambda: award_list("winner", replace={"the television broadcast of the awards": "the broadcast, and an honorary "
                                                                                    "award counts"}),
    lambda: award_list("winner", replace={"June 30, 2027": "June 30, 2028"}),
    lambda: award_list("winner", replace={"June 30, 2027": "March 1, 2027"}),  # a winner cut-off before the nominees'
    lambda: award_list("winner", replace={"listed film that wins": "listed person who wins", "nominated film whose "
                                          "listed title": "nominated person whose listed name",
                                          "If a film is not": "If a person is not"}),
    lambda: [*award_list("winner"), *award_list("winner", event="award-winner-2")],  # two winner lists
])
def test_award_lists_need_one_award_and_the_whole_templates(other):
    assert award_rels([*award_list("nominee"), *other()])[1] == []


@pytest.mark.parametrize("change", [
    {"replace": {"is nominated for": "is nominated or shortlisted for"}},
    {"replace": {"no nominations are declared by": "no shortlist is declared by"}},
    {"replace": {'Otherwise, this market will resolve to "No".': 'Otherwise, this market will resolve to "No". A '
                                                                 'nomination withdrawn later resolves to "No".'}},
    {"intro": AWARD_INTRO + "This market may resolve early. "},
])
def test_a_changed_nominee_text_is_not_the_template(change):
    assert award_rels([*award_list("nominee", **change), *award_list("winner")])[1] == []


@pytest.mark.parametrize("both", [
    {"intro": AWARD_INTRO + "Only films named in the first round of nominations count as nominated. "},
    {"intro": AWARD_INTRO + "An honorary award counts as a win. "},
    {"intro": AWARD_INTRO + "Nominations for this category are announced separately on April 1, 2027. "},
    {"intro": "This contract pays Yes only if the film is nominated in the first round. "},
    {"intro": ""},  # nothing says which ceremony
    # the "not nominated" clause names another award whose words lie inside this one's
    {"asked": "Best Supporting Actor at the 9th Example Awards", "a": "the 9th Example Award for Best Supporting Actor",
     "short": "the Example Award for Best Actor"},
    {"a": "the 9th Example Award for Best Motion Picture Drama", "short": "the Example Award for Best Picture"},
])
def test_award_texts_changed_alike_are_not_read(both):
    assert award_rels([*award_list("nominee", **both), *award_list("winner", **both)])[1] == []


def test_a_winner_text_without_the_nomination_clause_is_linked_with_a_note():
    rels = award_rels([*award_list("nominee", short=None), *award_list("winner", short=None)])[1]
    assert len(rels) == 4 and all(AWARD_PRACTICE_NOTE in r.risks for r in rels)
    tail = {"a": "Best Picture at the 9th Example Awards", "short": "Best Picture"}  # the clause without the tail
    assert len(award_rels([*award_list("nominee", **tail), *award_list("winner", **tail)])[1]) == 4


# ---------------------------------------------------------------------------- counts over nested windows

COUNT_FIRST = "This market will resolve according to the number of times {name} (@{handle}), posts on X {window}."
COUNT_REST = (
    "For the purposes of this market, only main feed posts, quote posts and reposts will count.\n\nReplies will NOT "
    "count towards the total - however, replies on the main feed such as https://x.com/{handle}/status/1786073478711 "
    "will be counted by the tracker.\n\nDeleted posts will count as long as they remain available long enough to be "
    "captured by the tracker (~5 minutes).\n\nCommunity reposts which are not counted by the tracker not count toward "
    "the total.\n\nThe resolution source for this market is the 'Post Counter' figure for posts found at "
    "https://xtracker.polymarket.com. Individual posts can be viewed by clicking \"Export Data\". If the tracker does "
    "not update correctly in accordance with the rules, X itself may be used as a secondary resolution source.")
COUNT_MONTH_DAYS = {"October": 31, "November": 30, "December": 31, "January": 31}


def count_list(days, edges, *, who="Ann Acme", name=None, handle="acme", noun="tweets", months=("November", "November"),
               year=2026, event=None, text=None, change=None, asked=None, **kw) -> list[Market]:
    """A post-count event over the window noon ET of ``days[0]`` to noon ET of ``days[1]`` (None:
    the whole first month): brackets 0 to edges[0]-1, ..., "edges[-1]+". ``asked``: the window the
    questions name, when it is not the one of the rules."""
    m1, m2 = months
    if days is None:
        window, when, end = f"during the month of {m1} {year}", f"in {m1} {year}", None
        nxt = {"November": (year, 12), "December": (year + 1, 1)}[m1]
        end = f"{nxt[0]}-{nxt[1]:02d}-01T05:00:00Z"
        event = event or f"{handle}-{m1}"
    else:
        window = f"from {m1} {days[0]} 12:00 PM ET to {m2} {days[1]}, {year} 12:00 PM ET"
        when = f"from {m1} {days[0]} to {m2} {days[1]}, {year}"
        number = {"October": 10, "November": 11, "December": 12, "January": 1}[m2]
        end = f"{year}-{number:02d}-{days[1]:02d}T17:00:00Z"  # noon ET in winter
        event = event or f"{handle}-{m1}{days[0]}-{m2}{days[1]}"
    if text is None:
        text = COUNT_FIRST.format(name=name or who, handle=handle, window=window) + "\n\n" + COUNT_REST.format(handle=handle)
    for old, new in (change or {}).items():
        assert old in text, old
        text = text.replace(old, new)
    q = f"Will {who} post {{}} {noun} {asked or when}?"
    kw = {"end": end, "resolution_source": f"https://x.com/{handle}", **kw}
    out = [mk(f"{event}:0to{edges[0] - 1}", event, q.format(f"0-{edges[0] - 1}"), f"<{edges[0]}", text, **kw)]
    for lo, hi in zip(edges, edges[1:], strict=False):
        out.append(mk(f"{event}:{lo}to{hi - 1}", event, q.format(f"{lo}-{hi - 1}"), f"{lo}-{hi - 1}", text, **kw))
    out.append(mk(f"{event}:ge{edges[-1]}", event, q.format(f"{edges[-1]}+"), f"{edges[-1]}+", text, **kw))
    return out


def count_rels(markets, events=None, now=NOW, **kw):
    res = find_number_links(markets, events or day_events(markets), settings(**kw), now=now)
    return res, [r for r in res.relationships if r.verification[NUMBER].get("kind") == "count_windows"]


def _count_range(m: Market) -> tuple[float, float]:
    tag = m.condition_id.split(":")[1]
    if tag.startswith("ge"):
        return int(tag[2:]), float("inf")
    lo, hi = tag.split("to")
    return int(lo), int(hi)


def _count_check(outer, inner, rels, top=130):
    """Every constraint holds in every world "inner count <= outer count", and every pair that
    order forbids is together in some exclusion."""
    rng = {m.condition_id: _count_range(m) for m in (*outer, *inner)}
    is_outer = {m.condition_id for m in outer}
    for n_in in range(0, top, 3):
        for n_out in range(n_in, top, 3):
            for rel in rels:
                world = {rm.alias: rng[rm.condition_id][0] <= (n_out if rm.condition_id in is_outer else n_in)
                         <= rng[rm.condition_id][1] for rm in rel.markets}
                assert all(evaluate(parse_constraint(c), world) is True for c in rel.constraints), (n_in, n_out)
    together = {frozenset((a.condition_id, b.condition_id)) for rel in rels
                if rel.verification[NUMBER]["form"] == "exclusion" for a in rel.markets for b in rel.markets}
    for a in outer:
        for b in inner:
            assert (rng[a.condition_id][1] < rng[b.condition_id][0]) == (
                frozenset((a.condition_id, b.condition_id)) in together), (a.condition_id, b.condition_id)


def test_post_counts_over_a_window_inside_another_are_linked_cut_by_cut():
    outer, inner = count_list((13, 20), [20, 40, 60, 80]), count_list((16, 18), [30, 50, 70])
    res, rels = count_rels([*outer, *inner])
    assert res.stats["count_lists"] == 2 and res.stats["count_pairs"] == 1
    assert res.stats["by_form"] == {"count_exclusion": 3, "count_top": 3, "count_bottom": 3}
    o, i = "acme-November13-November20", "acme-November16-November18"
    assert {f"at_most_one({o}:0to19, {i}:30to49, {i}:50to69, {i}:ge70)",
            f"at_most_one({o}:0to19, {o}:20to39, {i}:50to69, {i}:ge70)",
            f"at_most_one({o}:0to19, {o}:20to39, {o}:40to59, {i}:ge70)",
            f"{i}:ge70 -> ({o}:60to79 or {o}:ge80)", f"{o}:0to19 -> {i}:0to29"} <= constraints(res)
    _count_check(outer, inner, rels)
    rel = rels[0]
    assert rel.source == SOURCE and rel.kind == RelationshipKind.CROSS_EVENT and COUNT_READ_NOTE in rel.risks
    assert COUNT_MONTH_NOTE not in rel.risks and "Ann Acme (@acme)" in rel.reasoning
    by_cid = {m.condition_id: m for m in (*outer, *inner)}
    assert all(check_relationship(r, by_cid, settings(), events=events_of([*outer, *inner])) == [] for r in rels)
    # windows that share a start or an end, the "between ... and ..." wording, a window across the new year
    for a, b in (((13, 20), (13, 17)), ((13, 20), (18, 20))):
        assert count_rels([*count_list(a, [20, 40, 60]), *count_list(b, [30, 50])])[1]
    other = {"from November": "between November", " 12:00 PM ET to": ", 12:00 PM ET and", ", 2026 12:00": ", 2026, 12:00"}
    assert count_rels([*count_list((13, 20), [20, 40, 60], change=other), *count_list((16, 18), [30, 50], change=other)])[1]
    year = dict(months=("December", "January"), year=2027)
    outer, inner = count_list((27, 3), [20, 40, 60], **year), count_list((29, 2), [30, 50], **year)
    _count_check(outer, inner, count_rels([*outer, *inner])[1])
    assert count_rels([*outer, *inner])[1]


def test_a_window_inside_a_month_is_linked_with_a_note():
    month = count_list(None, [20, 40, 60, 80])
    for days, months, linked in (((16, 18), ("November", "November"), True), ((1, 3), ("November", "November"), True),
                                 ((28, 30), ("November", "November"), True), ((30, 1), ("November", "December"), False),
                                 ((30, 2), ("October", "November"), False)):
        inner = count_list(days, [30, 50, 70], months=months)
        rels = count_rels([*month, *inner], now=datetime(2026, 10, 20, tzinfo=UTC))[1]
        assert bool(rels) == linked, days
        if linked:
            assert all(COUNT_MONTH_NOTE in r.risks for r in rels)
            _count_check(month, inner, rels)
    # two months, or a month inside a longer window: nothing
    assert count_rels([*month, *count_list(None, [30, 50], event="again")])[1] == []


@pytest.mark.parametrize("change", [
    dict(handle="other"), dict(who="Ann", name="Ann Acme"), dict(noun="posts"),
    dict(resolution_source="https://example.com/other"), dict(clarifications=({"text": "x"},)),
    dict(end="2026-11-18T18:00:00Z"), dict(asked="from November 15 to November 18, 2026"),
    dict(change={"quote posts and reposts": "quote posts"}),
    dict(change={"Community reposts which are not counted by the tracker not count toward the total.\n\n": ""}),
    dict(change={"(~5 minutes).": "(~5 minutes). Posts made before the market opened do not count."}),
    dict(change={"posts on X from": "posts or replies on X from"}),
    dict(change={"X itself may be used": "the account's own archive may be used"}),
    dict(change={"12:00 PM ET to": "12:00 AM ET to"}),
    dict(change={"/acme/status": "/other/status"}),
])
def test_a_count_pair_off_the_pattern_is_not_linked(change):
    assert count_rels([*count_list((13, 20), [20, 40, 60, 80]), *count_list((16, 18), [30, 50, 70], **change)])[1] == []


def test_count_lists_that_are_not_read_or_not_nested():
    outer, inner = count_list((13, 20), [20, 40, 60, 80]), count_list((16, 18), [30, 50, 70])
    assert count_rels([*outer, *inner])[1]
    # windows that only overlap, the same window twice, an augmented event, a label that disagrees, overlapping
    # brackets, another question, an event outside negRisk, a name the rules do not give
    assert count_rels([*outer, *count_list((17, 24), [30, 50, 70])])[1] == []
    assert count_rels([*outer, *count_list((13, 20), [30, 50, 70], event="again")])[1] == []
    assert count_rels([*outer, *inner], day_events([*outer, *inner], neg_risk_augmented=True))[1] == []
    assert count_rels([*outer, replace(inner[1], group_item_title="30-59"), inner[0], *inner[2:]])[1] == []
    assert count_rels([*outer, *inner, replace(inner[1], condition_id="twin")])[1] == []
    assert count_rels([*outer, replace(inner[0], question=inner[0].question.replace("post ", "write ")), *inner[1:]])[1] == []
    assert count_rels([*outer, *(replace(m, neg_risk=False) for m in inner)])[1] == []
    assert count_rels([*count_list((13, 20), [20, 40], who="Bob", name="Ann Acme"),
                       *count_list((16, 18), [30, 50], who="Bob", name="Ann Acme")])[1] == []
    # Truth Social posts are their own template: read against each other, never against X
    truth = {"posts on X": "posts on Truth Social", "X itself": "Truth Social itself"}
    a = count_list((13, 20), [20, 40, 60], noun="Truth Social posts", change=truth)
    b = count_list((16, 18), [30, 50], noun="Truth Social posts", change=truth)
    assert count_rels([*a, *b])[1] and count_rels([*outer, *b])[1] == []
    assert count_rels([*count_list((13, 20), [20, 40, 60], noun="Truth Social posts"), *b])[1] == []


def test_count_members_that_are_not_candidates_and_cuts_too_large():
    outer, inner = count_list((13, 20), [20, 40, 60, 80]), count_list((16, 18), [30, 50, 70])
    res, rels = count_rels([*outer, *inner[:-1], replace(inner[-1], active=False)])
    assert rels and all(inner[-1].condition_id not in {rm.condition_id for rm in r.markets} for r in rels)
    # a window that is over: its markets are no candidates, nothing is linked
    assert count_rels([*outer, *count_list((14, 15), [30, 50, 70])])[1] == []
    # a market of the outer event that nobody read: no "top" link
    ev = day_events([*outer, *inner])
    hid = {k: (replace(v, market_condition_ids=(*v.market_condition_ids, "hidden")) if "13" in k else v)
           for k, v in ev.items()}
    res, _ = count_rels([*outer, *inner], hid)
    assert "count_top" not in res.stats["by_form"] and res.stats["by_form"]["count_bottom"] == 3
    # a cut too large to write is written in parts that still hold every forbidden pair
    outer, inner = count_list((13, 20), list(range(10, 200, 10))), count_list((16, 18), list(range(15, 200, 10)))
    for size in (4, 6, 14):
        res, rels = count_rels([*outer, *inner], max_ladder_size=size)
        assert all(len(r.markets) <= size for r in rels)
        _count_check(outer, inner, rels, top=220)


# ---------------------------------------------------------------------------- stages of one playoffs

STAGE_REACH = (
    "This market will resolve “Yes” if the listed team reaches the {stage} of the {y} {po}. \n\nIf at any point it "
    "becomes impossible for the listed team to advance to the {stage} of the {y} {po} (e.g. they are mathematically "
    "eliminated), the associated market will resolve to \"No\".\n\nIf the {y} {po} are cancelled, postponed after "
    "{cut}, 11:59 PM ET or the {stage} matchups have not been declared within that timeframe, this market will "
    "resolve to “No”.\n\nThe resolution source for this market will be official information from the {lg} "
    "(https://www.{site}.com/); however, a consensus of credible reporting may also be used.")
STAGE_WIN = (
    "This market will resolve according to the team that wins the {c} Conference Finals for the {y} {po}.\n\nIf at "
    "any point it becomes impossible for a listed team to win the {y} {c} Conference Finals per the rules of {lg} "
    "(e.g., they are eliminated in the playoffs), the corresponding market will resolve to “No”.\n\nIf the {y} {lg} "
    "season is cancelled, postponed after {cut}, 11:59 PM ET, or there is otherwise no winner declared within that "
    "timeframe, this market will resolve to “Other”.\n\nThe primary resolution source will be official information "
    "from {lg}; however, a consensus of credible reporting may also be used.")
STAGE_CHAMPION = (
    "This market will resolve to \"Yes\" if the listed team is determined as the champion of the {lg} for the "
    "{season} season. Otherwise, it will resolve to \"No\".\n\nIf at any point it becomes impossible for a listed team "
    "to be named as the champion of {lg} for the {season} season per the rules of {lg} (e.g., participant is "
    "eliminated), the corresponding market will resolve to \"No\".\n\nIf multiple teams are declared winners, this "
    "market will resolve in favor of the team whose listed name comes first alphabetically.\n\nIf this event is "
    "cancelled, postponed after {cut}, 11:59 PM ET, or a champion has not been declared within this timeframe, this "
    "market will resolve to \"Other\".\n\nThe resolution source will be official information from the {lg}: however a "
    "consensus of credible reporting may also be used.")
TEAMS = ("Phoenix Suns", "Denver Nuggets", "Utah Jazz")


def stage_list(kind, teams=TEAMS, *, c="Western", stage=None, po="NBA Playoffs", lg="NBA", y=2027,
               cut="June 30, 2027", event=None, change=None, text=None, **kw) -> list[Market]:
    """One stage event: ``kind`` "semis" / "finals" (the teams that reach them), "conference" (the
    conference champion) or "champion"."""
    fill = dict(c=c, po=po, lg=lg, y=y, cut=cut, site=lg.lower(), season=f"{y - 1}-{y % 100:02d}")
    if kind in ("semis", "finals"):
        stage = stage or f"{c} Conference {'Semifinals' if kind == 'semis' else 'Finals'}"
        text = text or STAGE_REACH.format(stage=stage, **fill)
        q = f"Will {{}} advance to the {stage} in the {y} {po}?"
    elif kind == "conference":
        text = text or STAGE_WIN.format(**fill)
        q = f"Will the {{}} be the {y} {lg} {c} Conference Champion?"
    else:
        text = text or STAGE_CHAMPION.format(**fill)
        q = f"Will {{}} win the {y} {lg} Finals?"
    for old, new in (change or {}).items():
        assert old in text, old
        text = text.replace(old, new)
    event = event or f"{kind}-{c}" if kind != "champion" else event or "champion"
    return [mk(f"{event}:{t.split()[-1]}", event, q.format(t), t, text, **{"neg_risk": kind in ("conference", "champion"), **kw})
            for t in teams]


def stage_rels(markets, events=None, **kw):
    res = find_number_links(markets, events or events_of(markets), settings(**kw), now=NOW)
    return res, [r for r in res.relationships if r.verification[NUMBER].get("kind") == "stages"]


def test_the_stages_of_one_playoffs_are_linked_team_by_team():
    ms = [*stage_list("semis"), *stage_list("finals"), *stage_list("conference"), *stage_list("champion")]
    res, rels = stage_rels(ms)
    assert res.stats["stage_lists"] == 4 and res.stats["stage_pairs"] == 6 and res.stats["by_form"] == {
        "stage_implication": 18}
    order = ["semis-Western", "finals-Western", "conference-Western", "champion"]
    assert constraints(res) == {f"{later}:{t} -> {earlier}:{t}" for t in ("Suns", "Nuggets", "Jazz")
                                for i, earlier in enumerate(order) for later in order[i + 1:]}
    rel = rels[0]
    assert rel.source == SOURCE and rel.kind == RelationshipKind.CROSS_EVENT and len(rel.markets) == 2
    assert {STAGE_READ_NOTE, STAGE_FORMAT_NOTE, STAGE_TEAM_NOTE} <= set(rel.risks) and "June 30, 2027" in rel.reasoning
    by_cid = {m.condition_id: m for m in ms}
    assert all(check_relationship(r, by_cid, settings(), events=events_of(ms)) == [] for r in rels)
    # every way a season can go for a team: out before the semifinals, ..., champion
    for reached in range(len(order) + 1):
        for rel in rels:
            world = {rm.alias: order.index(rm.condition_id.split(":")[0]) < reached for rm in rel.markets}
            assert all(evaluate(parse_constraint(c), world) is True for c in rel.constraints)


def test_stage_lists_of_two_conferences_meet_only_in_the_champion():
    east = ("Boston Celtics", "Miami Heat")
    ms = [*stage_list("semis"), *stage_list("finals", east, c="Eastern"), *stage_list("conference", east, c="Eastern"),
          *stage_list("champion", (*TEAMS, *east))]
    res, _ = stage_rels(ms)
    assert constraints(res) == {
        *(f"champion:{t} -> semis-Western:{t}" for t in ("Suns", "Nuggets", "Jazz")),
        *(f"champion:{t} -> {e}-Eastern:{t}" for t in ("Celtics", "Heat") for e in ("finals", "conference")),
        *(f"conference-Eastern:{t} -> finals-Eastern:{t}" for t in ("Celtics", "Heat"))}
    # a list that names a team of the other conference is not the list its text describes: not read at all
    wrong = [*stage_list("finals"), *stage_list("finals", ("Phoenix Suns", "Miami Heat"), c="Eastern"),
             *stage_list("champion", (*TEAMS, "Miami Heat"))]
    assert constraints(stage_rels(wrong)[0]) == {f"champion:{t} -> finals-Western:{t}" for t in ("Suns", "Nuggets", "Jazz")}
    assert stage_rels([*stage_list("finals", (*TEAMS, "Miami Heat")), *stage_list("champion", (*TEAMS, "Miami Heat"))])[1] == []
    # a team the league's list does not have is in no link (a new name, a label that is only part of one)
    ms = [*stage_list("finals", ("Phoenix Suns", "Utah Jazz")), *stage_list("champion", (*TEAMS, "Seattle Sonics"))]
    assert constraints(stage_rels(ms)[0]) == {f"champion:{t} -> finals-Western:{t}" for t in ("Suns", "Jazz")}
    knicks = stage_list("champion", ("New York Knicks", "Boston Celtics"))
    nets = stage_list("finals", ("Brooklyn Nets", "Boston Celtics"), c="Eastern")
    part = [replace(knicks[0], group_item_title="New York"), knicks[1],
            replace(nets[0], group_item_title="New York", question=nets[0].question.replace("Brooklyn", "New York")), nets[1]]
    assert stage_rels(part)[1] == []


def test_other_playoffs_and_cut_offs():
    nhl = dict(teams=("Dallas Stars", "Seattle Kraken", "Winnipeg Jets"), po="Stanley Cup Playoffs", lg="NHL")
    ms = [*stage_list("semis", stage="Second Round", event="second", **nhl), *stage_list("finals", **nhl),
          *stage_list("conference", **nhl), *stage_list("champion", **nhl)]
    assert stage_rels(ms)[0].stats["by_form"] == {"stage_implication": 18}
    afc = ("Buffalo Bills", "Denver Broncos", "New York Jets")
    nfl = dict(teams=afc, po="NFL Playoffs", lg="NFL", cut="February 28, 2027")
    title = ("This market will resolve according to the team that wins the 2027 NFL league championship. \n\nIf at "
             "any point it becomes impossible for a listed team to win the 2027 NFL league championship per the rules "
             "of the NFL (e.g., they are eliminated in the playoffs), the corresponding market will resolve to “No”."
             "\n\nIf the 2027 NFL league championship game is cancelled, postponed after March 31, 2027 ET, or there "
             "is otherwise no winner declared within that timeframe, this market will resolve to “Other”.\n\nThe "
             "primary resolution source will be official information from NFL (https://www.nfl.com/); however, a "
             "consensus of credible reporting may also be used.")
    conf = title.replace("2027 NFL league championship game", "2027 NFL AFC championship game").replace(
        "wins the 2027 NFL league championship", "wins the 2027 AFC championship game").replace(
        "win the 2027 NFL league championship", "win the 2027 NFL AFC championship")
    ms = [*stage_list("semis", stage="Divisional Round", event="divisional", **nfl),
          *stage_list("finals", stage="AFC Championship Game", event="afc-game", **nfl),
          *stage_list("conference", afc, text=conf, event="afc", lg="NFL"),
          *stage_list("champion", afc, text=title, lg="NFL")]
    res, _ = stage_rels(ms)
    # the title and conference lists run to March 31, the stage markets only to February 28: no link onto those
    assert constraints(res) == {*(f"afc-game:{t} -> divisional:{t}" for t in ("Bills", "Broncos", "Jets")),
                                *(f"champion:{t} -> afc:{t}" for t in ("Bills", "Broncos", "Jets"))}
    # a text that names its playoffs by another year than the one its cut-off lies in is not read
    late = [*stage_list("semis", stage="Divisional Round", event="divisional", **{**nfl, "cut": "February 28, 2028"}),
            *stage_list("finals", stage="AFC Championship Game", event="afc-game", **nfl)]
    assert stage_rels(late)[1] == []
    wnba = dict(po="WNBA Playoffs", lg="WNBA", cut="November 14, 2027")
    final = ("This market will resolve according to the team that wins the 2027 WNBA Finals.\n\nIf at any point it "
             "becomes impossible for a listed team to win the 2027 WNBA Finals per the rules of the WNBA (e.g., they "
             "are eliminated in the playoffs), the corresponding market will resolve to \"No\".\n\nIf the 2027 WNBA "
             "season is cancelled, postponed after November 14, 2027, 11:59 PM ET or there is otherwise no winner "
             "declared within that timeframe, this market will resolve to \"Other\".\n\nThe primary resolution source "
             "will be official information from the WNBA (https://www.wnba.com/); however, a consensus of credible "
             "reporting may also be used.")
    ms = [*stage_list("finals", stage="Finals", event="reach", **wnba), *stage_list("champion", text=final, lg="WNBA")]
    assert constraints(stage_rels(ms)[0]) == {f"champion:{t} -> reach:{t}" for t in ("Suns", "Nuggets", "Jazz")}
    # a later stage with a later cut-off than the earlier one: nothing
    assert stage_rels([*stage_list("semis", cut="June 15, 2027"), *stage_list("finals")])[1] == []
    assert stage_rels([*stage_list("semis", cut="July 15, 2027"), *stage_list("finals")])[1]


@pytest.mark.parametrize("change", [
    dict(y=2028), dict(po="Stanley Cup Playoffs", lg="NHL"), dict(lg="NHL"), dict(clarifications=({"text": "x"},)),
    dict(stage="Western Conference First Round"), dict(stage="Western Conference Play-In"),
    dict(change={"reaches the": "reaches or is awarded a place in the"}),
    dict(change={"this market will resolve to “No”.": "this market will resolve to “No”. If no regular-season game "
                                                      "has been played by March 1, 2027, it will resolve to 50-50."}),
    dict(change={"(https://www.nba.com/)": "(https://www.example.com/)"}),
    dict(change={"postponed after": "postponed until after the lockout ends or after"}),
    dict(change={"the listed team reaches": "the listed team or its affiliate reaches"}),
])
def test_a_stage_list_off_the_template_is_not_linked(change):
    assert stage_rels([*stage_list("semis", **change), *stage_list("finals")])[1] == []


def test_stage_members_that_are_left_out():
    semis, finals = stage_list("semis"), stage_list("finals")
    assert len(stage_rels([*semis, *finals])[1]) == 3
    # not a candidate, "Other", a placeholder, a question about another team, one team twice, another event text
    assert len(stage_rels([replace(semis[0], active=False), *semis[1:], *finals])[1]) == 2
    assert len(stage_rels([replace(semis[0], group_item_title="Other", is_other=True), *semis[1:], *finals])[1]) == 2
    assert len(stage_rels([replace(semis[0], group_item_title="Team E", is_placeholder=True), *semis[1:], *finals])[1]) == 2
    assert stage_rels([replace(semis[0], question=semis[1].question), *semis[1:], *finals])[1] == []
    assert stage_rels([replace(semis[0], group_item_title="Utah Jazz", question=semis[2].question), *semis[1:],
                       *finals])[1] == []
    ev = events_of([*semis, *finals])
    ev["semis-Western"] = replace(ev["semis-Western"], description="Teams relegated after a forfeit count as reaching.")
    assert stage_rels([*semis, *finals], ev)[1] == []
    assert stage_rels([*semis, *(replace(m, end_date="2026-11-01T00:00:00Z") for m in finals)])[1] == []


# ---------------------------------------------------------------------------- places of one arena.ai table

ARENA_END = (
    'Note: Models marked "AutoEval" at the applicable check time will not be considered, regardless of whether they '
    "display a rank or score.\n\n{order}If two or more models are tied on rank, they will be ordered by their Arena "
    "score, including any underlying, unrounded, granular values reflected in the data below the leaderboard. If a "
    "tie still remains, alphabetical order of {names} names as listed in this market group will be used as a final "
    'tiebreaker (e.g., if the two models are tied by exact arena score, "Google" would be ranked ahead of '
    '"SpaceXAI"). This market will resolve based on the company that occupies {place} place under this ranking.\n\n'
    "The resolution source for this market is the arena.ai Text Arena ({board}). If this resolution source is "
    "unavailable at check time, this market will remain open until the leaderboard comes back online and will resolve "
    'based on the first check after it becomes available. If it becomes permanently unavailable, this market will '
    'resolve to "Other".')
ARENA_MODELS = (
    "This market will resolve according to the company which owns the model which has the highest arena rank based on "
    'the arena.ai Text Arena ({board}){on} when the table under the "Leaderboard" tab is checked on {day}, 12:00 PM '
    'ET.\n\nResults from the "Rank" column under the "Text Arena | {board}" Leaderboard tab at {url} with style '
    'control {sc} and filtered for "Models" will be used to resolve this market.\n\n' + ARENA_END)
ARENA_LABS = (
    "This market will resolve according to the {place}-highest ranked Company based on the arena.ai Text Arena "
    '({board}){on} when the table under the "Leaderboard" tab filtered for "Labs" is checked on {day}, 12:00 PM ET.'
    '\n\nResults from the "Lab Rank" column under the "Text Arena | {board}" Leaderboard tab at {url}?rankBy=labs '
    'with style control {sc} and filtered for "Labs" will be used to resolve this market.\n\n' + ARENA_END)
LABS = ("Anthropic", "Google", "Z.ai")


def arena_list(place, labs=LABS, *, board="Overall", style=False, day="November 30, 2026", end="2026-12-01T04:59:00Z",
               when="at the end of November 2026", event=None, change=None, **kw) -> list[Market]:
    """One arena event: ``place`` 1 (the company with the best model), 2 or 3 (a place by Lab Rank)."""
    url = f"https://arena.ai/leaderboard/text/{board.lower()}{'' if style else '-no-style-control'}"
    fill = dict(board=board, day=day, url=url, on=" (Style Control On)" if style else "",
                sc="on (Adjustments: Style Control)" if style else "off (Adjustments: None)")
    if place == 1:
        text = ARENA_MODELS.format(order="Models will be ordered primarily by their leaderboard rank at the market's "
                                   "check time. ", names="company", place="first", **fill)
        q = f"Will {{}} have the best AI model {when}?"
    else:
        word = {2: "second", 3: "third"}[place]
        text = ARENA_LABS.format(
            order="AI companies will be ordered primarily by their Lab Rank at the market's check time. If the results "
            "based on the lab ranking are ambiguous or unavailable, the relevant AI companies will be ordered "
            "according to their highest-ranking AI model in the leaderboard's \"Models\" view. ",
            names="AI lab/company", place=word, **fill)
        q = f"Will {{}} be the {word}-best AI lab {when}?"
    for old, new in (change or {}).items():
        assert old in text, old
        text = text.replace(old, new)
    event = event or f"arena{place}"
    return [mk(f"{event}:{lab}", event, q.format(lab), lab, text,
               **{"end": end, "resolution_source": url + ("" if place == 1 else "?rankBy=labs"), **kw}) for lab in labs]


def arena_rels(markets, **kw):
    res = find_number_links(markets, events_of(markets, neg_risk_augmented=True), settings(**kw), now=NOW)
    return res, [r for r in res.relationships if r.verification[NUMBER].get("kind") == "arena"]


def test_the_company_with_the_best_model_is_not_the_second_or_third_lab():
    ms = [*arena_list(1), *arena_list(2), *arena_list(3),
          mk("arena2:other", "arena2", "Will any other AI lab/company be the second-best AI lab at the end of November "
             "2026?", "Other", arena_list(2)[0].description, end="2026-12-01T04:59:00Z", is_other=True,
             resolution_source=arena_list(2)[0].resolution_source)]
    res, rels = arena_rels(ms)
    assert res.stats["arena_lists"] == 3 and res.stats["arena_pairs"] == 2 and res.stats["by_form"]["arena_exclusion"] == 6
    assert {c for c in constraints(res) if "arena1" in c} == {
        f"at_most_one(arena1:{lab}, arena{k}:{lab})" for lab in LABS for k in (2, 3)}
    rel = rels[0]
    assert rel.source == SOURCE and rel.kind == RelationshipKind.CROSS_EVENT and len(rel.markets) == 2
    assert {ARENA_READ_NOTE, ARENA_LAB_NOTE} <= set(rel.risks)
    # all four pages (Overall and Math, with and without style control) were checked by hand
    math = [*arena_list(1, board="Math", event="m1"), *arena_list(2, board="Math", event="m2")]
    math_rels = arena_rels(math)[1]
    assert len(math_rels) == len(LABS)
    assert not any(ARENA_UNCHECKED_NOTE in r.risks for r in [*rels, *math_rels])
    by_cid = {m.condition_id: m for m in ms}
    assert all(check_relationship(r, by_cid, settings(), events=events_of(ms, neg_risk_augmented=True)) == []
               for r in rels)
    # the second and third lab are two places of one ranking: the place rule links them, not this one
    assert "at_most_one(arena2:Google, arena3:Google)" in constraints(res)


def test_arena_lists_of_another_setting_month_or_board_stay_apart():
    first = arena_list(1)
    # the same table with style control on, the Math board, the next month, a mid-month check: other tables
    for other in (arena_list(2, style=True), arena_list(2, board="Math"),
                  arena_list(2, day="December 31, 2026", end="2027-01-01T04:59:00Z", when="at the end of December 2026"),
                  arena_list(2, day="November 23, 2026", end="2026-11-24T04:59:00Z", when="on November 23, 2026")):
        res, rels = arena_rels([*first, *other])
        assert res.stats["arena_lists"] == 2 and rels == []
    # and each of them is linked to its own first place
    res, rels = arena_rels([*arena_list(1, style=True), *arena_list(3, style=True)])
    assert len(rels) == 3 and "style control on" in rels[0].title
    res, rels = arena_rels([*arena_list(1, day="December 15, 2026", end="2026-12-16T04:59:00Z", when="on December 15, 2026"),
                            *arena_list(2, day="December 15, 2026", end="2026-12-16T04:59:00Z", when="on December 15, 2026")])
    assert len(rels) == 3


@pytest.mark.parametrize("change", [
    {"filtered for \"Labs\" is checked": "filtered for \"Labs\" is first checked"},  # a word outside the template
    {"12:00 PM ET": "6:00 PM ET"},  # another check time
    {"?rankBy=labs": "?rankBy=models"},  # another page
    {"will resolve to \"Other\".": "will resolve to \"Other\". Open-weight models only."},  # another definition
    {"their Lab Rank at the market's check time. If the results based on the lab ranking are ambiguous or unavailable, "
     "the relevant AI companies will be ordered according to their highest-ranking AI model in the leaderboard's "
     "\"Models\" view. ": "their Lab Rank at the market's check time. "},  # no fallback to the Models view
])
def test_an_arena_text_that_is_not_the_template_is_left_alone(change):
    res, rels = arena_rels([*arena_list(1), *arena_list(2, change=change)])
    assert res.stats["arena_lists"] == 1 and rels == []


def test_an_arena_list_must_be_the_one_its_text_describes():
    first = arena_list(1)
    for bad in (arena_list(2, end="2026-12-05T04:59:00Z"),  # ends days after the check
                arena_list(2, when="at the end of December 2026"),  # the question asks about another month
                arena_list(2, resolution_source="https://arena.ai/leaderboard/text/math?rankBy=labs"),  # another page
                arena_list(2, clarifications=[{"text": "x"}]),
                [replace(m, question=m.question.replace("second-best", "best")) for m in arena_list(2)],
                arena_list(2, neg_risk=False)):
        res, rels = arena_rels([*first, *bad])
        assert rels == [], bad[0]
    # placeholders ("Company A") and companies listed in one event only are in no link
    res, rels = arena_rels([*first, *arena_list(2, labs=("Google", "Meta")),
                            mk("arena2:A", "arena2", "Will Company A be the second-best AI lab at the end of November "
                               "2026?", "Company A", arena_list(2)[0].description, end="2026-12-01T04:59:00Z",
                               is_placeholder=True, resolution_source=arena_list(2)[0].resolution_source)])
    assert [r.title.split(",")[0] for r in rels] == ["Google"]


# ---------------------------------------------------------------------------- one UEFA club competition

COMP_CHAMPION = (
    "This market will resolve according to the team that wins the {season} UEFA {c} League Championship.\n\nIf at "
    "any point it becomes impossible for a listed team to win the {season} UEFA {c} League Championship per the rules "
    "of UEFA {c} League (e.g., they are eliminated in the playoffs), the corresponding market will resolve to "
    "\"No\".\n\nIf the {season} UEFA {c} League season is cancelled, postponed after {cut}, 11:59 PM ET or there is "
    "otherwise no winner declared within that timeframe, this market will resolve to \"Other\".\n\nThe primary "
    "resolution source will be official information from UEFA {c} League; however, a consensus of credible reporting "
    "may also be used.")
COMP_NATION = (
    "This market will resolve according to the home nation of the {y} UEFA {c} League winner.\n\nIf at any point it "
    "becomes impossible for any club from the listed country to win the {y} UEFA {c} League (e.g. they are all "
    "eliminated), the associated market will resolve to \"No\".\n\nIf the {y} UEFA {c} League is cancelled, "
    "postponed after {cut}, 11:59 PM ET, or the {y} UEFA {c} League champion has not been declared within that "
    "timeframe, this market will resolve to \"Other\".\n\nThe resolution source for this market will be official "
    "information from UEFA; however, a consensus of credible reporting may also be used.")
COMP_LAST = (
    "This market will resolve according to the team that finishes last in the league phase of the {season} UEFA {c} "
    "League.\n\nIf at any point it becomes impossible for the listed club to finish last in the league phase, the "
    "associated market will resolve to \"No\".\n\nIf two or more clubs are level on points, the ranking will be "
    "determined according to UEFA's official tie-breaker criteria as published for the competition.\n\nIf the "
    "{season} UEFA {c} League league phase is canceled or not completed by {cut}, 11:59 PM ET, this market will "
    "resolve to \"Other\".\n\nThe primary resolution source will be official information from UEFA. A consensus "
    "of credible reporting may also be used.")
COMP_CLUBS = ("Arsenal", "Real Madrid", "Club Brugge")  # England, Spain, Belgium


def comp_list(role, names=None, *, c="Champions", y=2027, cut=None, event=None, change=None, **kw) -> list[Market]:
    """One event of a UEFA competition: ``role`` "champion", "nation" or "last"."""
    season = f"{y - 1}-{y % 100:02d}"
    if role == "champion":
        text, q = COMP_CHAMPION.format(season=season, c=c, cut=cut or f"June 19, {y}"), f"Will {{}} win the {season} UEFA {c} League Championship?"
    elif role == "nation":
        text, q = COMP_NATION.format(y=y, c=c, cut=cut or f"June 30, {y}"), f"Will the {y} UEFA {c} League winner come from {{}}?"
    else:
        text, q = COMP_LAST.format(season=season, c=c, cut=cut or f"February 28, {y}"), "Will {} finish last in UCL league phase?"
    for old, new in (change or {}).items():
        assert old in text, old
        text = text.replace(old, new)
    event = event or role
    names = names or (("England", "Spain") if role == "nation" else COMP_CLUBS)
    return [mk(f"{event}:{n}", event, q.format(n), n, text, **kw) for n in names]


def comp_rels(markets, **kw):
    res = find_number_links(markets, events_of(markets, neg_risk_augmented=True), settings(**kw), now=NOW)
    return res, [r for r in res.relationships if r.verification[NUMBER].get("kind") == "uefa"]


def test_a_uefa_champion_is_linked_to_its_home_nation_and_to_the_last_place():
    ms = [*comp_list("champion"), *comp_list("nation"), *comp_list("last")]
    res, rels = comp_rels(ms)
    assert res.stats["uefa_lists"] == 3 and res.stats["uefa_pairs"] == 2 and res.stats["by_form"] == {
        "uefa_last": 3, "uefa_nation": 2, "uefa_other_nation": 1}
    assert constraints(res) == {
        "champion:Arsenal -> nation:England", "champion:Real Madrid -> nation:Spain",
        "champion:Club Brugge -> not (nation:England or nation:Spain)",
        *(f"at_most_one(champion:{club}, last:{club})" for club in COMP_CLUBS)}
    by_form = {r.verification[NUMBER]["form"]: r for r in rels}
    assert {UEFA_READ_NOTE, UEFA_NATION_NOTE} <= set(by_form["nation"].risks)
    assert {UEFA_READ_NOTE, UEFA_FORMAT_NOTE} <= set(by_form["last"].risks)
    by_cid = {m.condition_id: m for m in ms}
    assert all(check_relationship(r, by_cid, settings(), events=events_of(ms, neg_risk_augmented=True)) == []
               for r in rels)
    # every way the edition can end: each club the champion (its nation pays), or nobody listed; any club last
    for champion in (*COMP_CLUBS, None):
        for last in (*COMP_CLUBS, None):
            if champion is not None and champion == last:
                continue
            nation = {"Arsenal": "England", "Real Madrid": "Spain"}.get(champion)
            yes = {f"champion:{champion}", f"nation:{nation}", f"last:{last}"}
            for rel in rels:
                world = {rm.alias: rm.condition_id in yes for rm in rel.markets}
                assert all(evaluate(parse_constraint(c), world) is True for c in rel.constraints)


def test_uefa_lists_are_linked_only_within_one_edition_and_when_the_nation_market_still_pays():
    champion = comp_list("champion")
    # the nation markets stop paying before the champion market does: no implication
    assert comp_rels([*champion, *comp_list("nation", cut="June 10, 2027")])[1] == []
    # another competition, another year
    assert comp_rels([*champion, *comp_list("nation", c="Europa")])[1] == []
    assert comp_rels([*champion, *comp_list("nation", y=2028)])[1] == []
    # a country none of the listed clubs is from: not the list the code's table describes
    assert comp_rels([*champion, *comp_list("nation", names=("England", "Spain", "Iceland"))])[1] == []
    # an edition without a table of clubs: the last place is still linked, the nations are not
    res, rels = comp_rels([*comp_list("champion", y=2028, cut="June 19, 2028"), *comp_list("nation", y=2028, cut="June 30, 2028"),
                           *comp_list("last", y=2028, cut="February 28, 2028")])
    assert rels == []
    # a club the table does not have is in no nation link; a nation whose market is not a candidate gets none
    res, rels = comp_rels([*comp_list("champion", names=("Arsenal", "Real Madrid", "Atlantis FC")), *comp_list("nation")])
    assert constraints(res) == {"champion:Arsenal -> nation:England", "champion:Real Madrid -> nation:Spain"}
    res, rels = comp_rels([*champion, *comp_list("nation", names=("Spain",)),
                           *comp_list("nation", names=("England",), closed=True, active=False)])
    assert "champion:Arsenal -> nation:England" not in constraints(res)
    assert not any("Arsenal" in c for c in constraints(res))


@pytest.mark.parametrize("role, change", [
    ("nation", {"the home nation of": "the home nation, by UEFA coefficient, of"}),
    ("nation", {"June 30, 2027, 11:59 PM ET": "June 30, 2027, 11:59 PM ET, or is won by a club under sanction"}),
    ("champion", {"wins the 2026-27 UEFA Champions League Championship.": "wins the 2026-27 UEFA Champions League Championship or its Super Cup."}),
    ("last", {"finishes last in the league phase": "finishes last in its pot of the league phase"}),
])
def test_a_uefa_text_that_is_not_the_template_is_left_alone(role, change):
    ms = [*comp_list("champion", change=change if role == "champion" else None),
          *comp_list("nation", change=change if role == "nation" else None),
          *comp_list("last", change=change if role == "last" else None)]
    res, rels = comp_rels(ms)
    assert res.stats["uefa_lists"] == 2
    assert not any(r.verification[NUMBER]["form"] == ("last" if role == "last" else "nation") for r in rels) or role == "last"
    if role == "champion":
        assert rels == []


def test_a_table_whose_labs_view_was_not_checked_says_so(monkeypatch):
    """Same links, one more risk note: the note is wording, not a condition of the link."""
    math = [*arena_list(1, board="Math", event="m1"), *arena_list(2, board="Math", event="m2")]
    before = constraints(arena_rels(math)[0])
    monkeypatch.setattr("apab.discovery.numbers._ARENA_CHECKED", frozenset({("Overall", False)}))
    res, after = arena_rels(math)
    assert constraints(res) == before and after and all(ARENA_UNCHECKED_NOTE in r.risks for r in after)
