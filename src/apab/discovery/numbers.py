"""Number links: lists of markets about one number, linked across events in code.

Polymarket writes a question about a number ("Anthropic's market cap at the close of its IPO
day", "the official USD/ARS rate at the end of 2026", a film's opening weekend) as a negRisk
*bracket list*: "less than A", "between A and B", ..., "Z or more", one market each. When the
listed brackets turn out too narrow it adds a second event over the same number ("... (Higher
Brackets)"), and for some numbers a third event of independent "above X" markets. The markets
of one event are linked by the negRisk partition and the code ladders; this module links the
markets of DIFFERENT events about the same number, which the LLM proposers mostly miss
(``benchmarks/coverage/README.md``, the second audit: two lists on one number were 41 of the 51
constraints the default protocol lost).

A bracket list is read as a partition of the number line: brackets sorted by their bounds, from
one without a lower bound to one without an upper bound, each ending where the next starts
(``read_list``). Bracket i holds the values from its cut to the next cut, the cut itself
included (every accepted cut is owned by the bracket above it, see rule 3). Two lists A and B
*about the same number* (rule 4) then give, for every bracket x of one list and the brackets
O(x) of the other list it overlaps:

    x -> (o1 or o2 or ...)      x wins: the number is in x, so one of the brackets it overlaps wins
    o -> x                      for every o of O(x) that lies inside x
    at_most_one(o1, o2, ...)    the other list's own partition, so the relationship stands alone

One relationship per bracket with two or more overlaps (``_list_links``); what those do not
hold (a bracket inside exactly one bracket of a relationship too large to write, two equal
brackets) is written as plain implications. Outcomes of the two lists that are not brackets
("No IPO by December 31, 2027") are equivalent when the shared rules name them, each list has
exactly one and the two questions say the same.

An *above list* (independent markets "the number is above X", ``read_above``) is linked to a
bracket list of the same number only inside a known family (``_FAMILIES``): the two events have
different rules texts, so that they measure the same number is known from the family's
templates alone, never guessed. With X strict ("above X" is false at exactly X):

    above(X) -> one of the brackets that reach above X          ("top")
    b -> above(X)            for every bracket b that starts above X
    above(X) or one of the brackets that start at or below X or the list's default outcome
                                                                ("bottom")
    b -> not above(X)        for every bracket b that ends at or below X; default -> not above(X)

Each direction of each "above" market is its own relationship, as in the price links.

A *season stat* (``read_stat``, ``_STAT_FAMILIES``) is one player's season total asked at several
thresholds in two events: the player's own event ("Will Kyren Williams have 999.5+ rushing yards
in the 2026-27 NFL regular season?", ...) and a list of players at one threshold ("... 1,000+
rushing yards ..."). The code ladders link the thresholds inside the player's event (those
with one end date); the two events' texts differ ("Kyren Williams" against "the listed player"), so this module links them,
again from a family's templates alone: markets about the same player, stat, season and cut-off
are sorted by threshold, and every neighbouring pair from different events gives

    higher -> lower          "equals or exceeds" a higher threshold implies the lower one
    a <-> b                  equal thresholds, or 9.5 against 10 of a stat counted in whole numbers

One relationship per player and stat (``_stat_links``).

A *day's extremes* (``read_day``) are the highest and the lowest temperature of one station on
one day, each asked as a negRisk bracket list in its own event ("Highest temperature in NYC on
November 15?", "Lowest temperature in NYC on November 15?"). The two events carry one rules
text apart from the words "highest temperature" / "lowest temperature", so both read the same
observations and round them the same way, and the day's highest value cannot lie below its
lowest. For every cut k that ends a bracket of the highest list:

    at_most_one(the "highest" brackets that end at or below k, the "lowest" brackets that start above k)

the brackets of one side exclude each other through their event's negRisk partition, the two
sides through "highest >= lowest". A list whose brackets run unbroken from an open bottom to an
open top always has a winner (the rules resolve "to the temperature range that contains" the
value, and to the lowest bracket when no data is published), which gives, for a cut k of the
"highest" list and a cut j of the "lowest" list:

    (a "lowest" bracket that starts above k)  -> (a "highest" bracket above k)      ("top")
    (a "highest" bracket that ends at or below j) -> (a "lowest" bracket at or below j)  ("bottom")

One relationship per cut and form (``_day_links``); an implication too large to write is
written bracket by bracket of its left side.

The *places of one ranking* (``read_place``) are events that list the same entities - clubs,
labs, players - one market each, for different places of one ranking at one moment: "#2 AI Lab
end of December" and "#3 AI Lab ...", "Top 5 Scoring QBs" and "Top 12 Scoring QBs". The place
is read from the question ("finish 3rd in the ...", "be the #2 / second-best ...", "finish as a
top-5 ...", "finish in the top 4 of ..."): exactly place n, or one of the first n. For an entity
listed in both events:

    at_most_one(X at place m, X at place n)                    m != n
    X in the first k -> X in the first n                       k < n

Nothing is written between a single place and a "first n". "Will X win ..." / "be runner-up
in ..." are read as places 1 and 2 only for the league seasons of a hand-kept list (item 8):
where a final or two tournaments a year decide the champion, "champion" and "second-place
finisher" can be two rankings under one rules template.

One relationship of two markets per entity and pair of events (``_place_links``).

*Post counts over nested windows* (``read_count``) are negRisk bracket lists of how often one
account posts in a window ("Elon Musk # tweets November 16 - November 18, 2026?", "... November
13 - November 20, 2026?", "... in November 2026?"), one event per window, under one rules text
apart from the window. When the window of one event lies inside the window of another, every
post it counts is counted by the other, so the longer count cannot be below the shorter one.
With the longer window in the place of the day's highest value and the shorter one in the place
of its lowest, the links are those of a day's extremes: per cut k that ends a bracket of the
longer window

    at_most_one(the longer window's brackets that end at or below k, the shorter window's that start above k)

and against a list read whole, "more than k in the shorter window -> more than k in the longer
one" ("top") and "j or fewer in the longer window -> j or fewer in the shorter one" ("bottom").
One relationship per cut and form (``_count_links``); a cut too large to write is written in
parts that together hold every pair it forbids.

The *stages of one playoffs* (``read_stage``) are events that list the teams of one league, a
market each, for something a team reaches in that season's playoffs: "Team to advance to
Western Conference Semifinals", "... Western Conference Finals", "2027 Western Conference
Champion", "2027 Champion". A team cannot reach a later stage without every earlier one of its
side of the bracket, so for a team listed in two such events

    X at the later stage -> X at the earlier stage

One relationship of two markets per team and pair of events (``_stage_links``). No number is
involved; the rule lives here because it reads lists the same way.

Soundness first, as in the code ladders and the price links - a wrong link loses money, a
missed one costs nothing - so everything the rules below do not clearly cover is DEFERRED to
the LLM proposers and counted by reason (``DEFER_REASONS``):

1. Markets: every market of a bracket list - all the event has (``Event.market_condition_ids``) -
   must be a candidate (tradeable, not taker-delayed,
   not "Other" or a placeholder, its event open, not past its end date) and without a
   clarification, in a negRisk event that is not augmented. All of the event's markets must
   carry one rules text (and one resolution source), and the event's own description must be
   that text, its title or empty.
2. Brackets come from the question, which must hold exactly one bracket phrase ("between A and
   B", "A-B", "less than A", "A or more", "at least A", "greater than A", ...), and must agree
   in form and bounds with the group label ("1.25T-1.5T", "<500B", "1.5T+", ">185"). Amounts may carry k / M / B / T. The
   questions of one list must be the same sentence around the bracket.
3. Cuts. The sorted brackets must be unbroken from an open bottom to an open top. Where one
   ends exactly where the next starts, the value itself must belong to the upper one: because
   the lower one says "less than", or because the rules carry the tie-break sentence ("falls
   exactly between two brackets ... the higher bracket"); "between A and B" may hold B, so "B or
   more" after it decides nothing. Rules that speak of inclusive or exclusive bounds or of a
   lower bracket are never read. Brackets written to the last digit ("1250.00-1299.99" then
   "1300.00-1349.99") are cut at the upper one's lower bound, but only when the rules state
   exactly that precision ("to two decimal points", "the nearest whole number"); a risk note
   repeats the assumption. Anything else is a broken chain.
4. Same number (two bracket lists): word for word the same rules text and resolution source,
   end dates within ``pipeline.LADDER_MIN_GAP``, and the same question sentence and event title
   - apart from a "(Higher Brackets)"-style suffix of the title and from a date phrase one of
   them adds at its end that the shared rules state themselves, whole ("by December 31 2027").
   A text that points at its title ("the month specified in the title") is the same number only
   under identical wording. A text that counts from the market's own listing ("between market
   creation and ...", "the next video after this market's creation", "this week", "today") is
   the same number only when every market of both lists was created within
   ``ladders.CREATION_TOLERANCE``: a list added later counts less. Precision: a list written to
   the last digit and another list must be written on the same grid (no bound of the other list
   off the grid or written to a finer digit), and a value that one list gives to a "greater than
   X" top bracket only through the tie-break rule may not be a cut of the other list unless
   that one words it the same way.
5. Families (bracket list against above list): both rules texts must be the family's templates,
   with the same subject and deadline and word-for-word the same remaining text (definitions,
   resolution source, special cases), which may not send any case to an outcome ("... will
   resolve to No", 50-50); the same resolution source field; the bracket list's only other
   outcome must be the default outcome its rules name, and its questions must be the family's
   (same subject, no other condition, every amount with its unit letter). The "above" markets
   must share one text and carry no clarification, their question must be the family's and
   agree with the label.
6. Season stats: the whole rules text must be a family's template (the player named, or "the
   listed player" with the player as the group label), with the question's player, stat, season
   and threshold; a name, never a pointer ("the featured player"), which the title of the
   player's own event repeats; the label exactly the threshold and stat (or the player, in a
   list); the same cut-off date and resolution source field in every event; a candidate market
   outside negRisk whose end date lies between three weeks before the cut-off and 36 hours
   after it; the event's own description empty, its title, the market's rules or those rules
   with "the listed number" for the threshold. No market of any of the events may carry a
   clarification, and no event may ask one threshold twice for the name (two players of one
   name), counting markets that are not candidates too. "N - 0.5" and "N" are one threshold only
   for the stats a family lists as counted in whole numbers. The player is known by name only,
   end dates may differ inside those bounds, and a market can resolve as soon as its threshold
   is reached: all three are written into the relationship as risk notes.

7. Day's extremes: two negRisk events that are not augmented, with one end date (within
   ``pipeline.LADDER_MIN_GAP``) and one resolution source field. Every market of both events
   that is listed carries its event's one rules text and no clarification; the text of the
   "lowest" event is the text of the "highest" event with "lowest temperature" for "highest
   temperature", and outside those phrases neither text speaks of a highest, lowest, maximum
   or minimum except in the fallback "will resolve to the lowest bracket" (which never makes
   a bracket with a lower bound win). Each question is "Will the highest|lowest temperature in
   <place> be <bracket> on <day>?" with the same place and day in both events, and the bracket
   ("N°F or below", "between A-B°F", "N°C", "N°F or higher"; whole degrees, one unit in both
   events) agrees with the label. The brackets of an event may not overlap. A member must be a
   candidate - here one past its end date still is: these events give noon UTC of the day as
   their end date and trade until they are resolved; a cut whose relationship would be too large is left to the proposers. "Top" and
   "bottom" links are written only against a list read whole (every market of its event,
   ``Event.market_condition_ids``) whose brackets are unbroken in whole degrees from an open
   bottom to an open top, and only when every bracket on the implied side is a candidate. That
   the two markets are resolved one by one from the same source is written as a risk note.
8. Places of one ranking: each event has two or more listed markets with one end date, one
   resolution source field, no clarification and one rules text (the same for every market, or the same once the
   market's label is blanked);
   each question is one sentence with the market's label in it, the same sentence for every
   market of the event, holding exactly one place phrase. The two events have the same
   sentence apart from the place phrase, the same resolution source field and the same end
   date, and their rules texts differ only in words that name a place ("second-highest", "third
   place", the number of a "top N") and at least one such word differs; a differing number or
   ordinal must have its counterpart in the other text and may not stand next to a month, a
   week, a round or a tie-break word (for single places: nor near a tie) - so both read
   one ranking under one set of tie-break, cancellation and cut-off rules, and the place is all
   that differs. A different deadline, source page, leaderboard setting or definition is a
   word outside that list and leaves the pair to the proposers. Entities are matched by label
   (case-insensitive); "Other" and placeholder outcomes and non-candidates are in no link.
   Two of "<League>: Team to qualify for the <season> UEFA Champions / Europa / Conference
   League" are linked too (at_most_one per club); there the place phrase is the competition's
   name, and the texts are not compared word by word: each must be, whole, the one rules
   template these lists use (``_PLACE_SLOT_TEMPLATE``: the definition "earns a place in the
   <season> UEFA <its own competition> League through the <season played> <league> season", the
   routes that count, "Resolution is based on the competition to which the listed team is
   allocated by the final standings, the domestic cup results, and the UEFA competition
   winners", qualifying rounds that do not count, the cut-off), and both must fill it with the
   same league and seasons. The routes may differ as the template lets them (winning a
   UEFA club competition; the competitions whose winner gets the place). So each market pays
   for a place in its own competition only, by an allocation that gives a club one competition.
   A text with any other sentence is left to the proposers. The cut-off of the two texts and the
   end dates of the markets may differ (``PLACE_DATES_NOTE`` is then among the risks): a cut-off
   can only turn a market to No, which keeps an exclusion true; an implication would not survive
   it, and none is written here.
   League places, by the same reading: "Will <club> win the <season> <league>?" (place 1), "be
   runner-up in ..." (2) and "finish Nth in ..." (N) are places of one final table, linked pair by
   pair (at_most_one per club), when the league season is on the hand-kept list
   ``_PLACE_TABLE_LEAGUES`` - seasons that end in one ranking whose first club is the champion,
   with no play-off or final that can give the title to anyone but the first of that ranking and
   no two tournaments in a season (a tie-break match between clubs level at the top, as in Serie
   A, only sets places 1 and 2 of the one table) - and each rules text is,
   whole, the template of its form (``_PLACE_LEAGUE_TEXTS``) for that league and season. The
   texts cannot tell a table league from a play-off league (the A-League's are word for word the
   same), which is why the list is kept by hand, season by season; a league or season not on it
   is read word by word as above or left to the proposers. Cut-offs and end dates may differ as
   for the competition lists. The template lists (competitions and league places) are the
   exception to "the same resolution source field and the same end date" above: their templates
   name the source in words, and the field is not compared (winner lists carry a link there,
   place lists nothing). ``PLACE_EARLY_NOTE`` names what can still let both markets pay: one
   resolved early, once its place was certain, and the table changed afterwards.
9. An award's nominee list and its winner list: "Will <name> be nominated for <award>?" in one
   event, "Will <name> win <award>?" in another, the same <award> in the questions and in the
   rules, the same introduction (who presents the award, when the nominations and the ceremony
   are scheduled - nothing else), the same kind of nominee, a nominee cut-off not after the
   winner cut-off and in the same year, and each event under one rules text that is, whole, the
   nominee or the winner template (``_AWARD_NOMINEE_TEXT``, ``_AWARD_WINNER_TEXT``). The plain
   "wins -> was nominated" is NOT written: the nominee markets resolve No when no nominations are
   announced by their cut-off, the winner markets pay until a later one, so a late announcement
   makes a winner whose nominee market resolved No. What is written survives a late
   announcement: "wins -> was nominated, or none of these other nominee markets resolves Yes" -
   a nominee market that resolves Yes shows the nominations were announced in time, and then
   the winner's nomination was too, PROVIDED the winner is one of the nominees announced
   together. The Oscars' and Grammys' winner texts say so themselves ("not officially nominated
   when the nominees are announced" resolves the winner market No); the Golden Globes' do not,
   and there it rests on how the award works (``AWARD_PRACTICE_NOTE``). ``AWARD_NOTE`` names
   what is left: nominations in parts, a nominee added afterwards, a winner outside the
   nominations. One relationship per name whose two markets are candidates and per chunk of the
   other nominee markets (``MAX_LINK_MARKETS`` together); a name alone in its nominee list gets
   none. Once the nominations are out the nominee markets resolve and the links end.

10. Post counts: two negRisk events that are not augmented. Every listed market of an event
   carries the event's one rules text, one resolution source field and no clarification, and
   that text is, whole, the template these events use (``_COUNT_TEXT``): the account ("<name>
   (@<handle>), posts on X" or "on Truth Social"), the window ("from <day> 12:00 PM ET to <day>,
   <year> 12:00 PM ET", "between ... and ...", or "during the month of <month> <year>"), then
   what counts (main feed posts, quote posts and reposts; replies only where the tracker records
   them on the main feed; deleted posts once captured), the tracker's "Post Counter" as the
   source and the platform itself as the fallback - the same platform the first sentence names,
   and the example reply's address under the same handle. Two events are about one count only
   when everything after the window is word for word the same (case aside) and they give the same handle,
   platform, resolution source field, name in the question and noun. Each question is "Will
   <name> post <bracket> tweets|posts|Truth Social posts from <day> to <day>, <year>?" (or "in
   <month> <year>?") with the window of the rules; the bracket ("A-B", "A+", "<A": whole posts)
   agrees with the label; the brackets of an event may not overlap; the name is part of the
   name the rules give. A dated window is at most 45 days long (its first day lies in the year
   before when its month is the later one). A market of a dated window ends exactly at the window's end, a month's
   market between noon ET of the month's last day and 36 hours later. Nested: both windows run
   noon ET to noon ET, the inner one starts no earlier and ends no later, and they are not the
   same window. A month's rules do not say where it starts and ends, so a month is only ever
   the longer window, and only for a window from noon ET on or after its first day to noon ET
   on or before its last (``COUNT_MONTH_NOTE``). A member must be a candidate (not past its end
   date). "Top" and "bottom" links as for a day's extremes: only against a list read whole and
   unbroken from 0 to an open top, every bracket on the implied side a candidate. That the two
   events are resolved one by one from the tracker is a risk note (``COUNT_READ_NOTE``).

11. Stages of one playoffs: every listed market of an event carries one rules text and no
   clarification, and that text is, whole, one of three templates. "The listed team reaches the
   <stage> of the <year> <playoffs>" (``_STAGE_REACH``: No once that is impossible; No when the
   playoffs are cancelled, postponed after <date> or the stage's matchups are not declared by
   then). "The team that wins the <final> ..." (``_STAGE_WIN``, the wordings of
   ``_STAGE_WINS``: a conference's finals, the WNBA Finals, the NFL's conference and league
   championship; "Other" when cancelled, postponed after <date> or no winner by then). "The
   listed team is determined as the champion of the <league> for the <season> season"
   (``_STAGE_CHAMPION``, NBA and NHL; "Other" likewise). The stage must be one of the hand-kept
   order ``_STAGE_RANKS`` (NBA: conference semifinals, conference finals; Stanley Cup: second
   round, conference finals; NFL: divisional round, conference championship game; WNBA:
   finals), then winning the conference finals, then the title; "make the playoffs" and
   play-in markets are not read (their rules stop at the day the playoffs must begin). Two
   lists are linked when they name the same playoffs and year, the later stage is not of
   another conference than the earlier, and the earlier stage's date is not before the later
   one's - a text with any other sentence (MLB's 50-50 clause) is no template, so within these
   texts a Yes of the later market means its stage was reached by its date, hence the earlier
   stage by its own. As the dates stand, the NFL's title and conference lists run a month longer
   than its stage markets, so they are linked only to each other. The date must lie in the
   year the text names the playoffs by; the league the source sentence names (and its site)
   must be the playoffs' own; the event's description is empty, its title or the rules. Teams
   are matched by label (case-insensitive): each question must be "Will [the] <label> advance
   to | win | be [named] the ...?" - the label whole, then the verb - and name the year or
   season. In the NBA, the NHL and the NFL a team is linked only when its label is on the
   hand-kept list of the league's conferences (``_STAGE_TEAMS``), and a list for one conference
   is read only when every team it names is of that conference; a name listed under two
   conferences is in no link. "Other", placeholders and non-candidates are in no link.
   End dates are not compared (a stage market's is the day its round should be set).
   ``STAGE_READ_NOTE``, ``STAGE_FORMAT_NOTE`` and ``STAGE_TEAM_NOTE`` name what is left: the
   two markets resolved one by one around a cancellation or a changed result, the hand-kept
   order of stages, and teams known by their label and the hand-kept conferences.

12. Places of one arena.ai Text Arena table: a negRisk event "which company has the best / #1 AI
   model" (the company that owns the first model of the Models view) against "second-best / #2"
   and "third-best / #3 AI lab" (the place by Lab Rank in the Labs view) - at_most_one per company
   listed in both. Each event carries one rules text that is, whole, its template
   (``_ARENA_MODELS``, ``_ARENA_LABS``); the two name the same board (Overall, Math), the same
   style-control setting, the same check ("<day>, 12:00 PM ET") and the page that setting has
   (the source field is that page or empty); every question asks about its company, place and
   check, and every market ends within ``ARENA_END_AFTER`` of the check. The texts cannot say
   that the first lab is the lab of the first model: the Labs view shows one row per lab, its
   best model, and the lab markets' own fallback orders labs "according to their highest-ranking
   AI model in the leaderboard's Models view" - ``ARENA_LAB_NOTE`` names that reading (checked by hand on the
   data of 18 November 2026 for all four pages; ``ARENA_UNCHECKED_NOTE`` would mark a table whose
   Labs view was not) and the
   AutoEval models as the risk, ``ARENA_READ_NOTE`` the two views read one by one. The second
   and third lab are two places of one ranking (rule 8). Another board, setting, month or day is
   another table; the Agent, WebDev and LiveBench lists have other texts and are left to the
   proposers.
13. One edition of a UEFA club competition (Champions, Europa, Conference League), three negRisk
   lists each under one rules text that is, whole, its template: the champion (``_UEFA_CHAMPION``),
   the champion's home nation (``_UEFA_NATION``) and the last club of the league phase
   (``_UEFA_LAST``). "Club wins -> the winner comes from its country", when the champion text's
   cut-off is not after the nation text's (a later cut-off of the champion market would let it
   pay after the nation markets went to "Other"); a club whose country is not listed gets "club
   wins -> none of the listed countries" (in chunks of ``MAX_LINK_MARKETS``). Which association
   a club represents is not in any text: ``_UEFA_HOME`` is kept by hand, edition by edition, a
   club not on it is in no link, and a nation list naming a country none of its clubs is from is
   not read as the list it describes (``UEFA_NATION_NOTE``). "Champion" against "last of the
   league phase": at_most_one per club, for the editions on ``_UEFA_LEAGUE_PHASE`` - the last
   club of the league phase is eliminated (``UEFA_FORMAT_NOTE``). The year of the cut-off must be
   the edition's; each question must ask about its label and edition. ``UEFA_READ_NOTE``: the
   markets are resolved one by one.

``find_number_links`` is pure; ``build_number_links`` loads the catalog and saves through the
same path as the code ladders (``ladders.save_found``). ``run_discovery`` runs it at the start
of every run when ``discovery.code_number_links``. Relationships are PROPOSED (source ``SOURCE``
= "code:number"), checked by the pipeline's deterministic checks and verified on demand like
every other proposal. Nothing here is traded.
"""

from __future__ import annotations

import difflib
import re
import unicodedata
from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

from apab.config import Settings
from apab.discovery.candidates import candidate_market
from apab.discovery.ladders import CREATION_TOLERANCE, LadderReport, LadderResult, save_found
from apab.discovery.negrisk import make_aliases
from apab.discovery.pipeline import (
    LADDER_MIN_GAP,
    NEGRISK_EVENT_MARKETS,
    RULES_FINGERPRINTS,
    llm_relationship_id,
    member_fingerprints,
    negrisk_event_markets,
    relationship_risk_notes,
)
from apab.discovery.prices import ET, MAX_LINK_MARKETS, _norm, _parse_iso, price_candidate
from apab.models import Event, Market, Relationship, RelationshipKind, RelationshipMarket, RelationshipStatus
from apab.storage.db import Database

SOURCE = "code:number"
NUMBER = "number"  # key in Relationship.verification
BETWEEN, BELOW, FROM, OVER = "between", "below", "from", "over"
GRID_NOTE = ("a bracket list of this relationship is written to the last digit (one bracket ends at ...99, the "
             "next starts at ...00); the link assumes the published number has that precision")

DEFER_REASONS = {
    "not_candidate": "a market of the list is not tradeable, taker-delayed, a placeholder, 'Other' or ended",
    "augmented": "the negRisk event is augmented (outcomes can be added)",
    "hidden_markets": "the event has markets that are not among the open ones read (an outcome nobody looked at)",
    "clarified": "Polymarket published a clarification for one of its markets",
    "texts_differ": "its markets do not share one rules text and resolution source",
    "event_description": "its event's description is neither the shared rules nor the title",
    "frames_differ": "the questions are not one sentence around the bracket",
    "label_mismatch": "a question's bracket and its group label disagree",
    "broken_chain": "the brackets are not unbroken from an open bottom to an open top",
    "no_tie_rule": "two brackets meet at a value and the rules do not give it to the upper one",
    "unstated_precision": "brackets written to the last digit, and the rules do not state that precision",
    "no_end_date": "a market has no end date",
}

_UNITS = {"k": 3, "m": 6, "b": 9, "t": 12}


def _amt(name: str) -> str:
    """An amount as written: "$1.25T", "600B", "1,250.00", "65m" (groups ``name`` and ``name_u``).
    Commas only as thousands separators ("1,5" is not read as 15), and no clock time ("2:05")."""
    return (rf"\$?(?P<{name}>(?:\d{{1,3}}(?:,\d{{3}})+|\d+)(?:\.\d+)?)(?![\d,:]|\.\d)"
            rf"(?:\s?(?P<{name}_u>[kKmMbBtT](?![A-Za-z])))?")


# (form, phrase). A question must hold exactly one phrase (rule 2).
_PHRASES: tuple[tuple[str, re.Pattern[str]], ...] = tuple((form, re.compile(rx, re.IGNORECASE)) for form, rx in (
    (BETWEEN, rf"between {_amt('lo')} and {_amt('hi')}"),
    (BETWEEN, rf"(?<![\w.,$]){_amt('lo')}\s?[-–—]\s?{_amt('hi')}(?![\w$])"),
    (BELOW, rf"(?<!\bno )(?<!\bnot )(?:less than|fewer than|below|under) {_amt('x')}"),
    (BELOW, rf"<\s?{_amt('x')}"),
    (FROM, rf"(?<![\w.,$]){_amt('x')} or (?:greater|more|higher|above)\b"),
    (FROM, rf"at least {_amt('x')}"),
    (OVER, rf"(?<!\bno )(?<!\bnot )(?:greater than|more than|above|over) {_amt('x')}"),
    (OVER, rf">\s?{_amt('x')}"),
))
_LABELS: tuple[tuple[str, re.Pattern[str]], ...] = tuple((form, re.compile(rx)) for form, rx in (
    (BETWEEN, rf"{_amt('lo')}\s?[-–—]\s?{_amt('hi')}"),
    (BELOW, rf"<\s?{_amt('x')}"),
    (FROM, rf"(?:{_amt('x')}\s?\+|≥\s?{_amt('x2')})"),
    (OVER, rf">\s?{_amt('x')}"),
))
_TIE = re.compile(r"falls exactly (?:on (?:the|a) boundary )?between two brackets,? (?:then )?(?:this|the) market will "
                  r"resolve to the higher (?:range |margin )?bracket")
# wording that gives a meeting point to someone else than the tie-break rule does: never read
_OWNERSHIP = re.compile(r"\b(?:inclusive|exclusive)\b|\blower (?:range |margin )?bracket\b|\bfalls in\b", re.IGNORECASE)
_DIGITS = {"one": 1, "two": 2, "three": 3, "four": 4}
_PRECISION = re.compile(r"\b(?:(?P<n>one|two|three|four|\d) decimal (?:points?|places?|digits?)|(?P<whole>(?:nearest )?"
                        r"whole numbers?|nearest integer))\b", re.IGNORECASE)


def _precision(text: str) -> Decimal | None:
    """The precision the rules state for the number ("to two decimal points" -> 0.01, "rounded to
    the nearest whole number" -> 1), None when they state none or more than one."""
    found = set()
    for m in _PRECISION.finditer(text):
        n = 0 if m["whole"] else (_DIGITS[m["n"].lower()] if m["n"].lower() in _DIGITS else int(m["n"]))
        found.add(Decimal(1).scaleb(-n))
    return next(iter(found)) if len(found) == 1 else None
_POINTER = re.compile(r"\b(?:title|specified|listed)\b", re.IGNORECASE)
_SUFFIX = re.compile(r"\s*\((?:lower|low|middle|mid|upper|higher|high|more) (?:brackets|strikes|ranges)\)\s*$",
                     re.IGNORECASE)
# the number depends on when the market was listed (rule 4)
_RELATIVE = re.compile(r"\bcreat(?:ion|ed)\b|\bthis (?:week|month|year|season)\b|\btoday\b|\btomorrow\b|\bso far\b|"
                       r"\bfrom now\b", re.IGNORECASE)
_MONTH = (r"(?:january|february|march|april|may|june|july|august|september|october|november|december)")
_DATE_PHRASE = re.compile(rf"(?:by|before|in|on) (?:(?:the end of )?{_MONTH}(?: \d{{1,2}})?(?: \d{{4}})?|\d{{4}})")


class _Defer(Exception):
    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


@dataclass(frozen=True)
class Amount:
    """A written amount: its value, and the value of one unit of its last written digit."""

    value: Decimal
    step: Decimal
    scaled: bool = False  # written with a unit letter (k / M / B / T)


def _amount(m: re.Match[str], name: str, unit_from: str | None = None) -> Amount:
    """The amount of group ``name``; one written without a unit letter takes the letter of group
    ``unit_from`` ("100-200B", "between $1 and $1.25T")."""
    digits = m[name].replace(",", "")
    unit = m[f"{name}_u"] or (m[f"{unit_from}_u"] if unit_from else None)
    scale = Decimal(10) ** _UNITS[unit.lower()] if unit else Decimal(1)
    decimals = len(digits.partition(".")[2])
    return Amount(Decimal(digits) * scale, scale / (Decimal(10) ** decimals), unit is not None)


@dataclass(frozen=True)
class Bracket:
    """One market of a bracket list. ``lo`` / ``hi``: the bounds as written (None: open); after
    ``read_list`` the bracket holds the values from ``cut`` (None: no lower bound) up to the
    next bracket's cut."""

    market: Market
    form: str
    lo: Amount | None
    hi: Amount | None
    cut: Decimal | None = None
    top: Decimal | None = None  # the next bracket's cut (None: no upper bound)


@dataclass
class NumberList:
    """A bracket list read in full (module docstring, rules 1-3)."""

    event: Event
    text: str  # the shared rules text, normalised
    source: str  # the shared resolution source
    frame: str  # the question around the bracket
    title: str  # the event title without a "(Higher Brackets)" suffix
    end: datetime
    brackets: list[Bracket]  # sorted from the open bottom to the open top
    extras: list[Market]  # the list's markets that are not brackets ("No IPO by ...")
    gaps: list[tuple[Decimal, Decimal]] = field(default_factory=list)  # (lower end, cut) of last-digit cuts
    created: tuple[datetime, datetime] | None = None  # earliest and latest creation of its markets, if all known


@dataclass
class AboveList:
    """Markets "the number is above X" of one event of a known family (rule 5)."""

    event: Event
    text: str
    source: str
    end: datetime
    members: list[tuple[Decimal, Market]]  # sorted by threshold


def _frame(text: str) -> str:
    return " ".join(re.sub(r"[$,]", "", text.replace("’", "'")).lower().split())


def _phrase(question: str) -> tuple[str, re.Match[str]] | None:
    """The one bracket phrase of ``question`` (form, match); None when it holds none or several."""
    found: list[tuple[str, re.Match[str]]] = []
    for form, rx in _PHRASES:
        found += [(form, m) for m in rx.finditer(question)]
    # a phrase strictly inside another one is part of it
    outer = [(f, m) for f, m in found
             if not any(o.start() <= m.start() and m.end() <= o.end() and o.span() != m.span() for _, o in found)]
    return outer[0] if len(outer) == 1 else None


def _bounds(form: str, m: re.Match[str]) -> tuple[Amount | None, Amount | None]:
    if form == BETWEEN:
        lo, hi = _amount(m, "lo", "hi"), _amount(m, "hi")
        return lo, hi
    name = "x" if m.groupdict().get("x") is not None else "x2"
    x = _amount(m, name)
    return (None, x) if form == BELOW else (x, None)


def _label(label: str) -> tuple[str, Decimal | None, Decimal | None] | None:
    """The form and bounds a group label states ("1.25T-1.5T", "<500B", "1.5T+", ">185"), None if
    it is not one."""
    text = label.replace("’", "'").strip()
    for form, rx in _LABELS:
        m = rx.fullmatch(text)
        if m is not None:
            lo, hi = _bounds(form, m)
            return (form, lo.value if lo else None, hi.value if hi else None)
    return None


def read_list(event: Event, markets: Sequence[Market], events: Mapping[str, Event], settings: Settings,
              now: datetime) -> NumberList | None:
    """The bracket list the markets of ``event`` form (rules 1-3), None when fewer than two of
    their questions are brackets (not a bracket list); ``_Defer`` when it is one this module
    does not read."""
    read: list[tuple[Market, str, re.Match[str]]] = []
    extras: list[Market] = []
    for m in sorted(markets, key=lambda m: m.condition_id):
        found = _phrase(" ".join((m.question or "").split()))
        if found is None:
            extras.append(m)
        else:
            read.append((m, *found))
    if len(read) < 2:
        return None
    if event.neg_risk_augmented:
        raise _Defer("augmented")
    if set(event.market_condition_ids) - {m.condition_id for m in markets}:
        raise _Defer("hidden_markets")
    if any(price_candidate(m, events, settings, now) is not None for m in markets):
        raise _Defer("not_candidate")
    if any(m.clarifications for m in markets):
        raise _Defer("clarified")
    texts = {(_norm(m.description), _norm(m.resolution_source)) for m in markets}
    if len(texts) != 1 or not next(iter(texts))[0]:
        raise _Defer("texts_differ")
    text, source = next(iter(texts))
    if _norm(event.description) not in ("", text, _norm(event.title)):
        raise _Defer("event_description")
    ends = [_parse_iso(m.end_date) for m in markets]
    if any(e is None for e in ends):
        raise _Defer("no_end_date")
    if max(ends) - min(ends) > LADDER_MIN_GAP:  # type: ignore[type-var,operator]
        raise _Defer("texts_differ")
    brackets: list[Bracket] = []
    frames: set[str] = set()
    for m, form, match in read:
        question = " ".join((m.question or "").split())
        lo, hi = _bounds(form, match)
        if lo is not None and hi is not None and lo.value >= hi.value:
            raise _Defer("broken_chain")
        if _label(m.group_item_title or "") != (form, lo.value if lo else None, hi.value if hi else None):
            raise _Defer("label_mismatch")
        frames.add(_frame(question[:match.start()] + "{}" + question[match.end():]))
        brackets.append(Bracket(m, form, lo, hi))
    if len(frames) != 1:
        raise _Defer("frames_differ")
    brackets.sort(key=lambda b: (b.lo is not None, b.lo.value if b.lo else Decimal(0), b.market.condition_id))
    if brackets[0].lo is not None or brackets[-1].hi is not None or any(b.lo is None for b in brackets[1:]):
        raise _Defer("broken_chain")
    if _OWNERSHIP.search(text):
        raise _Defer("no_tie_rule")
    tie = _TIE.search(text) is not None
    precision = _precision(text)
    cuts: list[Decimal] = []
    gaps: list[tuple[Decimal, Decimal]] = []
    for low, high in zip(brackets, brackets[1:], strict=False):
        if low.hi is None or high.lo is None:
            raise _Defer("broken_chain")
        if low.hi.value == high.lo.value:
            # the value itself must be the upper bracket's: "less than X" below it says so; "between A and
            # X" may hold X, so there only the tie-break rule decides
            worded = low.form == BELOW and high.form != OVER
            if not worded and not tie:
                raise _Defer("no_tie_rule")
        elif (low.form == BETWEEN and low.hi.value < high.lo.value and low.hi.step == high.lo.step
              and high.lo.value - low.hi.value == low.hi.step and high.form != OVER):
            if precision != low.hi.step:  # a hole unless the number is published to exactly that digit
                raise _Defer("unstated_precision")
            gaps.append((low.hi.value, high.lo.value))
        else:
            raise _Defer("broken_chain")
        cuts.append(high.lo.value)
    if cuts != sorted(set(cuts)):
        raise _Defer("broken_chain")
    bounds: list[Decimal | None] = [None, *cuts, None]
    brackets = [Bracket(b.market, b.form, b.lo, b.hi, bounds[i], bounds[i + 1]) for i, b in enumerate(brackets)]
    made = [_parse_iso(m.created_at) for m in markets]
    created = None if any(c is None for c in made) else (min(made), max(made))  # type: ignore[type-var]
    return NumberList(event, text, source, next(iter(frames)), _frame(_SUFFIX.sub("", event.title or "")),
                      min(ends), brackets, extras, gaps, created)  # type: ignore[type-var]


# ------------------------------------------------------------------------------- same number


def _same_wording(x: str, y: str, text: str) -> bool:
    """Two question sentences (or titles) say the same: identical, or one adds, at its end, a
    single date phrase that the shared rules ``text`` state themselves, whole, and that text
    points at no title (rule 4)."""
    if x == y:
        return True
    if _POINTER.search(text):
        return False
    short, long = sorted((x, y), key=len)
    tail = "?" if short.endswith("?") and long.endswith("?") else ""
    stem = short.removesuffix(tail)
    if not long.startswith(stem + " ") or not long.endswith(tail):
        return False
    added = long[len(stem):len(long) - len(tail)].strip()
    stated = {m.group() for m in _DATE_PHRASE.finditer(_frame(text))}
    return _DATE_PHRASE.fullmatch(added) is not None and added in stated


def _on_grid(one: NumberList, other: NumberList) -> bool:
    """``other`` is written on the grid of ``one``'s last-digit cuts: every bound of ``other`` a
    multiple of the grid step and written no finer than it, and its own last-digit cuts of the
    same step. Otherwise the two lists disagree about the precision of the number."""
    steps = {cut - low for low, cut in one.gaps}
    if not steps:
        return True
    if len(steps) != 1 or {cut - low for low, cut in other.gaps} - steps:
        return False
    step = next(iter(steps))
    bounds = [a for b in other.brackets for a in (b.lo, b.hi) if a is not None]
    return all(a.value % step == 0 and a.step >= step for a in bounds)


def _top_cut(lst: NumberList) -> Decimal | None:
    """The cut of a top bracket worded "greater than X": X is its only through the tie-break rule."""
    top = lst.brackets[-1]
    return top.cut if top.form == OVER else None


def same_number(a: NumberList, b: NumberList) -> bool:
    """Two bracket lists are about the same number (rule 4)."""
    if a.event.event_id == b.event.event_id or a.text != b.text or a.source != b.source:
        return False
    if abs(a.end - b.end) > LADDER_MIN_GAP:
        return False
    if not _same_wording(a.frame, b.frame, a.text) or not _same_wording(a.title, b.title, a.text):
        return False
    if _RELATIVE.search(a.text):  # the number counts from each market's own listing
        if a.created is None or b.created is None:
            return False
        if max(a.created[1], b.created[1]) - min(a.created[0], b.created[0]) > CREATION_TOLERANCE:
            return False
    if not _on_grid(a, b) or not _on_grid(b, a):
        return False
    for one, other in ((a, b), (b, a)):
        cut = _top_cut(one)
        if cut is not None and cut != _top_cut(other) and any(x.cut == cut for x in other.brackets):
            return False
    return True


def _overlap(x: Bracket, y: Bracket) -> bool:
    return (x.cut is None or y.top is None or x.cut < y.top) and (y.cut is None or x.top is None or y.cut < x.top)


def _inside(x: Bracket, y: Bracket) -> bool:
    """Every value of ``x`` is a value of ``y``."""
    return ((y.cut is None or (x.cut is not None and x.cut >= y.cut))
            and (y.top is None or (x.top is not None and x.top <= y.top)))


# --------------------------------------------------------------------------------- families


@dataclass(frozen=True)
class _Family:
    """A bracket-list template and an above-list template about the same number (rule 5).
    ``statement`` / ``above``: the opening sentences (group ``s``: the subject); ``default`` /
    ``above_default``: the sentence for the case that there is no number (groups ``d``: the
    deadline, ``out``: the list outcome that then wins); ``question``: the "above" question
    ("{s}": the subject, group ``x``: the threshold); ``frame``: the bracket questions around
    the bracket, as ``_frame`` writes them ("{s}": the subject in lower case; group ``by``: a
    deadline the question repeats, which must be the rules' own). The family's amounts carry a
    unit letter, in both lists."""

    name: str
    statement: re.Pattern[str]
    default: re.Pattern[str]
    above: re.Pattern[str]
    above_default: re.Pattern[str]
    question: str
    frame: str


_SUBJECT = r"(?P<s>[A-Z][\w.&-]*(?: [A-Z][\w.&-]*){0,3}?)(?:'s|s's|')"
_FAMILIES: tuple[_Family, ...] = (
    _Family(
        "ipo closing market cap",
        re.compile(rf"This market will resolve based on {_SUBJECT} market capitalization at the closing price on "
                   r"its first day of trading\.(?: |$)"),
        re.compile(r"If no (?:such )?IPO occurs by (?P<d>[^.]+?), (?:the|this) market will resolve to "
                   r"(?P<out>No IPO [^.]+?)\.(?: |$)"),
        re.compile(rf"This market will resolve to Yes if the official closing price for {_SUBJECT} market "
                   r"capitalization on its first trading day is above the (?:value specified in the title|listed "
                   r"value)\. Otherwise, it will resolve to No\.(?: |$)"),
        re.compile(r"If no IPO occurs by (?P<d>[^.]+?), this market will resolve to No\.(?: |$)"),
        r"{s} IPO closing market cap above " + _amt("x") + r"\s?\?",
        r"will {s}'s market cap be \{\} at market close on ipo day(?: by (?P<by>[a-z]+ \d{1,2} \d{4}))?\?",
    ),
)


_OUTCOME = re.compile(r"\bresolv\w* (?:to\b|as\b|in favou?r\b|50)|50[-–/]50|\bcancel|\bvoid|\brefund", re.IGNORECASE)


def _family_key(text: str, family: _Family, *, above: bool) -> tuple[Any, ...] | None:
    """(family, subject, deadline, default outcome or "", the rest of the text) when ``text`` is
    the family's bracket-list (or above-list) template, else None. The rest - every sentence but
    the opening, the default and the tie-break one - must later be equal word for word, and may
    not send any case to an outcome ("... will resolve to No", 50-50): word for word the same
    sentence then means "every bracket loses" in one list and "No" in the other."""
    first = (family.above if above else family.statement).match(text)
    if first is None:
        return None
    rest = text[first.end():]
    defaults = list((family.above_default if above else family.default).finditer(rest))
    if len(defaults) != 1:
        return None
    d = defaults[0]
    rest = rest[:d.start()] + rest[d.end():]
    if not above:
        rest = re.sub(r"If the [a-z ]+ " + _TIE.pattern + r"\.(?: |$)", "", rest)
    rest = " ".join(rest.split())
    if _OUTCOME.search(rest):  # a shared sentence that sends a case to "No" or 50-50 means something else in each
        return None
    out = "" if above else _frame(d["out"])
    return (family.name, first["s"], _frame(d["d"]), out, rest)


def read_above(event: Event, markets: Sequence[Market], events: Mapping[str, Event], settings: Settings,
               now: datetime) -> tuple[AboveList, tuple[Any, ...]] | None:
    """The above list the candidate markets of ``event`` form and its family key, None if the
    event is not one this module reads."""
    if event.neg_risk or not markets:
        return None
    texts = {(_norm(m.description), _norm(m.resolution_source)) for m in markets}
    if len(texts) != 1 or any(m.clarifications for m in markets):
        return None  # a clarification on one market may speak for the whole event
    text, source = next(iter(texts))
    key = next((k for f in _FAMILIES if (k := _family_key(text, f, above=True)) is not None), None)
    if key is None or _norm(event.description) not in ("", text, _norm(event.title)):
        return None
    family = next(f for f in _FAMILIES if f.name == key[0])
    question = re.compile(family.question.replace("{s}", re.escape(key[1])), re.IGNORECASE)
    members: list[tuple[Decimal, Market]] = []
    ends: list[datetime] = []
    for m in sorted(markets, key=lambda m: m.condition_id):
        end = _parse_iso(m.end_date)
        q = question.fullmatch(" ".join((m.question or "").replace("’", "'").split()))
        if end is None or q is None or price_candidate(m, events, settings, now) is not None:
            continue
        amount = _amount(q, "x")
        x = amount.value
        if not amount.scaled or _label(">" + (m.group_item_title or "").strip()) != (OVER, x, None):
            continue
        members.append((x, m))
        ends.append(end)
    if not members or max(ends) - min(ends) > LADDER_MIN_GAP or len({x for x, _ in members}) != len(members):
        return None
    members.sort(key=lambda xm: xm[0])
    return AboveList(event, text, source, min(ends), members), key


# ---------------------------------------------------------------------------- season stats


@dataclass(frozen=True)
class _StatFamily:
    """One season total asked at thresholds in a player's event and in a list of players (rule
    6). ``question``: groups ``who``, ``n``, ``stat``, ``season``; ``rules``: the whole rules
    text (``_norm``), the same groups plus ``cutoff``, where ``who`` may be ``listed`` (then the
    group label names the player); ``generic``: what an event's own description writes for the
    threshold; ``whole``: the stats counted in whole numbers (matched in full: "yards per carry"
    or "air yards" are not)."""

    name: str
    question: re.Pattern[str]
    rules: re.Pattern[str]
    listed: str
    generic: str
    whole: re.Pattern[str]


_STAT_N = r"(?P<n>\d{1,3}(?:,\d{3})+(?:\.\d+)?|\d+(?:\.\d+)?)"


def _stat_rules(text: str) -> re.Pattern[str]:
    """A whole rules text as a pattern: literal but for ``{WHO}`` (the player, or the family's
    "listed" phrase; later mentions must repeat it), ``{STAT}``, ``{SEASON}``, ``{N}``,
    ``{CUTOFF}``, ``{THIS}`` ("this market" / "the associated market", one of them throughout),
    ``{EITHER}`` (one of the two, on its own: the lists write "the associated market" but "this
    market" in the 50-50 sentence) and one optional paragraph in ``[[...]]``."""
    rx = re.escape(" ".join(text.split()))
    rx = re.sub(r"\\\[\\\[(.*?)\\\]\\\]\\? ?", lambda m: "(?:" + m.group(1) + " )?", rx)
    for name, first in (("WHO", r"(?P<who>[^,;:?!]+?)"), ("STAT", r"(?P<stat>[a-z]+(?: [a-z]+){0,2})"),
                        ("SEASON", r"(?P<season>\d{4}-\d{2})"), ("THIS", r"(?P<this>this market|the associated market)"),
                        ("N", _STAT_N), ("CUTOFF", r"(?P<cutoff>[A-Z][a-z]+ \d{1,2}, \d{4}, \d{1,2}:\d{2} [AP]M ET)")):
        token = re.escape("{" + name + "}")
        rx = rx.replace(token, first, 1).replace(token, f"(?P={name.lower()})")
    return re.compile(rx.replace(re.escape("{EITHER}"), "(?:this market|the associated market)"))


_STAT_FAMILIES: tuple[_StatFamily, ...] = (
    _StatFamily(
        "nfl regular season stat",
        re.compile(r"Will (?P<who>[^?]+?) have " + _STAT_N + r"\+ (?P<stat>[a-z]+(?: [a-z]+){0,2}) in the "
                   r"(?P<season>\d{4}-\d{2}) NFL regular season\?"),
        _stat_rules(
            "This market will resolve to Yes if the number of {STAT} {WHO} records during the {SEASON} NFL regular "
            "season equals or exceeds {N}. Otherwise, {THIS} will resolve to No. [[Only regular season games count. "
            "Playoff games, including Wild Card, Divisional, Conference Championship, and Pro Football Championship "
            "games, do not count.]] If {WHO} does not play in the {SEASON} NFL regular season for any reason, {THIS} "
            "will resolve to No. If the {SEASON} NFL regular season is shortened, truncated, or ends early for any "
            "reason, the outcome shall be determined using available official data for completed games. If the "
            "{SEASON} NFL regular season is cancelled, postponed after {CUTOFF}, or it cannot be determined how many "
            "{STAT} {WHO} recorded within that timeframe, {EITHER} will resolve to 50-50. The resolution source for "
            "this market will be official information from the NFL; however, a consensus of credible reporting may "
            "also be used."),
        "the listed player",
        "the listed number",
        re.compile(r"(?:rushing|receiving|passing) (?:yards|touchdowns)|receptions"),
    ),
)
STAT_NAME_NOTE = ("the events are taken to speak of the same player because they give the same name, stat and "
                  "season; nothing else in their texts identifies the player")
STAT_END_NOTE = ("the markets' end dates differ by more than 12 hours; all their rules count the whole regular season "
                 "with the same cut-off, so the link assumes none is resolved on a partial count")
STAT_EARLY_NOTE = ("these markets can be resolved as soon as a threshold is reached; an official stat correction after "
                   "one of them has resolved could leave two markets settled on different totals")
STAT_END_BEFORE = timedelta(days=21)  # a member's end date may lie this long before the rules' cut-off ...
STAT_END_AFTER = timedelta(hours=36)  # ... and this long after it; anything else is not the market the text describes
_STAT_WHO = re.compile(r"[A-Z]")
_STAT_NOT_A_NAME = re.compile(r"^(?:the|this|that|these|those|a|an|any|each|every|either|his|her|their|its|he|she|they|"
                              r"it|who|which|some|one)\s", re.IGNORECASE)


@dataclass(frozen=True)
class Stat:
    """One "the player's season total equals or exceeds ``n``" market. ``key``: family, player,
    stat, season, cut-off and resolution source field - equal keys are the same number;
    ``level``: the threshold as the count sees it (9.5 and 10 are both 10 for a stat counted in
    whole numbers); ``eligible``: it may be linked (rule 6) - a market that only parses still
    counts when thresholds are compared for duplicates."""

    market: Market
    key: tuple[str, ...]
    n: Decimal
    level: Decimal
    end: datetime | None
    eligible: bool


def _stat_cutoff(text: str) -> datetime | None:
    """"January 26, 2027, 11:59 PM ET" as UTC (Eastern standard time; an hour of daylight time
    does not matter to the bounds it is used for)."""
    try:
        return datetime.strptime(text, "%B %d, %Y, %I:%M %p ET").replace(tzinfo=UTC) + timedelta(hours=5)
    except ValueError:
        return None


def read_stat(m: Market, event: Event, events: Mapping[str, Event], settings: Settings, now: datetime) -> Stat | None:
    """The season-stat statement market ``m`` makes (rule 6), None if its question, rules and
    label are not a family's. ``Stat.eligible`` says whether it may be linked."""
    question = " ".join((m.question or "").replace("’", "'").split())
    text = _norm(m.description)
    for family in _STAT_FAMILIES:
        q = family.question.fullmatch(question)
        r = family.rules.fullmatch(text) if q is not None else None
        if q is None or r is None:
            continue
        who, stat = q["who"], q["stat"]
        if not _STAT_WHO.match(who) or _STAT_NOT_A_NAME.match(who) or _POINTER.search(who):
            return None  # "the featured player", "the player in the title": a pointer, not a name
        label = " ".join((m.group_item_title or "").replace("’", "'").split())
        if r["who"] == family.listed:
            if label != who:  # the list's label is the player the rules call "the listed player"
                return None
        elif (r["who"] != who or who not in " ".join((event.title or "").replace("’", "'").split())
              or label not in (f"{q['n']}+ {stat}", f"{q['n']}+ {stat.replace('touchdowns', 'TDs')}")):
            return None  # the player's own event names the player in its title
        if (r["stat"], r["season"], r["n"]) != (stat, q["season"], q["n"]):
            return None
        n = Decimal(q["n"].replace(",", ""))
        level = n.to_integral_value(rounding="ROUND_CEILING") if family.whole.fullmatch(stat) else n
        key = (family.name, who, stat, q["season"], r["cutoff"], _norm(m.resolution_source))
        end, cutoff = _parse_iso(m.end_date), _stat_cutoff(r["cutoff"])
        # a player's event carries its markets' rules with "the listed number" for the threshold
        generic = text[:r.start("n")] + family.generic + text[r.end("n"):]
        eligible = (
            not m.neg_risk and not event.neg_risk and not m.clarifications
            and end is not None and cutoff is not None
            and cutoff - STAT_END_BEFORE <= end <= cutoff + STAT_END_AFTER
            and price_candidate(m, events, settings, now) is None
            and _norm(event.description) in ("", text, generic, _norm(event.title)))
        return Stat(m, key, n, level, end, eligible)
    return None


def _stat_links(members: Sequence[Stat], events: Mapping[str, Event], max_size: int,
                stats: Counter[str]) -> Relationship | None:
    """The relationship linking the eligible season-stat markets of ``members`` (one key, every
    market that parses to it) across events: every neighbouring pair by threshold whose markets
    sit in different events."""
    if len({(s.market.event_id, s.n) for s in members}) != len(members):
        stats["stat_duplicate_threshold"] += 1  # one event asks the same threshold twice: two players of one name?
        return None
    ordered = sorted((s for s in members if s.eligible),
                     key=lambda s: (s.level, s.n, s.market.event_id, s.market.condition_id))
    cons: list[tuple[str, list[str]]] = []
    used: dict[str, Stat] = {}
    forms: Counter[str] = Counter()
    for low, high in zip(ordered, ordered[1:], strict=False):
        if low.market.event_id == high.market.event_id:
            continue  # the code ladder of that event
        if low.level == high.level:
            cons.append(("{0} <-> {1}", [low.market.condition_id, high.market.condition_id]))
            forms["stat_equal"] += 1
        else:
            cons.append(("{0} -> {1}", [high.market.condition_id, low.market.condition_id]))
            forms["stat_implication"] += 1
        used[low.market.condition_id] = low
        used[high.market.condition_id] = high
    if not cons:
        return None
    if len(used) > max_size:
        stats["stat_too_large"] += 1
        return None
    stats.update(forms)
    family, who, stat, season, cutoff, _ = ordered[0].key
    chain = [s for s in ordered if s.market.condition_id in used]
    n_events = len({s.market.event_id for s in chain})
    notes = [STAT_NAME_NOTE, STAT_EARLY_NOTE]
    ends = [s.end for s in chain if s.end is not None]
    if max(ends) - min(ends) > LADDER_MIN_GAP:
        notes.append(STAT_END_NOTE)
    whole = any(s.level != s.n for s in chain)
    reasoning = (
        f"Code season-stat link ({family}): every market asks whether {who}'s {stat} in the {season} regular season "
        f"equal or exceed its threshold, under one rules template in {n_events} events (the player named, or \"the "
        f"listed player\" with the player as the market's label; cut-off {cutoff}). A total that reaches a higher "
        "threshold reaches every lower one"
        + (f"; {stat} are counted in whole numbers, so a threshold of N - 0.5 and one of N are the same" if whole
           else "") + ". The cases the rules send to No (the player does not play) or 50-50 (season cancelled or "
        "postponed, total not determinable) are worded identically in every event.")
    return _relationship(
        f"{who}: {stat}, {season} season, thresholds in {n_events} events", reasoning, [s.market for s in chain],
        cons, events, {"kind": "season_stat", "family": family, "player": who, "stat": stat, "season": season,
                       "cutoff": cutoff, "thresholds": {s.market.condition_id: _num(s.n) for s in chain}}, notes)


# ---------------------------------------------------------------------------- day's extremes

DAY_READ_NOTE = ("the two events are resolved one by one from the same observations; a correction the source "
                 "publishes between the two reads, or the rules' erroneous-data clause applied to one of them, "
                 "could give them different data")
_DAY_QUESTION = re.compile(
    r"Will the (?P<kind>highest|lowest) temperature in (?P<place>[^?]+?) be (?P<bracket>\S(?:[^?]*\S)?) "
    r"on (?P<day>[A-Z][a-z]+ \d{1,2}(?:, \d{4})?)\?")
_DAY_DEG = r"(-?\d+)°(?P<unit>[CF])"
_DAY_BRACKETS = (
    ("below", re.compile(rf"{_DAY_DEG} or below")),
    ("above", re.compile(rf"{_DAY_DEG} or higher")),
    ("range", re.compile(r"between (-?\d+)-(-?\d+)°(?P<unit>[CF])")),
    ("one", re.compile(_DAY_DEG)),
)
_DAY_PHRASE = "{kind} temperature"
# words that could make the two texts differ in meaning outside the phrase that is swapped
_DAY_WORDS = re.compile(r"\b(?:highest|lowest|high|low|maxim\w*|minim\w*|max|min|peak|warmest|coldest|coolest)\b",
                        re.IGNORECASE)
_DAY_FALLBACK = re.compile(r"will resolve to the lowest bracket", re.IGNORECASE)


@dataclass(frozen=True)
class DayBracket:
    """One "the day's highest (lowest) temperature is from ``lo`` to ``hi``" market, in whole
    degrees, both ends included; None is open."""

    market: Market
    lo: int | None
    hi: int | None
    eligible: bool = True  # a candidate market: it may be a member of a link


@dataclass(frozen=True)
class DayList:
    """One "highest" or "lowest" temperature event. ``key``: the rules text with the kind taken
    out, resolution source field, place, day and unit - a "highest" and a "lowest" list with
    equal keys speak of one station and day. ``brackets``: every market given, sorted;
    ``complete``: they are all the event has and run unbroken from an open bottom to an open
    top, so one of them always wins."""

    event: Event
    kind: str
    key: tuple[str, ...]
    brackets: tuple[DayBracket, ...]
    end: datetime
    complete: bool


def _day_bracket(text: str) -> tuple[int | None, int | None, str] | None:
    for form, pattern in _DAY_BRACKETS:
        m = pattern.fullmatch(text)
        if m is None:
            continue
        if form == "below":
            return None, int(m[1]), m["unit"]
        if form == "above":
            return int(m[1]), None, m["unit"]
        if form == "one":
            return int(m[1]), int(m[1]), m["unit"]
        lo, hi = int(m[1]), int(m[2])
        return (lo, hi, m["unit"]) if lo < hi else None
    return None


def read_day(event: Event, markets: Sequence[Market], events: Mapping[str, Event], settings: Settings,
             now: datetime) -> DayList | None:
    """The day's-extreme list of negRisk event ``event`` (rule 7), None if it is not one or any
    of its ``markets`` is not clearly covered."""
    if not event.neg_risk or event.neg_risk_augmented or len(markets) < 2:
        return None
    texts = {_norm(m.description) for m in markets}
    sources = {_norm(m.resolution_source) for m in markets}
    if len(texts) != 1 or len(sources) != 1 or any(m.clarifications for m in markets):
        return None
    text = next(iter(texts))
    if _norm(event.description) not in ("", text, _norm(event.title)):
        return None
    parsed: list[tuple[Market, int | None, int | None]] = []
    frames: set[tuple[str, str, str, str]] = set()
    for m in markets:
        q = _DAY_QUESTION.fullmatch(" ".join((m.question or "").split()))
        if q is None:
            return None
        bracket = _day_bracket(q["bracket"])
        label = " ".join((m.group_item_title or "").split())
        if bracket is None or _day_bracket(label if "-" not in label[1:] or "or" in label
                                           else f"between {label}") != bracket:
            return None
        frames.add((q["kind"], q["place"], q["day"], bracket[2]))
        parsed.append((m, bracket[0], bracket[1]))
    if len(frames) != 1:
        return None
    kind, place, day, unit = next(iter(frames))
    phrase = _DAY_PHRASE.format(kind=kind)
    rest = _DAY_FALLBACK.sub(" ", text.replace(phrase, "{X}"))
    if phrase not in text or _DAY_WORDS.search(rest):
        return None  # the text says more about a highest or lowest than the phrase that is swapped
    ordered = sorted(parsed, key=lambda b: (b[1] is not None, b[1] or 0, b[2] is None, b[2] or 0))
    for (_, _, hi), (_, lo, _) in zip(ordered, ordered[1:], strict=False):
        if hi is None or lo is None or lo <= hi:
            return None  # two brackets of one event overlap, or two are open on one side
    ends = {m.end_date for m in markets}
    end = _parse_iso(next(iter(ends))) if len(ends) == 1 else None
    if end is None:
        return None
    # Unlike the other links, a member may be past its end date: these events carry noon UTC of
    # the observation day there, hours before the day is over, and trade until they are resolved.
    members = tuple(DayBracket(m, lo, hi, candidate_market(m, settings) and not (m.is_other or m.is_placeholder))
                    for m, lo, hi in ordered)
    complete = (
        {m.condition_id for m in markets} == set(event.market_condition_ids)
        and ordered[0][1] is None and ordered[-1][2] is None
        and all(hi is not None and lo == hi + 1 for (_, _, hi), (_, lo, _) in zip(ordered, ordered[1:], strict=False)))
    key = (text.replace(phrase, "{X}"), next(iter(sources)), place, day, unit)
    return DayList(event, kind, key, members, end, complete)


def _day_links(high: DayList, low: DayList, events: Mapping[str, Event], max_size: int,
               stats: Counter[str]) -> list[Relationship]:
    """The relationships between the "highest" and the "lowest" list of one station and day
    (module docstring): per cut one at_most_one, and one "top" and one "bottom" implication
    against a complete list."""
    _, place, day, unit = high.key[1:]
    same = (f"Code day's-extremes link: the two events ask for the highest and for the lowest temperature in {place} "
            f"on {day}, under one rules text apart from the words \"highest temperature\" / \"lowest temperature\" "
            "(same station, same observations, same rounding to whole degrees, same resolution source and end "
            "date). The day's highest value cannot lie below its lowest")
    rels: list[Relationship] = []

    def add(form: str, cut: int, title: str, why: str, members: Sequence[DayBracket],
            cons: list[tuple[str, list[str]]]) -> None:
        if len(members) > max_size:
            stats["day_too_large"] += 1
            return
        rels.append(_relationship(
            f"{place}, {day}: {title}", f"{same}{why}", [b.market for b in members], cons, events,
            {"kind": "day_extremes", "form": form, "place": place, "day": day, "unit": unit, "cut": cut,
             "events": {"highest": high.event.event_id, "lowest": low.event.event_id},
             "brackets": {b.market.condition_id: [b.lo, b.hi] for b in members}}, [DAY_READ_NOTE]))
        stats[f"day_{form}"] += 1

    def ids(brackets: Sequence[DayBracket]) -> list[str]:
        return [b.market.condition_id for b in brackets]

    def implication(form: str, cut: int, title: str, why: str, left: Sequence[DayBracket],
                    right: Sequence[DayBracket]) -> None:
        """(one of ``left``) -> (one of ``right``), each side with its own partition so that the
        relationship stands alone; bracket by bracket when the whole is too large to write."""
        parts = [left] if len(left) + len(right) <= max_size else [[b] for b in left]
        for part in parts:
            add(form, cut, title, why, [*part, *right],
                [(f"{_or(len(part), 0)} -> {_or(len(right), len(part))}", ids([*part, *right])),
                 *_at_most_one(ids(part)), *_at_most_one(ids(right))])

    highs = [b for b in high.brackets if b.eligible]
    lows = [b for b in low.brackets if b.eligible]
    # exclusion: "highest is k or below" against "lowest is above k"
    groups = [(k, [b for b in highs if b.hi is not None and b.hi <= k], [b for b in lows if b.lo is not None and b.lo > k])
              for k in sorted({b.hi for b in highs if b.hi is not None})]
    groups = [g for g in groups if g[1] and g[2]]
    sets = [frozenset(ids([*below, *above])) for _, below, above in groups]
    for i, (k, below, above) in enumerate(groups):
        if any(sets[i] < other for other in sets):
            continue  # a larger cut says the same and more
        add("exclusion", k, f"highest temperature {k}°{unit} or below against lowest temperature above {k}°{unit}",
            f", so \"highest is {k}°{unit} or below\" and \"lowest is above {k}°{unit}\" cannot both hold; the brackets "
            "on each side exclude each other through their event's negRisk partition. When no data is published both "
            "events resolve to their lowest bracket, and a lowest bracket of the \"lowest\" event has no lower bound, "
            "so it is in no link.", [*below, *above], _at_most_one(ids([*below, *above])))
    whole = (" The implied list is read whole and its brackets run unbroken in whole degrees from an open bottom to "
             "an open top, and the rules resolve it to the bracket that contains the value (to its lowest bracket "
             "when no data is published), so one of its brackets always wins.")
    # top: a "lowest" bracket above k wins -> a "highest" bracket above k wins (k ends a "highest" bracket)
    if high.complete:
        seen: set[frozenset[str]] = set()
        for k in sorted({b.hi for b in high.brackets if b.hi is not None}, reverse=True):
            left = [b for b in lows if b.lo is not None and b.lo > k]
            right = [b for b in high.brackets if b.lo is not None and b.lo > k]
            if not left or frozenset(ids(left)) in seen or not all(b.eligible for b in right):
                continue  # the same "lowest" brackets imply a smaller set at a larger cut
            seen.add(frozenset(ids(left)))
            implication("top", k, f"lowest temperature above {k}°{unit} implies highest temperature above {k}°{unit}",
                        f", so when the lowest is above {k}°{unit} the highest is too.{whole}", left, right)
    # bottom: a "highest" bracket at or below j wins -> a "lowest" bracket at or below j wins (j ends a "lowest" bracket)
    if low.complete:
        seen = set()
        for j in sorted({b.hi for b in low.brackets if b.hi is not None}):
            left = [b for b in highs if b.hi is not None and b.hi <= j]
            right = [b for b in low.brackets if b.hi is not None and b.hi <= j]
            if not left or frozenset(ids(left)) in seen or not all(b.eligible for b in right):
                continue  # the same "highest" brackets imply a smaller set at a smaller cut
            seen.add(frozenset(ids(left)))
            implication("bottom", j,
                        f"highest temperature {j}°{unit} or below implies lowest temperature {j}°{unit} or below",
                        f", so when the highest is {j}°{unit} or below the lowest is too.{whole}", left, right)
    return rels


# ---------------------------------------------------------------------------- places of one ranking

PLACE_READ_NOTE = ("the two events are resolved one by one from the same ranking; a correction of the ranking "
                   "between the two resolutions could let them disagree")
_PLACE_ORDINALS = {"first": 1, "second": 2, "third": 3, "fourth": 4, "fifth": 5, "sixth": 6, "seventh": 7,
                   "eighth": 8, "ninth": 9, "tenth": 10}
_PLACE_ORD = "|".join(_PLACE_ORDINALS)
# the words of a question that give the place: (pattern, kind, fixed place); "at" = exactly place n,
# "top" = one of the first n; without a fixed place the pattern's group "n" or "w" gives it
_PLACE_PHRASES: tuple[tuple[re.Pattern[str], str, int | None], ...] = (
    (re.compile(r"\bfinish (?P<n>\d{1,2})(?:st|nd|rd|th) in\b"), "at", None),
    (re.compile(rf"\bbe the (?P<w>{_PLACE_ORD})-best\b"), "at", None),
    (re.compile(r"\bbe the #(?P<n>\d{1,2})(?=\s)"), "at", None),
    (re.compile(r"\bfinish as a top-(?P<n>\d{1,2})\b"), "top", None),
    (re.compile(r"\bfinish in the top (?P<n>\d{1,2}) of\b"), "top", None),
    (re.compile(r"\bUEFA (?P<c>Champions|Europa|Conference) League\b"), "slot", None),
)
# "Will X win ..." / "be runner-up in ..." are not read here but as league places (``_league_place``), for listed
# league seasons only: where a final or two tournaments a year decide the champion, "champion" and "second-place
# finisher" under one rules template can be two rankings (review of rule 8).
# "slot": one of several competitions of which an entity is allocated to one (the rules must say so)
_PLACE_SLOTS = ("champions", "europa", "conference")
_PLACE_SLOT_C = r"(?:champions|europa|conference)"
# The one rules template of the competition lists, whole (quotes dropped by ``_norm``). Only the league, the two
# seasons, the cut-off and the routes a competition has may vary: a text with any other sentence is not read.
_PLACE_SLOT_TEMPLATE = re.compile(
    r"this market will resolve to yes if the listed (?P<who>team|club) earns a place in the (?P<ns>\d{4}-\d{2}) uefa "
    r"(?P<c>champions|europa|conference) league through the (?P<ps>\d{4}-\d{2}) (?P<l>[^.,;]{2,60}?) season"
    r"(?: or by winning a (?P=ps) uefa club competition)?\. "
    r"qualifying routes that count include the team's final (?P=ps) (?P=l) league position(?:,| or) winning a domestic "
    r"cup competition that carries a (?P=ns) uefa (?P=c) league place"
    rf"(?:,? and earning a (?P=ns) uefa (?P=c) league place by winning the (?P=ps) uefa {_PLACE_SLOT_C} league"
    rf"(?: or {_PLACE_SLOT_C} league)*)?\. "
    r"otherwise, this market will resolve to no\. "
    r"resolution is based on the competition to which the listed (?P=who) is allocated by the final (?P=ps) (?P=l) "
    r"standings, the (?P=ps) domestic cup results, and the (?P=ps) uefa competition winners\. "
    r"a place obtained by playing and advancing through the uefa qualifying rounds held after the domestic season does "
    r"not count, and movement between competitions caused by those qualifying rounds has no bearing on resolution\. "
    r"once it becomes mathematically impossible for the listed (?P=who) to earn a (?P=ns) uefa (?P=c) league place by "
    r"these routes, the associated market will immediately resolve to no\. "
    r"if the (?P=ps) (?P=l) season is cancelled or postponed past (?P<cut>[a-z]+ \d{1,2}, \d{4}, 11:59 pm et) such that "
    r"the (?P=ns) uefa (?P=c) league places cannot be determined, this market will resolve to no\. "
    r"the resolution source for this market will be official information from uefa and/or (?:the )?(?P=l); however, a "
    r"consensus of credible reporting may also be used\.", re.IGNORECASE)
PLACE_SLOT_NOTE = ("a club moved to another competition by a UEFA ruling after the season, or one market resolved "
                   "before a final that moves the club up, could let both markets resolve Yes")
PLACE_DATES_NOTE = ("the two events have different cut-off or end dates: one of them can be resolved, or voided by "
                    "its cut-off, while the other is still open")
# League place lists: "win the <season> <league>" (place 1), "be runner-up in ..." (2) and "finish Nth in ..." (N).
# Read only for a league season of ``_PLACE_TABLE_LEAGUES`` and only when the rules text is, whole, one of the
# templates of ``_PLACE_LEAGUE_TEXTS`` (quotes dropped by ``_norm``); two lists may differ in their cut-off and end dates only.
_PLACE_LEAGUE_Q = re.compile(
    r"Will \{E\} (?P<p>(?P<win>win)|(?P<ru>be runner-up in)|finish (?P<nth>(?P<n>\d{1,2})(?:st|nd|rd|th)) in) the "
    r"(?P<s>\d{4}(?:-\d{2})?) (?P<l>.+)\?", re.IGNORECASE)
_PLACE_LEAGUE_CUT = r"(?P<cut>[a-z]+ \d{1,2}, \d{4}, 11:59 pm et)"
# form -> (template, the only place it is written for or None); <L> league, <S> season, <N> "3rd", <CUT> cut-off
_PLACE_LEAGUE_TEXTS: Mapping[str, tuple[tuple[str, int | None], ...]] = {
    "win": ((
        "This market will resolve to Yes if the listed club is determined as the champion of the <L> for the <S> "
        "season. Otherwise, it will resolve to No. If at any point it becomes impossible for a listed participant to "
        "be named as the champion of <L> for the <S> season per the rules of <L> (e.g., the participant is "
        "eliminated), the corresponding market will resolve to No. If multiple teams are declared winners, this "
        "market will resolve in favor of the team whose listed name comes first alphabetically. If this event is "
        "cancelled, postponed after <CUT>, or a champion has not been declared within this timeframe, this market "
        "will resolve to Other. The resolution source will be official information from the <L>; however, a "
        "consensus of credible reporting may also be used.", None),),
    "ru": ((
        "This market will resolve to Yes if the listed club is determined as the runner-up of the <L> for the <S> "
        "season. Otherwise, it will resolve to No. If at any point it becomes impossible for a listed participant to "
        "finish as runner-up of <L> for the <S> season per the rules of <L> (e.g., the participant is eliminated), "
        "the corresponding market will resolve to No. If multiple teams are declared as second-place finishers, this "
        "market will resolve in favor of the team whose listed name comes first alphabetically. If this event is "
        "cancelled, postponed after <CUT>, or a runner-up has not been declared within this timeframe, this market "
        "will resolve to Other. The resolution source will be official information from the <L>; however, a "
        "consensus of credible reporting may also be used.", None),),
    "nth": ((
        "This market will resolve to Yes if the listed team finishes <N> in the <S> <L>. Otherwise, the associated "
        "market will resolve to No. If at any point it becomes impossible for the listed team to finish <N> in the "
        "<S> <L>, the associated market will resolve to No. If the <S> <L> season is cancelled, postponed after "
        "<CUT>, or there is otherwise no <N> place team declared within that timeframe, this market will resolve to "
        "Other. The resolution source for this market will be official information from <L>; however, a consensus "
        "of credible reporting may also be used.", None), (
        "This market will resolve to Yes if the listed team finishes <N> in the final standings of the <S> <L> "
        "season. Otherwise, it will resolve to No. In the event of a tie, this market will resolve to the team "
        "officially recognized by <L> as finishing in third place. If multiple teams are officially awarded third "
        "place, the market will resolve to the team whose listed name comes first alphabetically. If at any point it "
        "becomes impossible for the listed club to finish <N> in the <S> <L> season, the market will resolve to No. "
        "If the <S> <L> season is cancelled, postponed after <CUT>, or there is otherwise no <N> place team declared "
        "within that timeframe, this market will resolve to Other. The primary resolution source will be official "
        "information from <L>. A consensus of credible reporting may also be used.", 3)),
}
# League seasons (names as the questions write them, case-folded) in which ONE final table gives every club one
# place and its first club is the champion: no play-off or final that can give the title to anyone but the first
# of that table, no two tournaments in a season. Leagues that split into a championship and a relegation group but
# end in one ranking are in, and so is Serie A (its one-match tie-break between clubs level at the top sets places
# 1 and 2 of the one table). A season is added by hand, after its format is checked; a league or season not here
# is left to the proposers (A-League, MLS, NWSL, USL, Liga MX, Colombia, Costa Rica, Guatemala, Peru, Uruguay,
# Venezuela, Primera B of Chile: play-offs or two tournaments; Egypt, Bulgaria, Serbia 2026-27, Uzbekistan 2026:
# format not certain - the last two by a review of this list).
_PLACE_TABLE_LEAGUES: Mapping[str, frozenset[str]] = {
    **{league: frozenset(["2026-27"]) for league in (
        "2. bundesliga", "bundesliga", "croatian hnl", "eredivisie", "j2 league", "japan j. league", "laliga",
        "ligue 1", "ligue 2", "morocco botola pro", "nb i (hungary)", "premier league", "primeira liga",
        "saudi professional league", "serie a", "slovenian prvaliga", "south africa premiership", "süper lig",
        "ukrainian premier league",
        # one final ranking after a split into groups
        "austrian bundesliga", "chance liga (czechia)", "denmark superliga", "romania superliga",
        "scottish premiership", "slovak niké liga", "swiss super league")},
    **{league: frozenset(["2026"]) for league in (
        "allsvenskan (sweden)", "brazil série a", "chile primera", "k league 2", "k-league")},
}
PLACE_LEAGUE_NOTE = ("the link rests on the code's hand-kept list of leagues whose season ends in one final table "
                     "with its first club as champion; a final that decides the title, or a change of format, would "
                     "break it")
PLACE_EARLY_NOTE = ("a market resolved early, once its place was mathematically certain, followed by a points "
                    "deduction or a stripped title - or joint champions in a curtailed season - could let both resolve "
                    "Yes")
# a number or ordinal that differs next to one of these words is a date, a round or a tie-break, not the place
_PLACE_NOT_A_PLACE = frozenset(
    ["january", "february", "march", "april", "may", "june", "july", "august", "september", "october", "november", "december", "week", "weeks", "round", "rounds", "through", "day", "days", "matchday", "leg", "half", "stage", "phase", "criterion", "tie-break", "tiebreak", "tiebreaker", "season", "quarter"])
_PLACE_TIE = frozenset(["tie", "ties", "tied"])
# words in which the rules texts of two places of one ranking may differ (next to the place's own number)
_PLACE_TEXT_WORDS = frozenset(
    ["a", "an", "as", "be", "each", "event", "finish", "finishes", "finisher", "finishers", "in", "market", "named",
     "place", "places", "the", "this", "highest", "top"]
) | frozenset(_PLACE_ORDINALS) | frozenset(f"{w}-{x}" for w in _PLACE_ORDINALS for x in ("place", "highest", "best"))
_PLACE_SAYS = _PLACE_TEXT_WORDS - frozenset(
    ["a", "an", "as", "be", "each", "event", "finish", "finishes", "finisher", "finishers", "in", "market", "named",
     "place", "places", "the", "this"])
_PLACE_NUMBER = re.compile(r"(?:#|top-)?(\d{1,2})(?:st|nd|rd|th)?")
_PLACE_STRIP = ".,;:!?\"'()[]“”‘’"
PLACE_MIN_FRAME_WORDS = 4  # the question's words next to the label and the place phrase


@dataclass(frozen=True)
class PlaceList:
    """One event read as "who is at place n" (kind "at") or "who is in the first n" (kind "top")."""

    event: Event
    kind: str  # "at", "top", or "slot" (allocated to competition number n of ``_PLACE_SLOTS``)
    n: int
    phrase: str  # the place in the question's words
    key: tuple[str, str, str]  # question sentence with label and place blanked, resolution source, end date
    words: tuple[str, ...]  # the rules text in lower-case words, the label blanked
    members: Mapping[str, Market]  # label (case-folded) -> market, candidates only
    # what a whole rules template was filled with: "slot" (who, season, season played, league, cut-off); league
    # places ("league", league, season, cut-off); None for lists compared word by word
    template: tuple[str, ...] | None = None

    @property
    def group(self) -> tuple[str, ...]:
        """Only lists with the same group can be places of one ranking."""
        if self.template is None:
            return self.key
        if self.kind == "slot":
            return ("slot", self.key[0], self.key[1], *self.template[:4])
        return self.template[:3]


def _league_place(sentence: str, text: str) -> tuple[int, tuple[int, int], tuple[str, ...]] | None:
    """(place, where the question names it, template filling) of a league place list (``_PLACE_LEAGUE_TEXTS``),
    None if the question is not one, its league season is not listed or the rules text is not the template."""
    q = _PLACE_LEAGUE_Q.fullmatch(sentence)
    if q is None or q["s"] not in _PLACE_TABLE_LEAGUES.get(q["l"].casefold(), ()):
        return None
    form = "win" if q["win"] else "ru" if q["ru"] else "nth"
    n = 1 if q["win"] else 2 if q["ru"] else int(q["n"])
    for plain, only in _PLACE_LEAGUE_TEXTS[form]:
        if only is not None and n != only:
            continue
        pattern = re.escape(plain)
        for token, value in (("<L>", re.escape(q["l"])), ("<S>", re.escape(q["s"])),
                             ("<N>", re.escape(q["nth"] or "")), ("<CUT>", _PLACE_LEAGUE_CUT)):
            pattern = pattern.replace(token, value)
        filled = re.fullmatch(pattern, text, re.IGNORECASE)
        if filled is not None:
            return n, q.span("p"), ("league", q["l"].casefold(), q["s"], filled["cut"].casefold())
    return None


def read_place(event: Event, markets: Sequence[Market], events: Mapping[str, Event], settings: Settings,
               now: datetime) -> PlaceList | None:
    """The place list of ``event`` (rule 8), None if it is not one or any of its ``markets`` is
    not clearly covered."""
    listed = [m for m in markets if not (m.is_other or m.is_placeholder)]
    if len(listed) < 2 or any(m.clarifications for m in listed):
        return None
    sources = {_norm(m.resolution_source) for m in listed}
    ends = {m.end_date for m in listed}
    if len(sources) != 1 or not ends or any(_parse_iso(end) is None for end in ends):
        return None
    sentences: set[str] = set()
    texts: set[str] = set()
    members: dict[str, Market] = {}
    for m in listed:
        label = " ".join((m.group_item_title or "").split())
        question = " ".join((m.question or "").split())
        at = question.casefold().find(label.casefold()) if label else -1
        if at < 0 or label.casefold() in members or question.casefold().count(label.casefold()) != 1:
            return None
        sentences.add(question[:at] + "{E}" + question[at + len(label):])
        texts.add(_norm(m.description).replace(_norm(label), "{E}"))
        members[label.casefold()] = m
    whole = {_norm(m.description) for m in listed}
    if len(whole) == 1:
        texts = whole  # one text for every market: a label inside it (a tie-break example) is no entity
    if len(sentences) != 1 or len(texts) != 1:
        return None
    sentence, text = next(iter(sentences)), next(iter(texts))
    if _norm(event.description) not in ("", _norm(event.title)) and \
            _norm(event.description) not in {_norm(m.description) for m in listed}:
        return None  # the event says something its markets' rules do not
    template: tuple[str, ...] | None = None
    league = _league_place(sentence, text)
    if league is not None:
        kind = "at"
        n, span, template = league
    else:
        found = [(pattern, kind, fixed, m) for pattern, kind, fixed in _PLACE_PHRASES
                 for m in pattern.finditer(sentence)]
        if len(found) != 1:
            return None
        _, kind, fixed, match = found[0]
        groups = match.groupdict()
        span = match.span()
        if kind == "slot":
            filled = _PLACE_SLOT_TEMPLATE.fullmatch(text)
            if filled is None or filled["c"].casefold() != groups["c"].casefold() or filled["ns"] == filled["ps"] \
                    or filled["ns"] not in sentence:
                return None  # not the template, about another competition, or another season than the question's
            n = _PLACE_SLOTS.index(groups["c"].casefold()) + 1
            template = tuple(filled[g].casefold() for g in ("who", "ns", "ps", "l", "cut"))
        else:
            n = fixed if fixed is not None else (int(groups["n"]) if groups.get("n") else _PLACE_ORDINALS[groups["w"]])
    if len(ends) != 1 and kind != "slot":
        return None  # only the competition lists may hold markets with different end dates: their template is whole
    frame = (sentence[:span[0]] + "{R}" + sentence[span[1]:]).casefold()
    if n < 1 or len(frame.replace("{e}", " ").replace("{r}", " ").split()) < PLACE_MIN_FRAME_WORDS:
        return None
    words = tuple(w for w in (x.strip(_PLACE_STRIP).casefold() for x in text.split()) if w)
    eligible = {label: m for label, m in members.items() if price_candidate(m, events, settings, now) is None}
    return PlaceList(event, kind, n, sentence[span[0]:span[1]], (frame, next(iter(sources)), ",".join(sorted(ends))),
                     words, eligible, template)


def _place_same_text(a: PlaceList, b: PlaceList) -> bool:
    """Whether the rules texts of ``a`` and ``b`` (lists of one kind) differ only in words that
    name their places, and in at least one of them (rule 8)."""
    if a.kind != b.kind:
        return False

    def counts(word: str) -> bool:
        return _PLACE_NUMBER.fullmatch(word) is not None or word.split("-")[0] in _PLACE_ORDINALS

    if a.kind == "slot":
        # two competitions: both texts are the one template, filled alike (league, seasons); the cut-off may differ
        return a.template is not None and b.template is not None and a.template[:4] == b.template[:4]
    if a.template is not None or b.template is not None:
        # two places of a listed league season: both texts are whole templates; the cut-off may differ
        return a.template is not None and b.template is not None and a.template[:3] == b.template[:3]

    def allowed(word: str, lst: PlaceList) -> bool:
        number = _PLACE_NUMBER.fullmatch(word)
        return word in _PLACE_TEXT_WORDS or (number is not None and int(number.group(1)) == lst.n)

    def is_place(lst: PlaceList, at: int) -> bool:
        """A differing number or ordinal at ``at`` stands where a place is named, not a date, a round or a tie."""
        near = lst.words[max(0, at - 2):at + 3]
        return not (_PLACE_NOT_A_PLACE.intersection(near)
                    or (lst.kind == "at" and _PLACE_TIE.intersection(lst.words[max(0, at - 4):at + 5])))

    def says(word: str) -> bool:
        return word in _PLACE_SAYS or _PLACE_NUMBER.fullmatch(word) is not None

    said = False
    for tag, i1, i2, j1, j2 in difflib.SequenceMatcher(None, a.words, b.words, autojunk=False).get_opcodes():
        if tag == "equal":
            continue
        left, right = a.words[i1:i2], b.words[j1:j2]
        if not all(allowed(w, a) for w in left) or not all(allowed(w, b) for w in right):
            return False
        if sum(map(counts, left)) != sum(map(counts, right)):
            return False  # a number or ordinal on one side only
        if not all(is_place(a, i) for i in range(i1, i2) if counts(a.words[i])) or \
                not all(is_place(b, j) for j in range(j1, j2) if counts(b.words[j])):
            return False
        said = said or any(says(w) for w in (*left, *right))
    return said


def _place_links(a: PlaceList, b: PlaceList, events: Mapping[str, Event], stats: Counter[str]) -> list[Relationship]:
    """The relationships between two place lists of one ranking (module docstring): one of two
    markets per entity listed, and a candidate, in both."""
    if a.kind != b.kind or a.n == b.n:
        return []  # two single places, two "first n", or two competitions: nothing is written across kinds
    if a.n > b.n:
        a, b = b, a
    nested = a.kind == "top"
    rels: list[Relationship] = []
    frame = a.key[0]
    for label in sorted(set(a.members) & set(b.members)):
        ma, mb = a.members[label], b.members[label]
        name = " ".join((ma.group_item_title or "").split())
        if a.kind == "slot":
            said = (f"Code place link: the two events list the same clubs for two UEFA competitions (\"{a.phrase}\" "
                    f"/ \"{b.phrase}\") - both rules texts are, whole, the one qualifier template, filled with the "
                    "same league and seasons. ")
        elif a.template is not None:
            said = (f"Code place link: the two events list the same clubs for two places of one league season "
                    f"(\"{a.phrase}\" / \"{b.phrase}\") - both rules texts are, whole, the league-place templates "
                    "for the same league and season, and the league is on the code's list of leagues decided by one "
                    "final table. ")
        else:
            said = (f"Code place link: the two events list the same entities for two places of one ranking - their "
                    f"questions are one sentence apart from the place (\"{a.phrase}\" / \"{b.phrase}\"), their "
                    "rules texts differ only in the words that name the place, and they have the same resolution "
                    "source field and end date. ")
        if nested:
            why = f"{name} in the first {a.n} ({a.phrase}) is in the first {b.n} ({b.phrase})."
            cons = [("{0} -> {1}", [ma.condition_id, mb.condition_id])]
        else:
            why = (f"{name} cannot be at both: " + (
                "both rules texts resolve on the one competition the club is allocated to." if a.kind == "slot"
                else "one final table gives a club one place." if a.template is not None
                else "one ranking gives an entity one place."))
            cons = _at_most_one([ma.condition_id, mb.condition_id])
        form = "nested" if nested else "exclusion"
        rels.append(_relationship(
            f"{name}: {a.phrase} against {b.phrase}", said + why, [ma, mb], cons, events,
            {"kind": "places", "form": form, "entity": name, "frame": frame,
             "events": [a.event.event_id, b.event.event_id],
             "places": {ma.condition_id: [a.kind, a.n], mb.condition_id: [b.kind, b.n]}},
            [PLACE_READ_NOTE,
             *([PLACE_SLOT_NOTE] if a.kind == "slot"
               else [PLACE_LEAGUE_NOTE, PLACE_EARLY_NOTE] if a.template is not None else []),
             *([PLACE_DATES_NOTE] if a.template is not None and b.template is not None
               and (a.template[-1], a.key[2]) != (b.template[-1], b.key[2]) else [])]))
        stats[f"place_{form}"] += 1
        if a.template is not None:
            stats["place_slot" if a.kind == "slot" else "place_league"] += 1
    return rels


# ---------------------------------------------------------------------------- nominee and winner lists

AWARD_NOTE = ("a winner who was not among the nominees when they were announced (added afterwards, nominations "
              "announced in parts, or an honorary or special award given outside the nominations) would break the "
              "link, and so would a nominee market resolved early on reporting that the announcement contradicts")
AWARD_PRACTICE_NOTE = ("the winner market's rules do not themselves require a nomination: that the winner is one of "
                       "the nominees is how the award works, not a rule of the market")
_AWARD_NOMINEE_Q = re.compile(r"Will (?P<x>.+) be nominated for (?P<r>.+)\?")
_AWARD_WINNER_Q = re.compile(r"Will (?P<x>.+) win (?P<r>.+)\?")
_AWARD_CUT = r"(?P<cut>[a-z]+ \d{1,2}, \d{4}, 11:59 pm et)"
_AWARD_NOT_NOMINATED = (
    r"(?: if an? (?P=noun) is not officially nominated for (?P<a2>[^.]+?) when the [^.]{1,60}? nominees are "
    r"announced, the corresponding market will immediately resolve to no\.)?")
# the source sentence, alone and last: nothing may follow "credible reporting may (also) be used."
_AWARD_SOURCE = (r" (?P<src>the (?:primary )?resolution source (?:for this market )?will be [^;]{1,300}; however, "
                 r"(?:a consensus of credible reporting may also be used|other credible reporting may be used)\.)")
# the introduction: who presents the award, then when its nominations and ceremony are scheduled - two sentences
_AWARD_INTRO = re.compile(
    r"the [^.;:]{3,60} are presented annually by [^.;:]{3,150}\. "
    r"for the [^.;:]{3,80}, nominations are scheduled (?:for|to be announced on) [a-z]+ \d{1,2}(?:, \d{4})?, "
    r"(?:and|followed by) the ceremony (?:for|on) [a-z]+ \d{1,2}, \d{4}\. ", re.IGNORECASE)
# words of a rule: none may stand in the introduction or in the source sentence
_AWARD_RULE_WORD = re.compile(
    r"\b(?:resolv\w*|market\w*|counts?|only|yes|no|not|unless|if|pays?|honorary|special|added|late|later)\b",
    re.IGNORECASE)
_AWARD_ORDINAL = re.compile(r"\d+(?:st|nd|rd|th)")
_AWARD_SAME_NOUN = frozenset(["record", "track"])  # the Grammys' Record of the Year: one recording, two words
# The whole rules text of a nominee market and of a winner market (quotes dropped by ``_norm``): an introduction
# without rules, the definition, the cut-off, the source. A text with any other sentence is not read.
_AWARD_NOMINEE_TEXT = re.compile(
    r"(?P<intro>.*?)this market will resolve to yes if the listed (?P<noun>[a-z]+(?: and [a-z]+)?) is nominated for "
    r"(?P<a>[^.]+?)\.(?: otherwise, this market will resolve to no\.)?" + _AWARD_NOT_NOMINATED +
    r" if, for any reason, no nominations are (?:announced|declared) by " + _AWARD_CUT +
    r", this market will resolve to no\.?" + _AWARD_SOURCE, re.IGNORECASE | re.DOTALL)
_AWARD_WINNER_TEXT = re.compile(
    r"(?P<intro>.*?)this market will resolve according to the listed (?P<noun>[a-z]+(?: and [a-z]+)?) "
    r"(?:who|that) wins (?P<a>[^.]+?)\." + _AWARD_NOT_NOMINATED +
    r" in case of a tie for the winner, this market will resolve in favor of the nominated (?P=noun) whose listed "
    r"(?:last name|name|title) comes first in alphabetical order\."
    r" if, for any reason, no winner is declared by " + _AWARD_CUT + r", this market will resolve to other\.?"
    + _AWARD_SOURCE, re.IGNORECASE | re.DOTALL)


def _name_words(text: str) -> tuple[str, ...]:
    """The letters and digits of a name, in words, case-folded, accents dropped ('"Rosé" (Artist)' = 'Rose - Artist')."""
    plain = "".join(c for c in unicodedata.normalize("NFKD", text) if not unicodedata.combining(c))
    return tuple(re.findall(r"[^\W_]+", plain.casefold()))


@dataclass(frozen=True)
class AwardList:
    """One event read as the nominee list or the winner list of an award (rule 9)."""

    event: Event
    form: str  # "nominee" or "winner"
    key: tuple[str, str, str]  # the award in the questions, the award in the rules, the introduction
    cut: str
    members: Mapping[tuple[str, ...], Market]  # name in words -> market, candidates only
    noun: str = ""  # what is listed: "film", "person", ...
    clause: bool = False  # the text resolves a market No when its name is not among the announced nominees


def _award_clause(award: str, clause: str) -> bool:
    """Whether the "not officially nominated for <clause>" sentence is about ``award``: the same
    words without the ceremony's number ("the 99th Academy Award for X" / "the Academy Award for
    X") or without its " at the ..." tail ("X at the 69th Annual GRAMMY Awards" / "X")."""
    words, short = award.casefold().split(), clause.casefold().split()
    without_number = [w for w in words if not _AWARD_ORDINAL.fullmatch(w)]
    return short == words or (len(without_number) == len(words) - 1 and short == without_number) \
        or short == award.casefold().split(" at the ")[0].split()


def _award_cut(cut: str) -> datetime | None:
    try:
        return datetime.strptime(cut.rsplit(",", 1)[0].strip(), "%B %d, %Y")
    except ValueError:
        return None


def read_award(event: Event, markets: Sequence[Market], events: Mapping[str, Event], settings: Settings,
               now: datetime) -> AwardList | None:
    """The nominee or winner list of ``event`` (rule 9), None if it is not one or any of its
    ``markets`` is not clearly covered."""
    listed = [m for m in markets if not (m.is_other or m.is_placeholder)]
    if len(listed) < 2 or any(m.clarifications for m in listed):
        return None
    first = " ".join((listed[0].question or "").split())
    form = "nominee" if _AWARD_NOMINEE_Q.fullmatch(first) else "winner"
    ask, template = ((_AWARD_NOMINEE_Q, _AWARD_NOMINEE_TEXT) if form == "nominee"
                     else (_AWARD_WINNER_Q, _AWARD_WINNER_TEXT))
    awards: set[str] = set()
    texts: set[str] = set()
    members: dict[tuple[str, ...], Market] = {}
    for m in listed:
        q = ask.fullmatch(" ".join((m.question or "").split()))
        if q is None or (form == "winner" and " be nominated for " in q.group(0)):
            return None
        name, label = _name_words(q["x"]), iter(_name_words(m.group_item_title or ""))
        words = iter(name)
        if not name or name in members or not all(w in words for w in label):
            return None  # no name, the same name twice, or a label that is not the question's name
        awards.add(q["r"].casefold())
        texts.add(_norm(m.description))
        members[name] = m
    if len(awards) != 1 or len(texts) != 1:
        return None
    text = next(iter(texts))
    if _norm(event.description) not in ("", _norm(event.title), text):
        return None  # the event says something its markets' rules do not
    filled = template.fullmatch(text)
    if filled is None or _AWARD_INTRO.fullmatch(filled["intro"]) is None \
            or _AWARD_RULE_WORD.search(filled["intro"]) or ". " in filled["src"] \
            or _AWARD_RULE_WORD.search(re.sub(r"(?i)^(the (?:primary )?resolution source) for this market", r"\1",
                                              filled["src"])):
        return None  # not the template, or an introduction or source sentence that carries a rule
    if filled["a2"] and not _award_clause(filled["a"], filled["a2"]):
        return None  # the "not nominated" clause is about another award
    if _award_cut(filled["cut"]) is None:
        return None
    eligible = {name: m for name, m in members.items() if price_candidate(m, events, settings, now) is None}
    return AwardList(event, form, (next(iter(awards)), filled["a"].casefold(), filled["intro"].casefold()),
                     filled["cut"].casefold(), eligible, filled["noun"].casefold(), bool(filled["a2"]))


def _award_links(nominees: AwardList, winners: AwardList, events: Mapping[str, Event], max_size: int,
                 stats: Counter[str]) -> list[Relationship]:
    """The relationships between an award's nominee list and its winner list (module docstring)."""
    rels: list[Relationship] = []
    step = max_size - 2
    first, last = _award_cut(nominees.cut), _award_cut(winners.cut)
    if first is None or last is None or first > last or first.year != last.year:
        return []  # two ceremonies, or a nominee cut-off after the winner's
    if nominees.noun != winners.noun and {nominees.noun, winners.noun} != _AWARD_SAME_NOUN:
        return []  # a list of films against a list of people
    chosen = ("The winner market resolves No for a name that is not among the announced nominees. "
              if winners.clause else
              "The winner is chosen from the nominees (how the award works; the winner text does not say it). ")
    for name in sorted(set(nominees.members) & set(winners.members)):
        won, nominated = winners.members[name], nominees.members[name]
        others = sorted((m for key, m in nominees.members.items() if key != name), key=lambda m: m.condition_id)
        label = " ".join((nominated.group_item_title or "").split()) or " ".join(name)
        for at in range(0, len(others), step) if step > 0 else ():
            chunk = others[at:at + step]
            rels.append(_relationship(
                f"{label}: winner must be a nominee ({nominees.key[0]})",
                f"Code award link: the two events are the nominee list and the winner list of one award - the same "
                f"award in their questions (\"{nominees.key[0]}\") and in their rules (\"{nominees.key[1]}\"), the "
                "same introduction, and each rules text is, whole, the nominee or the winner template. "
                f"{chosen}The nominee markets resolve No when no nominations are "
                f"announced by {nominees.cut}, while a winner can be declared until {winners.cut}, so the plain "
                "'wins -> was nominated' can fail. It holds whenever one of the other nominee markets resolves Yes: "
                "that shows the nominations were announced in time.",
                [won, nominated, *chunk],
                [(f"{{0}} -> {{1}} or not {_or(len(chunk), 2)}", [m.condition_id for m in (won, nominated, *chunk)])],
                events,
                {"kind": "award", "form": "winner_nominee", "entity": label, "award": nominees.key[1],
                 "events": [nominees.event.event_id, winners.event.event_id],
                 "cutoffs": [nominees.cut, winners.cut], "part": at // step},
                [AWARD_NOTE, *([] if winners.clause else [AWARD_PRACTICE_NOTE])]))
            stats["award_winner_nominee"] += 1
    return rels


# ---------------------------------------------------------------------------- counts over nested windows

COUNT_READ_NOTE = ("the two events are resolved one by one from the same tracker; a post the tracker adds, drops or "
                   "dates differently between the two reads, or the rules' fallback to the platform itself applied "
                   "to one of them, could give two counts that do not fit together")
COUNT_MONTH_NOTE = ("the rules of the month's event do not say in which time zone the month starts and ends; the "
                    "shorter window is linked because it runs from noon ET on or after the month's first day to noon "
                    "ET on or before its last day, which lies inside the month in every time zone from the Americas "
                    "to UTC+6")
_COUNT_NOUNS = r"(?P<noun>tweets|posts|Truth Social posts)"
_COUNT_Q = re.compile(
    rf"Will (?P<who>\S(?:.*?\S)?) post (?P<b>\d+-\d+|\d+\+|<\d+) {_COUNT_NOUNS} "
    rf"(?:from (?P<m1>{_MONTH}) (?P<d1>\d{{1,2}}) to (?P<m2>{_MONTH}) (?P<d2>\d{{1,2}}), (?P<y>\d{{4}})"
    rf"|in (?P<mm>{_MONTH}) (?P<my>\d{{4}}))\?", re.IGNORECASE)
# The whole rules text of a post-count event (``_norm`` has taken the double quotes out). The window is
# all that two events of one account may differ in; ``rest`` is compared word for word.
_COUNT_TEXT = re.compile(
    r"This market will resolve according to the number of times (?P<name>[^()@]{1,60}) \(@(?P<h>\w{1,30})\), posts on "
    r"(?P<p>X|Truth Social) "
    rf"(?:from (?P<m1>{_MONTH}) (?P<d1>\d{{1,2}}) 12:00 PM ET to (?P<m2>{_MONTH}) (?P<d2>\d{{1,2}}), (?P<y>\d{{4}}) "
    r"12:00 PM ET"
    rf"|between (?P<bm1>{_MONTH}) (?P<bd1>\d{{1,2}}), 12:00 PM ET and (?P<bm2>{_MONTH}) (?P<bd2>\d{{1,2}}), "
    r"(?P<by>\d{4}), 12:00 PM ET"
    rf"|during the month of (?P<mm>{_MONTH}) (?P<my>\d{{4}}))\. "
    r"(?P<rest>For the purposes of this market, only main feed posts, quote posts and reposts will count\. "
    r"Replies will NOT count towards the total - however, replies (?:on the main feed such as "
    r"https://x\.com/(?P<h2>\w{1,30})/status/\d+|which are recorded on the main feed) will be counted by the tracker\. "
    r"Deleted posts will count as long as they remain available long enough to be captured by the tracker "
    r"\(~5 minutes\)\. "
    r"(?:Community reposts which are not counted by the tracker not count toward the total\. )?"
    r"The resolution source for this market is the '?Post Counter'? figure for posts found at "
    r"https://xtracker\.polymarket\.com\. Individual posts can be viewed by clicking Export Data\. If the tracker "
    r"does not update correctly in accordance with the rules, (?P<p2>X|Truth Social) itself may be used as a "
    r"secondary resolution source\.)", re.IGNORECASE)
_COUNT_MONTHS = ("january", "february", "march", "april", "may", "june", "july", "august", "september", "october",
                 "november", "december")
COUNT_MAX_WINDOW = timedelta(days=45)
COUNT_MONTH_END_AFTER = timedelta(hours=36)  # a month market's end date may lie this long after noon ET of the last day


@dataclass(frozen=True)
class CountList:
    """One "how many posts in this window" event. ``key``: the rules text after its first
    sentence, resolution source field, account, platform, the question's name for the account
    and its noun - two lists with equal keys count the same posts the same way, each over its
    own window. ``start``, ``end``: the window, noon ET to noon ET; for a month (``month``) the
    part of it that is inside the month in any likely time zone - noon ET of its first day to
    noon ET of its last. ``brackets``: every market given, sorted (whole posts, both ends
    included, None: open top); ``complete``: they are all the event has and run unbroken from 0
    to an open top, so one of them always wins."""

    event: Event
    key: tuple[str, ...]
    month: bool
    start: datetime
    end: datetime
    label: str
    brackets: tuple[DayBracket, ...]
    complete: bool


def _count_bracket(text: str) -> tuple[int, int | None] | None:
    if m := re.fullmatch(r"(\d+)-(\d+)", text):
        return (int(m[1]), int(m[2])) if int(m[1]) <= int(m[2]) else None
    if m := re.fullmatch(r"(\d+)\+", text):
        return int(m[1]), None
    if m := re.fullmatch(r"<(\d+)", text):
        return (0, int(m[1]) - 1) if int(m[1]) > 0 else None
    return None


def _count_window(m1: str | None, d1: str | None, m2: str | None, d2: str | None, y: str | None,
                  mm: str | None, my: str | None) -> tuple[bool, datetime, datetime] | None:
    """(a month?, start, end) of a window written "<month> <day> to <month> <day>, <year>" (noon
    ET to noon ET; the first date is in the year before when its month is the later one) or
    "<month> <year>"."""
    try:
        if mm is not None and my is not None:
            month, year = _COUNT_MONTHS.index(mm.lower()) + 1, int(my)
            after = datetime(year + (month == 12), month % 12 + 1, 1, 12, tzinfo=ET)
            last = (after - timedelta(days=1)).date()
            return True, datetime(year, month, 1, 12, tzinfo=ET), datetime(last.year, last.month, last.day, 12, tzinfo=ET)
        if None in (m1, d1, m2, d2, y):
            return None
        a, b = _COUNT_MONTHS.index(m1.lower()) + 1, _COUNT_MONTHS.index(m2.lower()) + 1  # type: ignore[union-attr]
        end = datetime(int(y), b, int(d2), 12, tzinfo=ET)  # type: ignore[arg-type]
        start = datetime(int(y) - (a > b), a, int(d1), 12, tzinfo=ET)  # type: ignore[arg-type]
    except ValueError:
        return None
    return (False, start, end) if timedelta(0) < end - start <= COUNT_MAX_WINDOW else None


def read_count(event: Event, markets: Sequence[Market], events: Mapping[str, Event], settings: Settings,
               now: datetime) -> CountList | None:
    """The post-count list of negRisk event ``event`` (rule 10), None if it is not one or any of
    its ``markets`` is not clearly covered."""
    if not event.neg_risk or event.neg_risk_augmented or len(markets) < 2:
        return None
    texts = {_norm(m.description) for m in markets}
    sources = {_norm(m.resolution_source) for m in markets}
    if len(texts) != 1 or len(sources) != 1 or any(m.clarifications for m in markets):
        return None
    text = next(iter(texts))
    if _norm(event.description) not in ("", text, _norm(event.title)):
        return None
    t = _COUNT_TEXT.fullmatch(text)
    if t is None or t["p"].lower() != t["p2"].lower() or (t["h2"] is not None and t["h2"].lower() != t["h"].lower()):
        return None
    window = _count_window(t["m1"] or t["bm1"], t["d1"] or t["bd1"], t["m2"] or t["bm2"], t["d2"] or t["bd2"],
                           t["y"] or t["by"], t["mm"], t["my"])
    if window is None:
        return None
    month, start, end = window
    parsed: list[tuple[Market, int, int | None]] = []
    frames: set[tuple[str, str, str]] = set()
    for m in markets:
        q = _COUNT_Q.fullmatch(" ".join((m.question or "").split()))
        if q is None:
            return None
        if _count_window(q["m1"], q["d1"], q["m2"], q["d2"], q["y"], q["mm"], q["my"]) != window:
            return None  # the question asks for another window than the rules count
        bracket = _count_bracket(q["b"])
        if bracket is None or _count_bracket(" ".join((m.group_item_title or "").split())) != bracket:
            return None
        ended = _parse_iso(m.end_date)
        if ended is None or not (end <= ended <= end + COUNT_MONTH_END_AFTER if month else ended == end):
            return None  # not the market its text describes
        frames.add((q["who"].lower(), q["noun"].lower(), q[0].lower().replace(q["b"].lower(), "{}", 1)))
        parsed.append((m, bracket[0], bracket[1]))
    if len(frames) != 1:
        return None
    who, noun, _ = next(iter(frames))
    if who not in t["name"].lower() or (noun == "truth social posts") != (t["p"].lower() == "truth social"):
        return None
    ordered = sorted(parsed, key=lambda b: (b[1], b[2] is None, b[2] or 0))
    for (_, _, hi), (_, lo, _) in zip(ordered, ordered[1:], strict=False):
        if hi is None or lo <= hi:
            return None  # two brackets of one event overlap, or two have an open top
    members = tuple(DayBracket(m, lo, hi, price_candidate(m, events, settings, now) is None) for m, lo, hi in ordered)
    complete = (
        {m.condition_id for m in markets} == set(event.market_condition_ids)
        and ordered[0][1] == 0 and ordered[-1][2] is None
        and all(hi is not None and lo == hi + 1 for (_, _, hi), (_, lo, _) in zip(ordered, ordered[1:], strict=False)))
    q = _COUNT_Q.fullmatch(" ".join((markets[0].question or "").split()))
    assert q is not None
    label = f"{q['mm']} {q['my']}" if month else f"{q['m1']} {q['d1']} to {q['m2']} {q['d2']}, {q['y']}"
    key = (t["rest"].lower(), next(iter(sources)), t["h"].lower(), t["p"].lower(), who, noun)
    return CountList(event, key, month, start, end, label, members, complete)


def _count_inside(inner: CountList, outer: CountList) -> bool:
    """Whether every post ``inner`` counts is one ``outer`` counts: its window lies inside the
    other's (a month is never the inner one - where it starts and ends is not written)."""
    return (not inner.month and inner.event.event_id != outer.event.event_id
            and outer.start <= inner.start and inner.end <= outer.end
            and (outer.month or (outer.start, outer.end) != (inner.start, inner.end)))


def _count_links(outer: CountList, inner: CountList, events: Mapping[str, Event], max_size: int,
                 stats: Counter[str]) -> list[Relationship]:
    """The relationships between two post counts of one account, the window of ``inner`` inside
    the window of ``outer`` (module docstring): per cut at_most_one, and one "top" and one
    "bottom" implication against a complete list."""
    account, platform, who, noun = outer.key[2:]
    name = (outer.brackets[0].market.question or "").split(" post ")[0].removeprefix("Will ")
    same = (f"Code count link: the two events count the {noun} of {name} (@{account}) under one rules text apart from "
            f"the window - same account, same kinds of post, same tracker and fallback - and the window of one "
            f"({inner.label}) lies inside the window of the other ({outer.label}): both run from noon ET to noon ET"
            + (", the month taken from noon ET of its first day to noon ET of its last" if outer.month else "")
            + ". Every post counted in the shorter window is counted in the longer one, so the longer count cannot "
            "be below the shorter one")
    notes = [COUNT_READ_NOTE, *([COUNT_MONTH_NOTE] if outer.month else [])]
    rels: list[Relationship] = []

    def add(form: str, cut: int, title: str, why: str, members: Sequence[DayBracket],
            cons: list[tuple[str, list[str]]]) -> None:
        if len(members) > max_size:
            stats["count_too_large"] += 1
            return
        rels.append(_relationship(
            f"{name}, {noun}: {title}", f"{same}{why}", [b.market for b in members], cons, events,
            {"kind": "count_windows", "form": form, "account": account, "platform": platform, "cut": cut,
             "events": {"outer": outer.event.event_id, "inner": inner.event.event_id},
             "windows": {"outer": outer.label, "inner": inner.label},
             "brackets": {b.market.condition_id: [b.lo, b.hi] for b in members}}, notes))
        stats[f"count_{form}"] += 1

    def ids(brackets: Sequence[DayBracket]) -> list[str]:
        return [b.market.condition_id for b in brackets]

    def implication(form: str, cut: int, title: str, why: str, left: Sequence[DayBracket],
                    right: Sequence[DayBracket]) -> None:
        parts = [left] if len(left) + len(right) <= max_size else [[b] for b in left]
        for part in parts:
            add(form, cut, title, why, [*part, *right],
                [(f"{_or(len(part), 0)} -> {_or(len(right), len(part))}", ids([*part, *right])),
                 *_at_most_one(ids(part)), *_at_most_one(ids(right))])

    outers = [b for b in outer.brackets if b.eligible]
    inners = [b for b in inner.brackets if b.eligible]
    # exclusion: "the longer count is k or less" against "the shorter count is above k"
    groups = [(k, [b for b in outers if b.hi is not None and b.hi <= k], [b for b in inners if b.lo is not None and b.lo > k])
              for k in sorted({b.hi for b in outers if b.hi is not None})]
    groups = [g for g in groups if g[1] and g[2]]
    sets = [frozenset(ids([*below, *above])) for _, below, above in groups]
    for i, (k, below, above) in enumerate(groups):
        if any(sets[i] < other for other in sets):
            continue  # a larger cut says the same and more
        # a cut too large to write is written in parts: every pair of one "below" and one "above" market is in one
        size = min(len(above), max_size // 2) if len(below) + len(above) > max_size else len(above)
        room = max(1, max_size - size)
        for i0 in range(0, len(below), room):
            for j0 in range(0, len(above), size):
                part = [*below[i0:i0 + room], *above[j0:j0 + size]]
                add("exclusion", k, f"{k} or fewer over {outer.label} against more than {k} over {inner.label}",
                    f", so \"{k} or fewer over {outer.label}\" and \"more than {k} over {inner.label}\" cannot both "
                    "hold; the brackets on each side exclude each other through their event's negRisk partition.",
                    part, _at_most_one(ids(part)))
    whole = (" The implied list is read whole and its brackets run unbroken from 0 to an open top, and each resolves "
             "by the one count, so one of its brackets always wins.")
    # top: an inner bracket above k wins -> an outer bracket above k wins (k ends an outer bracket)
    if outer.complete:
        seen: set[frozenset[str]] = set()
        for k in sorted({b.hi for b in outer.brackets if b.hi is not None}, reverse=True):
            left = [b for b in inners if b.lo is not None and b.lo > k]
            right = [b for b in outer.brackets if b.lo is not None and b.lo > k]
            if not left or frozenset(ids(left)) in seen or not all(b.eligible for b in right):
                continue  # the same inner brackets imply a smaller set at a larger cut
            seen.add(frozenset(ids(left)))
            implication("top", k, f"more than {k} over {inner.label} implies more than {k} over {outer.label}",
                        f", so when the shorter window has more than {k} the longer one has too.{whole}", left, right)
    # bottom: an outer bracket at or below j wins -> an inner bracket at or below j wins (j ends an inner bracket)
    if inner.complete:
        seen = set()
        for j in sorted({b.hi for b in inner.brackets if b.hi is not None}):
            left = [b for b in outers if b.hi is not None and b.hi <= j]
            right = [b for b in inner.brackets if b.hi is not None and b.hi <= j]
            if not left or frozenset(ids(left)) in seen or not all(b.eligible for b in right):
                continue  # the same outer brackets imply a smaller set at a smaller cut
            seen.add(frozenset(ids(left)))
            implication("bottom", j, f"{j} or fewer over {outer.label} implies {j} or fewer over {inner.label}",
                        f", so when the longer window has {j} or fewer the shorter one has too.{whole}", left, right)
    return rels


# ---------------------------------------------------------------------------- stages of one playoffs

STAGE_READ_NOTE = ("the two markets are resolved one by one, each as soon as its own stage is decided; playoffs "
                   "cancelled or abandoned in between, or a result changed afterwards (a forfeit, a team removed), "
                   "could be applied to one of them only")
STAGE_FORMAT_NOTE = ("the link rests on the code's hand-kept order of the stages of these playoffs as they are played "
                     "in 2026-27; a change of format that lets a team reach the later stage without the earlier one "
                     "would break it")
STAGE_TEAM_NOTE = ("the two markets are taken to speak of one team because they carry the same label; which "
                   "conference a team plays in comes from the code's hand-kept list for 2026-27")
_STAGE_LEAGUES = {"NBA Playoffs": "NBA", "Stanley Cup Playoffs": "NHL", "NFL Playoffs": "NFL", "WNBA Playoffs": "WNBA"}
# what a team reaches, in the order a team reaches it: (rank, conference); a later rank cannot be had without
# every earlier one of the same conference. 4 is winning the conference finals, 6 the title.
_STAGE_RANKS: dict[str, dict[str, tuple[int, str | None]]] = {
    "NBA Playoffs": {"eastern conference semifinals": (2, "eastern"), "western conference semifinals": (2, "western"),
                     "eastern conference finals": (3, "eastern"), "western conference finals": (3, "western")},
    "Stanley Cup Playoffs": {"second round": (2, None), "eastern conference finals": (3, "eastern"),
                             "western conference finals": (3, "western")},
    "NFL Playoffs": {"divisional round": (2, None), "afc championship game": (3, "afc"),
                     "nfc championship game": (3, "nfc")},
    "WNBA Playoffs": {"finals": (5, None)},
}
# the teams of each conference in 2026-27, by label (case-folded). A list for a conference is read only when every
# team it names is one of that conference; in these leagues no other team is linked at all.
_STAGE_TEAMS: dict[str, dict[str, frozenset[str]]] = {
    "NBA Playoffs": {
        "eastern": frozenset([
            "atlanta hawks", "boston celtics", "brooklyn nets", "charlotte hornets", "chicago bulls",
            "cleveland cavaliers", "detroit pistons", "indiana pacers", "miami heat", "milwaukee bucks",
            "new york knicks", "orlando magic", "philadelphia 76ers", "toronto raptors", "washington wizards"]),
        "western": frozenset([
            "dallas mavericks", "denver nuggets", "golden state warriors", "houston rockets", "los angeles clippers",
            "la clippers", "los angeles lakers", "memphis grizzlies", "minnesota timberwolves", "new orleans pelicans",
            "oklahoma city thunder", "phoenix suns", "portland trail blazers", "sacramento kings", "san antonio spurs",
            "utah jazz"])},
    "Stanley Cup Playoffs": {
        "eastern": frozenset([
            "boston bruins", "buffalo sabres", "detroit red wings", "florida panthers", "montreal canadiens",
            "ottawa senators", "tampa bay lightning", "toronto maple leafs", "carolina hurricanes",
            "columbus blue jackets", "new jersey devils", "new york islanders", "new york rangers",
            "philadelphia flyers", "pittsburgh penguins", "washington capitals"]),
        "western": frozenset([
            "chicago blackhawks", "colorado avalanche", "dallas stars", "minnesota wild", "nashville predators",
            "st. louis blues", "utah mammoth", "utah hockey club", "winnipeg jets", "anaheim ducks", "calgary flames",
            "edmonton oilers", "los angeles kings", "san jose sharks", "seattle kraken", "vancouver canucks",
            "vegas golden knights"])},
    "NFL Playoffs": {
        "afc": frozenset([
            "buffalo bills", "miami dolphins", "new england patriots", "new york jets", "baltimore ravens",
            "cincinnati bengals", "cleveland browns", "pittsburgh steelers", "houston texans", "indianapolis colts",
            "jacksonville jaguars", "tennessee titans", "denver broncos", "kansas city chiefs", "las vegas raiders",
            "los angeles chargers"]),
        "nfc": frozenset([
            "dallas cowboys", "new york giants", "philadelphia eagles", "washington commanders", "chicago bears",
            "detroit lions", "green bay packers", "minnesota vikings", "atlanta falcons", "carolina panthers",
            "new orleans saints", "tampa bay buccaneers", "arizona cardinals", "los angeles rams",
            "san francisco 49ers", "seattle seahawks"])},
}
_STAGE_DATE = rf"(?P<d>(?i:{_MONTH}) \d{{1,2}}, \d{{4}})"
_STAGE_LG = r"NBA|NHL|NFL|WNBA"
# the whole rules text of a "team to advance to <stage>" market (``_norm`` has taken the double quotes out)
_STAGE_REACH = re.compile(
    r"This market will resolve(?: to)? Yes if the listed team reaches the (?P<stage>[A-Za-z ]+?) of the (?P<y>\d{4}) "
    r"(?P<po>NBA Playoffs|Stanley Cup Playoffs|NFL Playoffs|WNBA Playoffs)\. "
    r"If at any point it becomes impossible for the listed team to advance to the (?P=stage) of the (?P=y) (?P=po) "
    r"\(e\.g\. they are mathematically eliminated\), the associated market will resolve to No\. "
    rf"If the (?P=y) (?P=po) are cancelled, postponed after {_STAGE_DATE}, 11:59 PM ET,? or the (?P=stage) matchups? "
    r"ha(?:s|ve) not been declared within that timeframe, this market will resolve to No\. "
    rf"The resolution source for this market will be official information from (?:the )?(?P<lg>{_STAGE_LG}) "
    r"\(https://www\.(?P<site>[a-z]+)\.com/\); however, a consensus of credible reporting may also be used\.")
# the whole rules text of a "<conference> champion" / "<league> champion" list of the form "the team that wins ..."
_STAGE_WIN = re.compile(
    r"This market will resolve according to the team that wins the (?P<what>[A-Za-z0-9 ]+?)\. "
    r"If at any point it becomes impossible for a listed team to win the (?P<what2>[A-Za-z0-9 ]+?) per the rules of "
    rf"(?:the )?(?P<lg>{_STAGE_LG}) \(e\.g\., they are eliminated in the playoffs\), the corresponding market will "
    r"resolve to No\. "
    rf"If the (?P<thing>[A-Za-z0-9 ]+?) is cancelled, postponed after {_STAGE_DATE}(?:, 11:59 PM ET| ET),? or there is "
    r"otherwise no winner declared within that timeframe, this market will resolve to Other\. "
    rf"The primary resolution source will be official information from (?:the )?(?P<lg2>{_STAGE_LG})"
    r"(?: \(https://www\.(?P<site>[a-z]+)\.com/\))?; however, a consensus of credible reporting may also be used\.")
# (league, what is won, the same in the second sentence, what may be cancelled, playoffs, rank); {y}: the year,
# {c}: the conference
_STAGE_WINS = (
    ("NBA", "{c} Conference Finals for the {y} NBA Playoffs", "{y} {c} Conference Finals", "{y} NBA season",
     "NBA Playoffs", 4, ("Eastern", "Western")),
    ("NHL", "{c} Conference Finals for the {y} Stanley Cup Playoffs", "{y} {c} Conference Finals", "{y} NHL season",
     "Stanley Cup Playoffs", 4, ("Eastern", "Western")),
    ("NFL", "{y} {c} championship game", "{y} NFL {c} championship", "{y} NFL {c} championship game",
     "NFL Playoffs", 4, ("AFC", "NFC")),
    ("NFL", "{y} NFL league championship", "{y} NFL league championship", "{y} NFL league championship game",
     "NFL Playoffs", 6, (None,)),
    ("WNBA", "{y} WNBA Finals", "{y} WNBA Finals", "{y} WNBA season", "WNBA Playoffs", 6, (None,)),
)
# the whole rules text of a "<league> champion" list of the form "determined as the champion of ..."
_STAGE_CHAMPION = re.compile(
    r"This market will resolve to Yes if the listed team is determined as the champion of the (?P<lg>NBA|NHL) for the "
    r"(?P<s1>\d{4})-(?P<s2>\d{2}) season\. Otherwise, it will resolve to No\. "
    r"If at any point it becomes impossible for a listed (?:team|participant) to be named as the champion of (?P=lg) "
    r"for the (?P=s1)-(?P=s2) season per the rules of (?P=lg) \(e\.g\., participant is eliminated\), the corresponding "
    r"market will resolve to No\. "
    r"If multiple teams are declared winners, this market will resolve in favor of the team whose listed name comes "
    r"first alphabetically\. "
    rf"If this event is cancelled, postponed after {_STAGE_DATE}, 11:59 PM ET, or a champion has not been declared "
    r"within this timeframe, this market will resolve to Other\. "
    r"The resolution source will be official information from the (?P=lg)[:;] however,? a consensus of credible "
    r"reporting may also be used\.")
_STAGE_CHAMPION_PLAYOFFS = {"NBA": "NBA Playoffs", "NHL": "Stanley Cup Playoffs"}


@dataclass(frozen=True)
class StageList:
    """One event that lists the teams of one playoffs, a market each, for one thing a team
    reaches there. ``key``: playoffs and year; ``rank``, ``conference``: where that thing stands
    in the order of ``_STAGE_RANKS``; ``says``: it in words; ``cut``: the day after which the
    rules send a postponed stage to No (or the list to "Other"); ``members``: the candidate
    markets by team (label, case-folded)."""

    event: Event
    key: tuple[str, int]
    rank: int
    conference: str | None
    says: str
    cut: datetime
    members: Mapping[str, Market] = field(default_factory=dict)
    teams: frozenset[str] = frozenset()  # every team the event lists, candidates or not


def _stage_read(text: str) -> tuple[tuple[str, int], int, str | None, str, str] | None:
    """(key, rank, conference, what the market says, cut-off) of a rules text that is, whole, one
    of the three templates; None otherwise."""
    if t := _STAGE_REACH.fullmatch(text):
        found = _STAGE_RANKS[t["po"]].get(t["stage"].lower())
        if found is None or _STAGE_LEAGUES[t["po"]] != t["lg"] or t["site"] != t["lg"].lower():
            return None
        return (t["po"], int(t["y"])), found[0], found[1], f"reaches the {t['stage']}", t["d"]
    if t := _STAGE_WIN.fullmatch(text):
        if t["lg"] != t["lg2"] or (t["site"] is not None and t["site"] != t["lg"].lower()):
            return None
        for lg, what, what2, thing, playoffs, rank, conferences in _STAGE_WINS:
            for c in conferences:
                for y in re.findall(r"\b\d{4}\b", t["what"]):
                    fill = {"y": y, "c": c or ""}
                    if (lg, what.format(**fill), what2.format(**fill), thing.format(**fill)) == (
                            t["lg"], t["what"], t["what2"], t["thing"]):
                        return (playoffs, int(y)), rank, c.lower() if c else None, f"wins the {t['what']}", t["d"]
        return None
    if t := _STAGE_CHAMPION.fullmatch(text):
        year = int(t["s1"]) + 1
        if year % 100 != int(t["s2"]):
            return None
        return ((_STAGE_CHAMPION_PLAYOFFS[t["lg"]], year), 6, None,
                f"is the champion of the {t['lg']} for the {t['s1']}-{t['s2']} season", t["d"])
    return None


def read_stage(event: Event, markets: Sequence[Market], events: Mapping[str, Event], settings: Settings,
               now: datetime) -> StageList | None:
    """The stage list of ``event`` (rule 11), None if it is not one or its ``markets`` are not
    clearly covered."""
    texts = {_norm(m.description) for m in markets}
    if len(markets) < 2 or len(texts) != 1 or any(m.clarifications for m in markets):
        return None
    text = next(iter(texts))
    found = _stage_read(text)
    if found is None or _norm(event.description) not in ("", text, _norm(event.title)):
        return None
    key, rank, conference, says, day = found
    try:
        cut = datetime.strptime(day.title(), "%B %d, %Y").replace(tzinfo=UTC)
    except ValueError:
        return None
    if cut.year != key[1]:
        return None  # the year the text names its playoffs by is not the year they end in
    sides = _STAGE_TEAMS.get(key[0])
    known = frozenset().union(*sides.values()) if sides else None
    members: dict[str, Market] = {}
    for m in markets:
        if m.is_other or m.is_placeholder:
            continue
        label = " ".join((m.group_item_title or "").split())
        question = " ".join((m.question or "").split())
        if not label or label.casefold() in members:
            return None  # a market without a team, or one team twice
        if sides and conference and label.casefold() not in sides[conference]:
            return None  # a team this conference does not have: not the list its text describes
        if re.fullmatch(rf"Will (?:the )?{re.escape(label)} (?:advance to|win|be(?: named)?) the \S.*\?", question,
                        re.IGNORECASE) is None or (
                str(key[1]) not in question and f"{key[1] - 1}-{key[1] % 100:02d}" not in question):
            return None  # the question does not ask about this team and year
        members[label.casefold()] = m
    live = {k: m for k, m in members.items()
            if price_candidate(m, events, settings, now) is None and (known is None or k in known)}
    return StageList(event, key, rank, conference, says, cut, live, frozenset(members)) if live else None


def _stage_links(later: StageList, earlier: StageList, events: Mapping[str, Event], stats: Counter[str],
                 skip: frozenset[str] = frozenset()) -> list[Relationship]:
    """"A team that ``later`` says something of -> the same team in ``earlier``", one
    relationship per team listed in both and not in ``skip`` (module docstring)."""
    playoffs, year = later.key
    rels: list[Relationship] = []
    for team in sorted(set(later.members) & set(earlier.members) - skip):
        a, b = later.members[team], earlier.members[team]
        name = " ".join((a.group_item_title or "").split())
        rels.append(_relationship(
            f"{year} {playoffs}, {name}: {later.says} implies {earlier.says}",
            f"Code stage link: both markets are about {name} in the {year} {playoffs}, and each rules text is, whole, "
            f"the template of its kind. One resolves Yes when the team {later.says}, the other when it "
            f"{earlier.says}; in these playoffs a team cannot do the first without the second. The second market's "
            f"rules send a postponed stage to No only after {earlier.cut:%B %d, %Y}, not before the first market's "
            f"own cut-off ({later.cut:%B %d, %Y}), so whenever the first resolves Yes the second has too.",
            [a, b], [("{0} -> {1}", [a.condition_id, b.condition_id])], events,
            {"kind": "stages", "playoffs": playoffs, "year": year, "team": name,
             "events": [later.event.event_id, earlier.event.event_id],
             "ranks": [later.rank, earlier.rank], "conference": later.conference or earlier.conference},
            [STAGE_READ_NOTE, STAGE_FORMAT_NOTE, STAGE_TEAM_NOTE]))
        stats["stage_implication"] += 1
    return rels


# ---------------------------------------------------------------------------- places of one arena.ai table

ARENA_READ_NOTE = ("the two events are resolved one by one from two views of one arena.ai table checked at the same "
                   "time; views read at different moments, or a correction between the two resolutions, could let "
                   "both markets pay")
ARENA_LAB_NOTE = ("the link rests on the Labs view ranking each lab by its best model, as the lab market's own fallback "
                  "does. Checked by hand on the leaderboard data of 18 November 2026 (Overall and Math, each with and "
                  "without style control): one row per lab, its score that of its top model, the first lab "
                  "the owner of the first model. arena.ai could rank labs otherwise before the check date; an AutoEval "
                  "model that counts for the Lab Rank but not in the Models view, or one company shown as two labs "
                  "(Ant Group has its own row beside Alibaba), could put the company with the best model second or "
                  "third")
ARENA_UNCHECKED_NOTE = ("this table's Labs view was not among the pages checked on 18 November 2026; the link assumes "
                        "it ranks labs the way the checked pages do")
# (board, style control on) of the Labs views checked by hand; a note's wording, not a condition of the link
_ARENA_CHECKED = frozenset({("Overall", False), ("Overall", True), ("Math", False), ("Math", True)})
_ARENA_DAY = rf"(?P<day>(?i:{_MONTH}) \d{{1,2}}, \d{{4}})"
_ARENA_NOTE = (r" Note: Models marked AutoEval at the applicable check time will not be considered, regardless of "
               r"whether they display a rank or score\. ")
_ARENA_TIES = (
    r"If two or more models are tied on rank, they will be ordered by their Arena score, including any underlying, "
    r"unrounded, granular values reflected in the data below the leaderboard\. If a tie still remains, alphabetical "
    r"order of NAMES names as listed in this market group will be used as a final tiebreaker \(e\.g\., if the two "
    r"models are tied by exact arena score, Google would be ranked ahead of SpaceXAI\)\. This market will resolve "
    r"based on the company that occupies PLACE place under this ranking\. The resolution source for this market is "
    r"the arena\.ai Text Arena \((?P=board)\)(?: \(Style Control On\))?\. If this resolution source is "
    r"unavailable at check time, this market will remain open until the leaderboard comes back online and will "
    r"resolve based on the first check after it becomes available\. If it becomes permanently unavailable, this "
    r"market will resolve to Other\.")
_ARENA_SETTING = r"with style control (?P<sc>off \(Adjustments: None\)|on \(Adjustments: Style Control\)) and filtered for "
_ARENA_MODELS = re.compile(
    r"This market will resolve according to the company (?:which|that) owns the model (?:which|that) has the highest "
    r"arena rank based on the arena\.ai Text Arena \((?P<board>Overall|Math)\)(?P<style> \(Style Control On\))? when "
    rf"the table under the Leaderboard tab is checked on {_ARENA_DAY}, 12:00 PM ET\. Results from the Rank column "
    r"under the Text Arena \| (?P=board) Leaderboard tab at (?P<url>https://\S+) " + _ARENA_SETTING
    + r"Models will be used to resolve this market\." + _ARENA_NOTE
    + r"Models will be ordered primarily by their leaderboard rank at the market's check time\. "
    + _ARENA_TIES.replace("NAMES", "company").replace("PLACE", "first"))
_ARENA_LABS = re.compile(
    r"This market will resolve according to the (?P<ord>second|third)-highest ranked Company based on the arena\.ai "
    r"Text Arena \((?P<board>Overall|Math)\)(?P<style> \(Style Control On\))? when the table under the Leaderboard "
    rf"tab filtered for Labs is checked on {_ARENA_DAY}, 12:00 PM ET\. Results from the Lab Rank column under the "
    r"Text Arena \| (?P=board) Leaderboard tab at (?P<url>https://\S+) " + _ARENA_SETTING
    + r"Labs will be used to resolve this market\." + _ARENA_NOTE
    + r"AI companies will be ordered primarily by their Lab Rank at the market's check time\. If the results based on "
    r"the lab ranking are ambiguous or unavailable, the relevant AI companies will be ordered according to their "
    r"highest-ranking AI model in the leaderboard's Models view\. "
    + _ARENA_TIES.replace("NAMES", "AI lab/company").replace("PLACE", "(?P=ord)"))
_ARENA_PLACE_WORDS = {1: ("best", "#1"), 2: ("second-best", "#2"), 3: ("third-best", "#3")}
ARENA_END_AFTER = timedelta(hours=36)  # a market's end date may lie this long after the check


@dataclass(frozen=True)
class ArenaList:
    """One event: the companies at one place of an arena.ai Text Arena table at one check."""

    event: Event
    key: tuple[str, bool, str]  # board, style control on, the check's day as written
    place: int  # 1 from the Models view, 2 and 3 from the Labs view
    members: Mapping[str, Market]  # label (case-folded) -> a candidate market


def read_arena(event: Event, markets: Sequence[Market], events: Mapping[str, Event], settings: Settings,
               now: datetime) -> ArenaList | None:
    """The arena place list of ``event`` (rule 12), None if it is not one or its ``markets`` are
    not clearly covered."""
    texts = {_norm(m.description) for m in markets}
    sources = {(m.resolution_source or "").strip() for m in markets}
    if not event.neg_risk or len(markets) < 2 or len(texts) != 1 or any(m.clarifications for m in markets):
        return None
    text = next(iter(texts))
    if _norm(event.description) not in ("", text, _norm(event.title)):
        return None
    t = _ARENA_MODELS.fullmatch(text)
    place = 1
    if t is None:
        t = _ARENA_LABS.fullmatch(text)
        if t is None:
            return None
        place = 2 if t["ord"] == "second" else 3
    style = t["style"] is not None
    url = (f"https://arena.ai/leaderboard/text/{t['board'].lower()}{'' if style else '-no-style-control'}"
           f"{'' if place == 1 else '?rankBy=labs'}")
    if t["sc"].startswith("on") != style or t["url"] != url or not sources <= {url, ""}:
        return None  # the text's board, setting, page and the source field do not name one table
    try:
        day = datetime.strptime(t["day"].title(), "%B %d, %Y")
    except ValueError:
        return None
    check = datetime(day.year, day.month, day.day, 12, tzinfo=ET)
    month_end = (day + timedelta(days=1)).month != day.month
    when = [f"on {day:%B} {day.day}, {day.year}", *([f"at the end of {day:%B} {day.year}"] if month_end else [])]
    members: dict[str, Market] = {}
    for m in markets:
        if m.is_other or m.is_placeholder:
            continue
        label = " ".join((m.group_item_title or "").split())
        question = " ".join((m.question or "").split())
        ended = _parse_iso(m.end_date)
        if not label or label.casefold() in members or ended is None or not check <= ended <= check + ARENA_END_AFTER:
            return None  # a market without a company, one company twice, or not the market its text describes
        said = re.fullmatch(rf"Will {re.escape(label)} (?:have|be) the (?P<rest>\S.*)\?", question, re.IGNORECASE)
        if said is None or not any(w.casefold() in said["rest"].casefold() for w in when) or not any(
                said["rest"].casefold().startswith(w + " ") for w in _ARENA_PLACE_WORDS[place]):
            return None  # the question does not ask about this company, place and check
        members[label.casefold()] = m
    live = {k: m for k, m in members.items() if price_candidate(m, events, settings, now) is None}
    return ArenaList(event, (t["board"], style, t["day"].title()), place, live) if live else None


def _arena_links(a: ArenaList, b: ArenaList, events: Mapping[str, Event], stats: Counter[str]) -> list[Relationship]:
    """at_most_one per company listed in both: ``a`` the first place of the Models view, ``b`` the
    second or third place of the Labs view of the same table and check (module docstring)."""
    board, style, day = a.key
    table = f"Text Arena ({board}){', style control on' if style else ''}, {day}"
    words = {1: "the best model", 2: "second-best lab", 3: "third-best lab"}
    rels: list[Relationship] = []
    for label in sorted(set(a.members) & set(b.members)):
        ma, mb = a.members[label], b.members[label]
        name = " ".join((ma.group_item_title or "").split())
        rels.append(_relationship(
            f"{name}, {table}: {words[a.place]} against {words[b.place]}",
            f"Code arena link: both markets are about {name} on the arena.ai {table}, checked at 12:00 PM ET, and each "
            "rules text is, whole, the template of its kind. One pays when the company owns the first model of the "
            f"Models view, the other when it is the {words[b.place]} by Lab Rank; the Labs view ranks a lab by its "
            "best model, so the company with the best model is the first lab and cannot be the "
            f"{'second' if b.place == 2 else 'third'}.",
            [ma, mb], _at_most_one([ma.condition_id, mb.condition_id]), events,
            {"kind": "arena", "board": board, "style_control": style, "check": day, "company": name,
             "events": [a.event.event_id, b.event.event_id], "places": [a.place, b.place]},
            [ARENA_READ_NOTE, ARENA_LAB_NOTE,
             *([] if (board, style) in _ARENA_CHECKED else [ARENA_UNCHECKED_NOTE])]))
        stats["arena_exclusion"] += 1
    return rels


# ---------------------------------------------------------------------------- one UEFA club competition

UEFA_READ_NOTE = ("the two markets are resolved one by one; a result changed after one of them resolved, or one "
                  "resolved early and the club reinstated afterwards, could break the link")
UEFA_NATION_NOTE = ("the link rests on the code's hand-kept list of the national association each club represents in "
                    "this competition, read as the 'home nation' the nation markets pay on (not every edition's "
                    "text defines it; a club that plays its home games abroad still counts for its own association); "
                    "a club listed under a label the list reads as another club would break it")
UEFA_FORMAT_NOTE = ("the link rests on the competition's format as the code has it: the club last in the league "
                    "phase is eliminated and cannot win the competition")
_UEFA_C = r"(?P<c>Champions|Europa|Conference)"
_UEFA_CUT = rf"(?P<cut>(?i:{_MONTH}) \d{{1,2}}, \d{{4}}), 11:59 PM ET"
_UEFA_CHAMPION = re.compile(
    rf"This market will resolve according to the team that wins the (?P<s1>\d{{4}})-(?P<s2>\d{{2}}) UEFA {_UEFA_C} "
    r"League Championship\. If at any point it becomes impossible for a listed team to win the (?P=s1)-(?P=s2) UEFA "
    r"(?P=c) League Championship per the rules of UEFA (?P=c) League \(e\.g\., they are eliminated in the playoffs\), "
    r"the corresponding market will resolve to No\. If the (?P=s1)-(?P=s2) UEFA (?P=c) League season is cancelled, "
    rf"postponed after {_UEFA_CUT} or there is otherwise no winner declared within that timeframe, this market will "
    r"resolve to Other\. The primary resolution source will be official information from UEFA (?P=c) League; "
    r"however, a consensus of credible reporting may also be used\.")
_UEFA_NATION = re.compile(
    rf"This market will resolve according to the home nation of the (?P<y>\d{{4}}) UEFA {_UEFA_C} League winner\."
    r"(?: A club's home nation is the national association it represents in the competition \(e\.g\., AS Monaco "
    r"represents France\)\.)? If at any point it becomes impossible for any club from the listed country to win the "
    r"(?P=y) UEFA (?P=c) League \(e\.g\. they are all eliminated\), the associated market will resolve to No\. If the "
    rf"(?P=y) UEFA (?P=c) League is cancelled, postponed after {_UEFA_CUT}, or the (?P=y) UEFA (?P=c) League champion "
    r"has not been declared within that timeframe, this market will resolve to Other\. The resolution source for "
    r"this market will be official information from UEFA; however, a consensus of credible reporting may also be "
    r"used\.")
_UEFA_LAST = re.compile(
    rf"This market will resolve according to the team that finishes last in the league phase of the (?P<s1>\d{{4}})-"
    rf"(?P<s2>\d{{2}}) UEFA {_UEFA_C} League\. If at any point it becomes impossible for the listed club to finish "
    r"last in the league phase, the associated market will resolve to No\. If two or more clubs are level on points, "
    r"the ranking will be determined according to UEFA's official tie-breaker criteria as published for the "
    r"competition\. If the (?P=s1)-(?P=s2) UEFA (?P=c) League league phase is canceled or not completed by "
    rf"{_UEFA_CUT}, this market will resolve to Other\. The primary resolution source will be official information "
    r"from UEFA\. A consensus of credible reporting may also be used\.")
_UEFA_SHORT = {"Champions": "UCL", "Europa": "UEL", "Conference": "UECL"}
# (competition, the year its final is played) -> club label (case-folded) -> the association it represents there.
# Hand-kept, edition by edition, from the clubs these lists name; a club not on it is in no link.
_UEFA_HOME: dict[tuple[str, int], dict[str, str]] = {
    ("Champions", 2027): {
        "aek athens": "Greece", "arsenal": "England", "aston villa": "England", "atlético madrid": "Spain",
        "barcelona": "Spain", "bayern munich": "Germany", "bodø/glimt": "Norway", "borussia dortmund": "Germany",
        "club brugge": "Belgium", "como": "Italy", "fenerbahçe": "Turkey", "feyenoord": "Netherlands",
        "galatasaray": "Turkey", "inter milan": "Italy", "lask": "Austria", "lens": "France", "lille": "France",
        "liverpool": "England", "manchester city": "England", "manchester united": "England", "napoli": "Italy",
        "psv eindhoven": "Netherlands", "paris saint-germain": "France", "porto": "Portugal",
        "rb leipzig": "Germany", "real betis": "Spain", "real madrid": "Spain", "roma": "Italy",
        "sabah": "Azerbaijan", "shakhtar donetsk": "Ukraine", "slavia prague": "Czechia",
        "slovan bratislava": "Slovakia", "sporting cp": "Portugal", "vfb stuttgart": "Germany", "viking": "Norway",
        "villarreal": "Spain"},
    ("Europa", 2027): {
        "az": "Netherlands", "anderlecht": "Belgium", "ararat-armenia": "Armenia", "bayer leverkusen": "Germany",
        "benfica": "Portugal", "besiktas": "Turkey", "bournemouth": "England", "celje": "Slovenia",
        "celta vigo": "Spain", "celtic": "Scotland", "crystal palace": "England", "dinamo zagreb": "Croatia",
        "ferencvaros": "Hungary", "hapoel be'er sheva": "Israel", "jagiellonia bialystok": "Poland",
        "juventus": "Italy", "lech poznan": "Poland", "levski sofia": "Bulgaria", "lillestrom": "Norway",
        "lyon": "France", "marseille": "France", "milan": "Italy", "nec": "Netherlands", "ofi": "Greece",
        "olympiacos": "Greece", "omonia": "Cyprus", "real sociedad": "Spain", "red bull salzburg": "Austria",
        "rennes": "France", "sparta prague": "Czechia", "sturm graz": "Austria", "sunderland": "England",
        "tsg hoffenheim": "Germany", "torreense": "Portugal", "union saint-gilloise": "Belgium",
        "viktoria plzen": "Czechia"},
    ("Conference", 2027): {
        "agf aarhus": "Denmark", "ajax": "Netherlands", "atalanta": "Italy",
        "borac banja luka": "Bosnia and Herzegovina", "braga": "Portugal", "brann": "Norway",
        "brighton & hove albion": "England", "cska sofia": "Bulgaria", "copenhagen": "Denmark",
        "egnatia": "Albania", "gent": "Belgium", "getafe": "Spain", "hajduk split": "Croatia", "hearts": "Scotland",
        "iberia 1999": "Georgia", "inter club d'escaldes": "Andorra", "jablonec": "Czechia", "kairat": "Kazakhstan",
        "kauno zalgiris": "Lithuania", "kups kuopio": "Finland", "lincoln red imps": "Gibraltar",
        "lugano": "Switzerland", "midtjylland": "Denmark", "mjallby aif": "Sweden", "monaco": "France",
        "nordsjaelland": "Denmark", "pafos fc": "Cyprus", "panathinaikos": "Greece",
        "red star belgrade": "Serbia", "riga": "Latvia", "sc freiburg": "Germany", "sint-truiden": "Belgium",
        "thun": "Switzerland", "trabzonspor": "Turkey", "twente": "Netherlands",
        "universitatea craiova": "Romania"},
}
# editions played with a league phase whose last club is eliminated
_UEFA_LEAGUE_PHASE = frozenset([("Champions", 2027), ("Europa", 2027), ("Conference", 2027)])


@dataclass(frozen=True)
class UefaList:
    """One event about one edition of a UEFA club competition: its champion, the champion's home
    nation, or the last club of its league phase."""

    event: Event
    key: tuple[str, int]  # competition, the year its final is played
    role: str  # "champion", "nation" or "last"
    cut: datetime  # the day after which the rules send a late result to "Other"
    members: Mapping[str, Market]  # label (case-folded) -> a candidate market
    labels: frozenset[str]  # every named label of the event (case-folded), candidate or not


def read_uefa(event: Event, markets: Sequence[Market], events: Mapping[str, Event], settings: Settings,
              now: datetime) -> UefaList | None:
    """The list of ``event`` about a UEFA club competition (rule 13), None if it is not one or its
    ``markets`` are not clearly covered."""
    texts = {_norm(m.description) for m in markets}
    if not event.neg_risk or len(markets) < 2 or len(texts) != 1 or any(m.clarifications for m in markets):
        return None
    text = next(iter(texts))
    if _norm(event.description) not in ("", text, _norm(event.title)):
        return None
    read = next(((role, t) for role, rx in (("champion", _UEFA_CHAMPION), ("nation", _UEFA_NATION), ("last", _UEFA_LAST))
                 if (t := rx.fullmatch(text)) is not None), None)
    if read is None:
        return None
    role, t = read
    if role == "nation":
        year = int(t["y"])
    else:
        year = int(t["s1"]) + 1
        if f"{year % 100:02d}" != t["s2"]:
            return None
    try:
        cut = datetime.strptime(t["cut"].title(), "%B %d, %Y").replace(tzinfo=UTC)
    except ValueError:
        return None
    if cut.year != year:
        return None  # the year the text names the edition by is not the year its cut-off is in
    comp = t["c"]
    season = f"{year - 1}-{year % 100:02d}"
    asked = {
        "champion": rf"Will {{}} win the {season} UEFA {comp} League Championship\?",
        "nation": rf"Will the {year} UEFA {comp} League winner come from {{}}\?",
        "last": rf"Will {{}} finish last in (?:the )?{_UEFA_SHORT[comp]} league phase\?",
    }[role]
    members: dict[str, Market] = {}
    for m in markets:
        if m.is_other or m.is_placeholder:
            continue
        label = " ".join((m.group_item_title or "").split())
        question = " ".join((m.question or "").split())
        if not label or label.casefold() in members:
            return None  # a market without a name, or one name twice
        if re.fullmatch(asked.format(re.escape(label)), question, re.IGNORECASE) is None:
            return None  # the question does not ask about this name and edition
        members[label.casefold()] = m
    live = {k: m for k, m in members.items() if price_candidate(m, events, settings, now) is None}
    return UefaList(event, (comp, year), role, cut, live, frozenset(members)) if live else None


def _uefa_links(a: UefaList, b: UefaList, events: Mapping[str, Event], max_size: int,
                stats: Counter[str]) -> list[Relationship]:
    """The relationships between the champion list ``a`` and list ``b`` of the same edition: the
    home nation of the champion, or the last club of the league phase (module docstring)."""
    comp, year = a.key
    name_of = f"{year - 1}-{year % 100:02d} UEFA {comp} League"
    rels: list[Relationship] = []
    if b.role == "last":
        if a.key not in _UEFA_LEAGUE_PHASE:
            return []
        for club in sorted(set(a.members) & set(b.members)):
            ma, mb = a.members[club], b.members[club]
            name = " ".join((ma.group_item_title or "").split())
            rels.append(_relationship(
                f"{name}, {name_of}: champion against last of the league phase",
                f"Code competition link: both markets are about {name} in the {name_of}, and each rules text is, "
                "whole, the template of its kind. The club that finishes last in the league phase is eliminated "
                "there, so it cannot also win the competition.",
                [ma, mb], _at_most_one([ma.condition_id, mb.condition_id]), events,
                {"kind": "uefa", "form": "last", "competition": comp, "year": year, "club": name,
                 "events": [a.event.event_id, b.event.event_id]},
                [UEFA_READ_NOTE, UEFA_FORMAT_NOTE]))
            stats["uefa_last"] += 1
        return rels
    home = _UEFA_HOME.get(a.key)
    if b.role != "nation" or home is None or a.cut > b.cut:
        return []  # the nation market must still pay when the champion market does
    nations = {n.casefold() for n in home.values()}
    if not b.labels <= nations:
        return []  # a country no listed club is from: not the list the code's table describes
    for club in sorted(set(a.members) & set(home)):
        ma = a.members[club]
        name, nation = " ".join((ma.group_item_title or "").split()), home[club]
        said = (f"Code competition link: one market pays when {name} wins the {name_of}, the others on the home "
                f"nation of its winner, and each rules text is, whole, the template of its kind. {name} represents "
                f"{nation} there, and the champion market's cut-off is not after the nation markets'. ")
        meta = {"kind": "uefa", "competition": comp, "year": year, "club": name, "nation": nation,
                "events": [a.event.event_id, b.event.event_id]}
        if nation.casefold() in b.members:
            mb = b.members[nation.casefold()]
            rels.append(_relationship(
                f"{name}, {name_of}: champion implies a champion from {nation}",
                said + f"So when {name} wins, the winner comes from {nation}.",
                [ma, mb], [("{0} -> {1}", [ma.condition_id, mb.condition_id])], events,
                {**meta, "form": "nation"}, [UEFA_READ_NOTE, UEFA_NATION_NOTE]))
            stats["uefa_nation"] += 1
        elif nation.casefold() not in b.labels:
            others = [b.members[k] for k in sorted(b.members)]
            for i in range(0, len(others), max_size - 1):
                chunk = others[i:i + max_size - 1]
                rels.append(_relationship(
                    f"{name}, {name_of}: champion excludes a champion from another country ({i // (max_size - 1) + 1})",
                    said + f"{nation} is not among the countries listed, so when {name} wins none of the listed "
                    "countries is the winner's home nation.",
                    [ma, *chunk],
                    [(f"{{0}} -> not {_or(len(chunk))}", [ma.condition_id, *(m.condition_id for m in chunk)])], events,
                    {**meta, "form": "other_nation"}, [UEFA_READ_NOTE, UEFA_NATION_NOTE]))
                stats["uefa_other_nation"] += 1
    return rels


# ---------------------------------------------------------------------------- relationships


def _num(value: Decimal | None) -> str | None:
    return None if value is None else format(value.normalize(), "f")


def _relationship(title: str, reasoning: str, members: Sequence[Market], cons: Sequence[tuple[str, list[str]]],
                  events: Mapping[str, Event], info: Mapping[str, Any], notes: Sequence[str] = ()) -> Relationship:
    """One PROPOSED relationship over ``members`` with the constraints ``cons`` ((pattern over
    positions, condition ids): "{0} -> {1}", ...)."""
    aliases = make_aliases(list(members))
    alias = {m.condition_id: al for al, m in zip(aliases, members, strict=True)}
    alias_to_cid = {al: m.condition_id for al, m in zip(aliases, members, strict=True)}
    constraints = list(dict.fromkeys(pattern.format(*(alias[c] for c in cids)) for pattern, cids in cons))
    cid_markets = {m.condition_id: m for m in members}
    rel = Relationship(
        id=llm_relationship_id(alias_to_cid, constraints),
        kind=(RelationshipKind.CROSS_EVENT if len({m.event_id for m in members}) > 1
              else RelationshipKind.INTRA_EVENT),
        title=title,
        markets=[RelationshipMarket(al, alias_to_cid[al]) for al in aliases],
        constraints=constraints,
        reasoning=reasoning,
        status=RelationshipStatus.PROPOSED,
        source=SOURCE,
    )
    rel.risks = list(dict.fromkeys([*relationship_risk_notes(rel, cid_markets), *notes]))
    rel.verification = {
        NUMBER: {**info, "aliases": {alias[m.condition_id]: m.condition_id for m in members}},
        "checks": {"problems": [], "risk_notes": list(rel.risks)},
        RULES_FINGERPRINTS: member_fingerprints(rel, cid_markets, events),
        NEGRISK_EVENT_MARKETS: negrisk_event_markets(rel, cid_markets, events),
    }
    return rel


def _or(n: int, start: int = 1) -> str:
    parts = " or ".join(f"{{{i}}}" for i in range(start, start + n))
    return f"({parts})" if n > 1 else parts


def _at_most_one(cids: Sequence[str]) -> list[tuple[str, list[str]]]:
    if len(cids) < 2:
        return []
    return [("at_most_one(" + ", ".join(f"{{{i}}}" for i in range(len(cids))) + ")", list(cids))]


def _describe(lst: NumberList) -> dict[str, Any]:
    return {"event": lst.event.event_id,
            "brackets": {b.market.condition_id: [_num(b.cut), _num(b.top)] for b in lst.brackets},
            "last_digit_cuts": [[_num(lo), _num(cut)] for lo, cut in lst.gaps]}


def _list_links(a: NumberList, b: NumberList, events: Mapping[str, Event], max_size: int,
                stats: Counter[str]) -> list[Relationship]:
    """The relationships between two bracket lists about the same number (module docstring)."""
    rels: list[Relationship] = []
    notes = [GRID_NOTE] if a.gaps or b.gaps else []
    info = {"kind": "lists", "lists": [_describe(a), _describe(b)]}
    why = ("Code number links: both events are bracket lists with word-for-word the same rules text, resolution "
           "source and question, so they sort the same number; each list is unbroken from an open bottom to an "
           "open top, and every value where two brackets meet belongs to the upper one. ")
    written: set[tuple[str, str]] = set()  # (inner, outer) implications a relationship already holds
    loose: list[tuple[Bracket, Bracket]] = []
    for one, other in ((a, b), (b, a)):
        for x in one.brackets:
            over = [o for o in other.brackets if _overlap(x, o)]
            inner = [o for o in over if _inside(o, x)]
            if len(over) < 2:
                loose += [(x, o) for o in over if _inside(x, o)]
                continue
            if len(over) + 1 > max_size:
                stats["covers_too_large"] += 1
                loose += [(o, x) for o in inner]
                continue
            xc, ids = x.market.condition_id, [o.market.condition_id for o in over]
            cons = [*_at_most_one(ids), ("{0} -> " + _or(len(ids)), [xc, *ids]),
                    *[("{0} -> {1}", [o.market.condition_id, xc]) for o in inner]]
            written |= {(o.market.condition_id, xc) for o in inner}
            rels.append(_relationship(
                f"Number links: a bracket of '{one.event.title}' and the brackets of '{other.event.title}' it overlaps",
                why + "When the first bracket wins, the number lies in one of the brackets of the other list that "
                "it overlaps, at most one of which wins; each of those that lies inside it implies it.",
                [x.market, *[o.market for o in over]], cons, events, {**info, "cover": xc}, notes))
            stats["covers"] += 1
    # what no cover holds: a bracket inside exactly one bracket of the other list, written pairwise
    unique = {(x.market.condition_id, o.market.condition_id): (x, o) for x, o in loose}
    pairs = [pair for key, pair in unique.items() if key not in written]
    chunk: list[tuple[Bracket, Bracket]] = []
    chunks = [chunk]
    for pair in pairs:
        used = {z.market.condition_id for p in chunk for z in p}
        if chunk and len(used | {pair[0].market.condition_id, pair[1].market.condition_id}) > max_size:
            chunk = []
            chunks.append(chunk)
        chunk.append(pair)
    for chunk in chunks:
        if not chunk:
            continue
        used = {z.market.condition_id for p in chunk for z in p}
        members = [x.market for lst in (a, b) for x in lst.brackets if x.market.condition_id in used]
        cons = [("{0} -> {1}", [x.market.condition_id, o.market.condition_id]) for x, o in chunk]
        for lst in (a, b):
            cons += _at_most_one([x.market.condition_id for x in lst.brackets if x.market.condition_id in used])
        rels.append(_relationship(
            f"Number links: brackets of '{a.event.title}' inside brackets of '{b.event.title}'",
            why + "A bracket that lies inside a bracket of the other list implies it; at most one bracket of a "
            "list wins.", members, cons, events, {**info, "cover": None}, notes))
        stats["pairwise"] += 1
    # the outcomes that are not brackets: equivalent when the shared rules name them and each list has one
    if len(a.extras) == 1 and len(b.extras) == 1:
        la, lb = (_frame(m.group_item_title or "") for m in (a.extras[0], b.extras[0]))
        qa, qb = (_frame(" ".join((m.question or "").split())) for m in (a.extras[0], b.extras[0]))
        if la and la == lb and la in _frame(a.text) and _same_wording(qa, qb, a.text):
            ids = [a.extras[0].condition_id, b.extras[0].condition_id]
            rels.append(_relationship(
                f"Number links: '{a.extras[0].group_item_title}' of '{a.event.title}' and of '{b.event.title}'",
                "Code number links: both events are bracket lists with word-for-word the same rules text, and "
                "that text names this outcome for the case that there is no number to sort; it is each list's "
                "only market that is not a bracket.",
                [a.extras[0], b.extras[0]], [("{0} -> {1}", ids), ("{1} -> {0}", ids)], events,
                {**info, "cover": "default"}))
            stats["defaults"] += 1
    return rels


def _above_links(lst: NumberList, ab: AboveList, default: Market, events: Mapping[str, Event], max_size: int,
                 stats: Counter[str]) -> list[Relationship]:
    """The relationships between a bracket list and an above list of one family (module docstring)."""
    rels: list[Relationship] = []
    notes = [GRID_NOTE] if lst.gaps else []
    info = {"kind": "above", "lists": [_describe(lst)], "above_event": ab.event.event_id,
            "default": default.condition_id}
    why = ("Code number links: the bracket list and the 'above' markets are the two rule templates of one family "
           "with the same subject, deadline, definitions and resolution source, so they read the same number; "
           "the list is unbroken from an open bottom to an open top. ")
    for x, market in ab.members:
        xc = market.condition_id
        top = [b for b in lst.brackets if b.top is None or b.top > x]
        if len(top) + 1 <= max_size:
            ids = [b.market.condition_id for b in top]
            cons = [*_at_most_one(ids), ("{0} -> " + _or(len(ids)), [xc, *ids]),
                    *[("{0} -> {1}", [b.market.condition_id, xc]) for b in top if b.cut is not None and b.cut > x]]
            rels.append(_relationship(
                f"Number links: '{market.question}' and the brackets of '{lst.event.title}' that reach above it",
                why + "A number above X lies in one of the brackets that reach above X, at most one of which "
                "wins, and a number in a bracket that starts above X is above X.",
                [market, *[b.market for b in top]], cons, events, {**info, "cover": "top", "above": _num(x)}, notes))
            stats["above_top"] += 1
        else:
            stats["covers_too_large"] += 1
        bottom = [b for b in lst.brackets if b.cut is None or b.cut <= x]
        if len(bottom) + 2 <= max_size:
            ids = [*[b.market.condition_id for b in bottom], default.condition_id]
            cons = [*_at_most_one(ids), ("{0} or " + " or ".join(f"{{{i}}}" for i in range(1, len(ids) + 1)),
                                         [xc, *ids]),
                    *[("{0} -> !{1}", [b.market.condition_id, xc]) for b in bottom if b.top is not None and b.top <= x],
                    ("{0} -> !{1}", [default.condition_id, xc])]
            rels.append(_relationship(
                f"Number links: '{market.question}' and the brackets of '{lst.event.title}' that start at or below it",
                why + "When the number is not above X, either it lies in one of the brackets that start at or "
                "below X or there is no number and the list's default outcome wins; at most one of those wins; a "
                "number in a bracket that ends at or below X is not above X, and without a number 'above X' "
                "resolves No.",
                [market, *[b.market for b in bottom], default], cons, events,
                {**info, "cover": "bottom", "above": _num(x)}, notes))
            stats["above_bottom"] += 1
        else:
            stats["covers_too_large"] += 1
    return rels


def _family_frame(lst: NumberList, key: tuple[Any, ...]) -> bool:
    """The bracket questions of ``lst`` are the family's (same subject as the rules, no other
    condition, a repeated deadline equal to the rules') and every bound carries a unit letter."""
    family = next(f for f in _FAMILIES if f.name == key[0])
    m = re.fullmatch(family.frame.replace("{s}", re.escape(_frame(key[1]))), lst.frame)
    if m is None or (m["by"] and not key[2].startswith(m["by"] + " ") and key[2] != m["by"]):
        return False
    return all(a.scaled for b in lst.brackets for a in (b.lo, b.hi) if a is not None)


def find_number_links(markets: Sequence[Market], events: Mapping[str, Event], settings: Settings, *,
                      now: datetime | None = None) -> LadderResult:
    """Number links among ``markets`` (``events``: event id -> Event) - see the module docstring.
    Pure: the same input and ``now`` give the same result. Relationships are PROPOSED, source
    ``SOURCE``, sorted by id; ``stats``: bracket lists read, deferred by reason, above lists,
    pairs of lists about one number, relationships by form."""
    now = now or datetime.now(UTC)
    if now.tzinfo is None:
        now = now.replace(tzinfo=UTC)
    max_size = max(2, min(MAX_LINK_MARKETS, settings.discovery.max_ladder_size))
    by_event: dict[str, list[Market]] = {}
    seen: set[str] = set()
    for m in markets:
        if m.condition_id not in seen:
            seen.add(m.condition_id)
            by_event.setdefault(m.event_id, []).append(m)
    deferred: Counter[str] = Counter()
    stats: Counter[str] = Counter()
    lists: list[NumberList] = []
    aboves: list[tuple[AboveList, tuple[Any, ...]]] = []
    season_stats: dict[tuple[str, ...], list[Stat]] = {}
    clarified: set[str] = set()
    days: dict[tuple[str, ...], list[DayList]] = {}
    places: dict[tuple[str, ...], list[PlaceList]] = {}
    awards: dict[tuple[str, str, str], list[AwardList]] = {}
    counts: dict[tuple[str, ...], list[CountList]] = {}
    stages: dict[tuple[str, int], list[StageList]] = {}
    arenas: dict[tuple[str, bool, str], list[ArenaList]] = {}
    uefas: dict[tuple[str, int], list[UefaList]] = {}
    for event_id in sorted(by_event):
        event = events.get(event_id)
        if event is None or event.closed:
            continue
        group = by_event[event_id]
        place = read_place(event, group, events, settings, now)
        if place is not None:
            places.setdefault(place.group, []).append(place)
        award = read_award(event, group, events, settings, now)
        if award is not None:
            awards.setdefault(award.key, []).append(award)
        stage = read_stage(event, group, events, settings, now)
        if stage is not None:
            stages.setdefault(stage.key, []).append(stage)
        arena = read_arena(event, group, events, settings, now)
        if arena is not None:
            arenas.setdefault(arena.key, []).append(arena)
        uefa = read_uefa(event, group, events, settings, now)
        if uefa is not None:
            uefas.setdefault(uefa.key, []).append(uefa)
        if event.neg_risk and len(group) >= 2:
            day = read_day(event, group, events, settings, now)
            if day is not None:
                days.setdefault(day.key, []).append(day)
            count = read_count(event, group, events, settings, now)
            if count is not None:
                counts.setdefault(count.key, []).append(count)
            try:
                lst = read_list(event, group, events, settings, now)
            except _Defer as exc:
                deferred[exc.reason] += 1
                continue
            if lst is not None:
                lists.append(lst)
        elif not event.neg_risk:
            found = read_above(event, group, events, settings, now)
            if found is not None:
                aboves.append(found)
            for m in group:
                stat = read_stat(m, event, events, settings, now)
                if stat is not None:
                    season_stats.setdefault(stat.key, []).append(stat)
            if any(m.clarifications for m in group):
                clarified.add(event_id)  # a clarification on one market may speak for the whole event
    rels: dict[str, Relationship] = {}
    pairs = 0
    by_text: dict[tuple[str, str], list[NumberList]] = {}
    for lst in lists:
        by_text.setdefault((lst.text, lst.source), []).append(lst)
    for group_lists in by_text.values():
        for i, a in enumerate(group_lists):
            for b in group_lists[i + 1:]:
                if not same_number(a, b):
                    continue
                pairs += 1
                for rel in _list_links(a, b, events, max_size, stats):
                    rels.setdefault(rel.id, rel)
    keys = {id(lst): next((k for f in _FAMILIES if (k := _family_key(lst.text, f, above=False)) is not None), None)
            for lst in lists}
    for ab, key in aboves:
        for lst in lists:
            lk = keys[id(lst)]
            if lk is None or (lk[0], lk[1], lk[2], lk[4]) != (key[0], key[1], key[2], key[4]):
                continue
            if abs(lst.end - ab.end) > LADDER_MIN_GAP or lst.source != ab.source:
                continue
            if not _family_frame(lst, lk):
                deferred["family_question"] += 1
                continue
            if len(lst.extras) != 1 or _frame(lst.extras[0].group_item_title or "") != lk[3]:
                deferred["family_default"] += 1
                continue
            pairs += 1
            for rel in _above_links(lst, ab, lst.extras[0], events, max_size, stats):
                rels.setdefault(rel.id, rel)
    stat_subjects = 0
    for key in sorted(season_stats):
        group_stats = season_stats[key]
        if len({s.market.event_id for s in group_stats}) < 2:
            continue
        if any(s.market.event_id in clarified for s in group_stats):
            stats["stat_clarified"] += 1
            continue
        rel = _stat_links(group_stats, events, max_size, stats)
        if rel is not None:
            stat_subjects += 1
            rels.setdefault(rel.id, rel)
    day_pairs = 0
    for key in sorted(days):
        kinds = {d.kind: d for d in days[key]}
        if len(days[key]) != 2 or set(kinds) != {"highest", "lowest"}:
            continue  # one of the two events only, or two events asking the same extreme
        high, low = kinds["highest"], kinds["lowest"]
        if abs(high.end - low.end) > LADDER_MIN_GAP:
            continue
        found = _day_links(high, low, events, max_size, stats)
        if found:
            day_pairs += 1
            for rel in found:
                rels.setdefault(rel.id, rel)
    place_pairs = 0
    for key in sorted(places):
        group_places = sorted(places[key], key=lambda p: p.event.event_id)
        for i, a in enumerate(group_places):
            for b in group_places[i + 1:]:
                if not _place_same_text(a, b):
                    continue
                found = _place_links(a, b, events, stats)
                if found:
                    place_pairs += 1
                    for rel in found:
                        rels.setdefault(rel.id, rel)
    award_pairs = 0
    for key in sorted(awards):
        forms = {a.form: a for a in awards[key]}
        if len(awards[key]) != 2 or set(forms) != {"nominee", "winner"}:
            continue  # one of the two lists only, or two lists of one form
        found = _award_links(forms["nominee"], forms["winner"], events, max_size, stats)
        if found:
            award_pairs += 1
            for rel in found:
                rels.setdefault(rel.id, rel)
    count_pairs = 0
    for key in sorted(counts):
        group_counts = sorted(counts[key], key=lambda c: c.event.event_id)
        for outer in group_counts:
            for inner in group_counts:
                if not _count_inside(inner, outer):
                    continue
                found = _count_links(outer, inner, events, max_size, stats)
                if found:
                    count_pairs += 1
                    for rel in found:
                        rels.setdefault(rel.id, rel)
    stage_pairs = 0
    for key in sorted(stages):
        group_stages = sorted(stages[key], key=lambda x: x.event.event_id)
        sides: dict[str, set[str]] = {}
        for lst_ in group_stages:
            for team in lst_.teams if lst_.conference else ():
                sides.setdefault(team, set()).add(lst_.conference or "")
        torn = frozenset(team for team, found_in in sides.items() if len(found_in) > 1)  # one name, two conferences
        for later in group_stages:
            for earlier in group_stages:
                if later.rank <= earlier.rank or earlier.cut < later.cut or (
                        later.conference and earlier.conference and later.conference != earlier.conference):
                    continue
                found = _stage_links(later, earlier, events, stats, torn)
                if found:
                    stage_pairs += 1
                    for rel in found:
                        rels.setdefault(rel.id, rel)
    arena_pairs = 0
    for akey in sorted(arenas):
        group_arenas = sorted(arenas[akey], key=lambda x: x.event.event_id)
        for first in group_arenas:
            for lab in group_arenas:
                if first.place != 1 or lab.place == 1:
                    continue
                found = _arena_links(first, lab, events, stats)
                if found:
                    arena_pairs += 1
                    for rel in found:
                        rels.setdefault(rel.id, rel)
    uefa_pairs = 0
    for ukey in sorted(uefas):
        group_uefas = sorted(uefas[ukey], key=lambda x: x.event.event_id)
        for champion in group_uefas:
            for other in group_uefas:
                if champion.role != "champion" or other.role == "champion":
                    continue
                found = _uefa_links(champion, other, events, max_size, stats)
                if found:
                    uefa_pairs += 1
                    for rel in found:
                        rels.setdefault(rel.id, rel)
    out = [rels[k] for k in sorted(rels)]
    result_stats = {
        "bracket_lists": len(lists),
        "above_lists": len(aboves),
        "season_stats": sum(s.eligible for v in season_stats.values() for s in v),
        "season_stat_subjects": stat_subjects,
        "day_lists": sum(len(v) for v in days.values()),
        "day_pairs": day_pairs,
        "place_lists": sum(len(v) for v in places.values()),
        "place_pairs": place_pairs,
        "award_lists": sum(len(v) for v in awards.values()),
        "award_pairs": award_pairs,
        "count_lists": sum(len(v) for v in counts.values()),
        "count_pairs": count_pairs,
        "stage_lists": sum(len(v) for v in stages.values()),
        "stage_pairs": stage_pairs,
        "arena_lists": sum(len(v) for v in arenas.values()),
        "arena_pairs": arena_pairs,
        "uefa_lists": sum(len(v) for v in uefas.values()),
        "uefa_pairs": uefa_pairs,
        "deferred": dict(sorted(deferred.items())),
        "families_found": (pairs + stat_subjects + day_pairs + place_pairs + award_pairs + count_pairs + stage_pairs
                           + arena_pairs + uefa_pairs),
        "relationships": len(out),
        "links": sum(len(r.constraints) for r in out),
        "by_form": dict(sorted(stats.items())),
        "markets_covered": len({rm.condition_id for r in out for rm in r.markets}),
        "cross_event": sum(r.kind == RelationshipKind.CROSS_EVENT for r in out),
    }
    return LadderResult(out, result_stats)


DEFER_REASONS["family_default"] = "a family's bracket list has other outcomes than the default its rules name"
DEFER_REASONS["family_question"] = "a family's bracket questions are not the family's (subject, deadline, unit letters)"


def build_number_links(db: Database, settings: Settings, *, dry_run: bool = False,
                       now: datetime | None = None) -> LadderReport:
    """Find the number links of the catalog and save the new ones PROPOSED, exactly as
    ``ladders.build_code_ladders`` saves ladders (deterministic checks first; a stored id is a
    duplicate unless its rules changed or automation suspended it). ``families`` counts the
    pairs of lists about one number, ``deferred`` the bracket lists not read, by reason."""
    report = LadderReport(dry_run=dry_run)
    events = {e.event_id: e for e in db.list_events(active_only=False)}
    markets = db.list_markets(active_only=True)
    result = find_number_links(markets, events, settings, now=now)
    report.families = int(result.stats["families_found"])
    report.relationships = len(result.relationships)
    report.deferred = dict(result.stats["deferred"])
    report.stats = result.stats
    save_found(db, settings, result.relationships, markets, events, report, dry_run=dry_run, what="number link")
    return report
