# `apab study economics`: what the recorded windows are worth to a trader

This document describes `apab study economics`, the study that turns the windows the observer
recorded into what a trader could have made with them: sums and distributions by verdict class,
durations, a capital model that enters, sizes and releases trades under capital limits, and the
same figures by kind of relationship.

Read-only (observe.db, its exported detail files, the catalog's `verification_results`; every
database opened `mode=ro`, read in short statements). Safe while the observer and the nightly job
run. No network, no model call, nothing written. Code: `src/apab/observe/economics_study.py`.

```sh
apab --config ~/apab/config.toml study economics --since 2026-12-05 --until 2026-12-12          # text
apab --config ~/apab/config.toml study economics --since 2026-12-05 --until 2026-12-12 --json   # the same as JSON
  [--doubtful-roi 0.5|none] [--verdicts-from FILE_OR_DIR ...] [--detail-dir DIR ...] [--max-windows N]
  [--roi-floors 0.0025,0.005,0.01,0.02] [--pocket-shares 0,0.25,0.5,0.75,1]
  [--band 0.005:0.10] [--entry-delay-s 5] [--first-delay-s 300] [--cap-per-rel 0.02]
  [--caps 0.005,0.01,0.02,0.05,0.10] [--cap-per-event X] [--capitals 1000,5000,20000,100000,inf]
  [--exits hold,narrow:0.5] [--error-rates 0,0.0025,0.005,0.01,0.02] [--seed 1]
  [--max-days D|none] [--max-days-sweep 1,3,7,30,90,none] [--settle-h H] [--only GROUP[,GROUP...]]
  [--cases-from FILE_OR_DIR ...] [--trade-classes valid[,valid_basket][,valid_remote]]
  [--db ...] [--catalog ...]
# from another checkout against the observation's data:
PYTHONPATH=<checkout>/src python -m apab.cli --config ~/apab/config.toml study economics ...
```

## Verdict classes, units, what is reused

- **Classes** are exactly those of `study judge` (`docs/study_judge.md`): `valid` (plain), `valid_doubtful`
  (judged valid, largest window's `peak_roi` above `--doubtful-roi`), `invalid`, `uncertain`,
  `not_judged`, `partition` (negRisk partitions, never judged). `--verdicts-from` replaces the
  catalog's verdicts as there (the output says how many changed). The verdict reading, the doubtful
  rule, the file verdicts and the detail-file reader are imported from `judge_study.py`.
- **Units**, named in every table: *windows*; *relationships* (with a window in the period);
  *opportunities*: windows whose baskets share a token (`basket_sig`; a window without a basket is
  its relationship alone) and whose times `[opened, end]` intersect, chained into one group: one
  trade, the estimators' section 6.3 rule. An opportunity takes the class of its window with the
  largest `peak_profit`. Profits are USDC at the probe budget (`observe.probe_budget_usd`), after the
  modelled taker fees; returns = profit / cost; the **gap** = `open_edge` = profit / payout.
- Every table says how many rows lacked what it needs (`missing`, `without a ladder`, `could not`,
  `no truth row`). Fewer than 5 values: "(too few)" beside the numbers.
- Memory: the windows are streamed in `(opened_ms, id)` order, 2000 per statement; kept are
  float32 arrays per measure, per-relationship aggregates, the capital model's candidates (plain
  valid, inside the band) and the ids of the windows of resolved relationships. `memory` in the JSON
  counts them.

## The parts

1. **Counts.** Windows opened, relationships with a window, opportunities: per class and per UTC
   day of the opening.
2. **Sums by class**: `open_profit`, `peak_profit`, `tw_profit`, `profit_usd_s` over every window
   (a standing gap that re-opens counts each time), and two figures that count it once:
   *each relationship once at its best* (per relationship its largest `open_profit` / `peak_profit`
   in the period) and *each opportunity once* (the window with the largest `peak_profit` of each
   opportunity).
3. **Distributions** (nearest-rank quantiles p1 p5 p10 p25 p50 p75 p90 p95 p99 max, and a fixed
   histogram: USDC `<0, 0-0.1, 0.1-1, 1-10, 10-100, 100-1000, >=1000`; returns and gaps in part 5's
   bands) for plain valid, per window and per relationship (its window with the largest
   `peak_profit`): `open_profit`, `peak_profit`, `open_edge`, `open_roi`, `peak_roi`; at each ladder
   budget the profit and the return of the window's opening ladder; one compact line (n, p50, p90,
   max) per other class.
   **Capacity** per window and floor f (`--roi-floors`): the cost of the plan at the largest ladder
   budget whose return is >= f, 0 when none is. Summed per class it is the capital the windows could
   absorb at that floor, a LOWER bound: the true capacity lies below the next budget (the sum of the
   next budgets is printed beside it; windows at the top budget are open-ended and counted).
   The opening ladder: the window's first `obs_ladders` row in observe.db; on a rolled-off day the
   100 ms re-evaluation's ladder (`delay_ladders`, kept in the window row for the whole run)
   stands in (counted under `ladder_from`); a window with neither has no capacity (counted).
4. **Time.**
   (a) Duration = last sighting - opening, per class, Kaplan-Meier quantiles; a window is an event
   when it closed `gone` (or ended unseen inside a suspension), else censored (still open, loss of
   tracking, market end). Also the median weighted by `open_profit` (censored ones at their
   observed length: a lower bound).
   (b) **Time to pocket**, from the virtual positions opened in the period (each at
   `observe.vp_budget_usd`): the time from the position's opening until its bid-side value (selling
   every leg at the bids, net of fees) first reached cost + x * (guaranteed payout - cost). For x in
   0, 0.25, 0.5, 0.75, 0.9, 1 the position's own milestones (`ms_to_*`, kept for the whole run);
   other x from its marks (`obs_vp_marks`: observe.db, then the detail files). Per class: how many
   reached it, quantiles, how many never did in the recorded time and why (resolved first / stopped
   being marked / still open at the end), and Kaplan-Meier quantiles with the never-reached ones
   censored. A window without a virtual position is not counted here (none is invented).
   (c) Days to the resolution date (`deadline_ms - opened_ms`) and the annualised return
   `open_roi * 365 / max(days, 1)`.
   (d) Return per day of capital locked, over the same positions (those with a resolution date):
   *hold* = sum of gains / sum of (cost x days to the resolution date); *narrow:x* = sum of
   (x * gain when sold, the whole gain when it never got there) / sum of (cost x days locked: the
   time to x, at least 1 s, else the days to the resolution date). Medians of each position's own
   return per day beside them.
   (e) **Settle delay**: per relationship with a window in the period, the resolution seen by the
   recorder minus its deadline (`deadline_ms` of its latest window: the latest member end date), in
   hours. The resolution seen is the latest `obs_vpositions.resolved_ms` of its virtual positions
   (over the whole run; when the recorder learned every held market's final price), else the
   `obs_rel_truth.learned_ms` of a truth row in state held / violated / ambiguous (when it learned
   the latest outcome). Both are when the recorder LEARNED it: up to its check interval after the fact
   (30 min for a market past its end date, 6 h for one awaiting resolution outside the universe).
   Printed: n, p10 p25 p50 p75 p90 max of the delays at or after the deadline; how many resolved
   before the deadline (early resolutions, not part of D); how many are past their deadline at the
   end of the data and not resolved, with the hours waited so far (p50, max); the same by the time
   from the relationship's first window to its deadline. The **settle delay D** of part 7 is the
   median of the non-negative delays (n printed), `--settle-h` overrides it, and with nothing
   measured and no option D = 2 h, printed "assumed". D is never below 60 s.
5. **Bands of the opening return** (`open_roi`): `<0.25%, 0.25-0.5, 0.5-1, 1-2, 2-5, 5-10, 10-20,
   20-50, >50%` (lower edge inclusive). Per band: windows, relationships (a relationship counts in
   every band one of its windows is in), the profit sums, the share of each class by windows and by
   `peak_profit` (the invalid share by band is the tell), the truth states of its relationships, the
   median duration and days to resolution, the capacity sum per floor.
   **5b.** The plain valid windows INSIDE part 7's band (exactly the capital model's candidates) by
   the time from their opening to the deadline: past the deadline, under 1 h, 1-24 h, 1-7 d, 7-30 d,
   over 30 d, no date. Per row: windows, relationships, `open_profit` and `peak_profit` sums, median
   duration, median `open_return`, and how many were still open at the model's entry time (the
   complement of `closed_before_entry`). It says whether the catchable money sits in markets about to
   end (or already past their end date, still trading until they are resolved).
6. **The judge against how it resolved** (`obs_rel_truth`). Per class the relationships held /
   violated / ambiguous / consistent so far / without a truth row, for every judged relationship
   (and in the JSON for those with a window in the period). The relationships judged valid (or
   valid_doubtful) that resolved **violated** are listed (each is a proven judge error) with the
   failure category and confidence of the verdict, the gap of their best window and their recorded
   profit. **Realised result** per class on held / violated / ambiguous relationships: (i) virtual
   positions: `final_payout` against `entry_cost` (positions without a final payout yet counted);
   (ii) windows: the probe basket of the window (`traits.legs`: alias, outcome, shares) paid at the
   truth's final prices (`outcomes`: alias -> yes / no) against `open_cost`; a window whose legs or
   prices are unknown is counted under "could not", never guessed. The **error bound**: the
   one-sided Clopper-Pearson 95 % upper bound on violated / (held + violated) for plain valid. It
   is one-sided in meaning too: a wrong "valid" usually still resolves as claimed (the arbitrage
   fails only in the worlds that did not happen), so a clean record bounds the detectable error rate
   and the true error rate only from below.
7. **The capital model** (below).
8. **By finder**: per provenance group (`study judge`'s: the panel stratum's provenance, else the
   universe's): relationships, windows, valid relationships, `peak_profit` (all, plain valid, plain
   valid each relationship at its best), and the saturation profit per 30 days (first exit rule,
   K = the largest capital, `--cap-per-rel`) of the trades on that group's relationships.
9. **By kind and shape** (below).

## Part 7: the capital model, in plain words

Candidates: the windows of plain-valid relationships with `LO <= open_roi < HI` (`--band`, default
0.005:0.10), in the period. For each capital K in `--capitals`, each exit rule in `--exits`, a
relationship cap c (`--cap-per-rel`, and every value of `--caps` in a second table) and an event cap
e (`--cap-per-event`, default 2c):

1. **Entry time** E = opening + `--entry-delay-s` (5 s); for the relationship's first window ever
   recorded (over the whole run) opening + `--first-delay-s` (300 s: the judge's time).
2. Candidates are taken in order of E. First every position whose release time is <= E gives its
   cost back.
3. Skipped when: the window was last seen before E (`closed_before_entry`); with `--max-days D`, its
   resolution date is more than D days after E or unknown (`beyond_max_days`, under every exit
   rule); the relationship or any token of its basket is in an open position (`busy`: one position
   per opportunity at a time; a window that opens after the release can enter again); the ladder at
   E has no profitable plan (`no_plan_at_entry`). The ladder at E is the last recorded at or before
   E: the window's `obs_ladders` rows (observe.db, else the detail files) and its delay
   re-evaluations (100 ms, 1 s, 10 s), a step function.
4. **Size**: among the plans whose cost is <= min(c * K, e * K - the event's cost in use, free
   capital), the one with the largest cost whose OWN return (profit / cost) is at least the band's
   lower bound LO. So a bigger plan that adds a cent for ten times the capital is not taken (plans
   100 at 2 % and 1000 at 0.3 % with LO = 0.5 %: the 100 plan). No plan within the limit:
   `missed_capital` when the free capital is below the cheapest plan, else `missed_cap`; plans within
   the limit but none reaching LO: `below_band_at_entry`. K = inf: no limit.
5. **Exit**:
   - `hold`: profit = the whole gain (payout - cost); the cost is locked until the payout ARRIVES
     (the **release**), never earlier, never at the entry:
     1. the resolution seen by the recorder after E: the trade's own virtual position's
        `resolved_ms`, else the latest `resolved_ms` of its relationship's positions, else its truth
        row's `learned_ms` (held / violated / ambiguous), the first of these that is after E (one at or
        before E is another basket's or an older resolution, not this trade's). A resolution seen
        BEFORE the deadline (a market resolved early) releases then;
     2. nothing seen: max(deadline, E) + D (part 4e: the measured median, `--settle-h`, else 2 h
        assumed);
     3. nothing seen and that time already past at the end of the data: the money had not come by
        then; released at the end of the data + D, so it is still locked at the end
        (`past_deadline_unresolved`);
     4. no deadline and nothing seen: locked for good (counted `no_resolution_date`).
     `deadline_ms` is the market's END DATE (the latest member end date), not the payout: a market
     keeps trading after its end date until it is resolved, hours or days later. Releasing at the
     end date would let one relationship past its end date be "held to resolution" many times within
     minutes (on the recorded data, 217 of 274 trades at K = 1000 were locked for 86 s on average
     under that rule). Each run prints how its held trades were released (seen, and from which source;
     deadline + D; past the deadline unresolved; no date) and how many are still locked at the end.
   - `narrow:x`: released at the first time T >= E at which the window's virtual position's
     bid-side value reaches (cost + x * gain) * (position payout / trade payout) (the position's
     milestone when this window opened it and it came at or after E, else its first mark: exactly
     `study replay --exit-at`'s rule), before the data end, the position's resolution and the
     trade's `hold` release; profit = x * gain. Never (or no virtual position, counted
     `no_virtual_position`): held as `hold`, with the same release. So a sale only ever frees the
     capital EARLIER than holding would: with the same candidates, `narrow:x` never takes fewer trades
     than `hold` because of the release.
6. **Profit, two ways**, both reported for every run:
   - *booked*: each trade's whole profit when it is entered;
   - *accrued*: a held trade's gain accrues evenly from E to its release (step 5), and only the part
     inside the period counts (gain * (min(release, end) - E) / (release - E)); a sold (`narrowed`)
     trade counts whole at its exit; a trade without a release accrues nothing.
   **The headline** (`profit`, `profit_30d`, `return_on_capital_30d`, the saturation point, the caps
   table, the days of profit of the largest loss, the judge-error rows) is ACCRUED at a finite K and
   BOOKED at K = inf. Why: with a finite K and resolution dates beyond the end of the data, the
   capital fills up in the first days; booking the whole future gain and scaling it to a month
   pretends the same capital could do it again every week (K = 1000, one trade of cost 1000 and gain
   10 resolving 30 days after entry, 7 days of data: booked 10 * 30/7 = 42.9 a month, accrued
   10 * 7/30 over 7 days = 10 a month, the true rate). At K = inf the capital is not the limit and
   the booked figure measures the flow of opportunities.
   Per 30 days = P * 30 / days of data (the days are printed beside every such figure); return on K
   per month = that / K. Also: the capital still in positions at the end of the data (USDC and share
   of K), the cost-weighted mean lock in days of the trades with a release time (those without are
   counted), the capital in use (time average, peak; idle = K - average), the top-10 share.
   **What the headline rests on**: under each exit rule's table, for the smallest finite K and for
   K = inf, the ten relationships with the most profit on that run's basis: id, provenance group,
   shape (`pair` / `ladder` / ... from the panel stratum, as `study judge`), trades, profit and its
   share of the run's, cost summed, cost-weighted mean lock in days, the median hours from entry to
   the deadline (negative: entered after the end date), the median `open_roi` of the windows traded,
   how their releases came about, and the first 70 characters of each leg's question when the catalog
   has them (`relationship_markets` + `markets`; else only the ids). The JSON has the same list under
   the run (`top_relationships`).
7. From the K table: growth per month at the smallest K, profit per 30 days at K = inf
   (saturation, booked) with the capital that run had in positions at the end of the data (what
   saturation needs so far: still growing while positions outlive the data), and the first pair of
   capitals between which an extra dollar earns less than half of what the first K's dollars earned
   (`(P2 - P1) / (K2 - K1) < (P_first / K_first) / 2`).
8. **Strategy table** (the one that says which strategy to run): at each finite K, for every exit
   rule and each `--max-days-sweep` value (default 1, 3, 7, 30, 90, none), at the cap
   `--cap-per-rel`: trades, accrued profit per 30 days, return on K per month, mean lock days,
   capital locked at the end. The text shows the rows of the best exit rule; the BEST line names
   the row (exit rule, max days, cap) with the highest return on K per month (ties: the earlier exit
   rule in `--exits` order, then the earlier `--max-days-sweep` value).
9. **Caps**: per cap and K: profit per 30 days, idle capital, the largest single loss (the largest
   trade cost: a wrong trade can lose it whole) in USDC and in days of profit (cost / (P / days)).
   Each finite K runs at the max days of that K's BEST strategy line for the exit rule (step 8; the
   text says which per K, the JSON `by_cap_max_days`); with `--max-days` given, at that. (At "none",
   long holds taken first starve everything else, and a larger cap looked worse for the wrong
   reason.) K = inf runs at `--max-days`.
10. **Judge error** (no re-simulation, the trades of each K run, on its headline basis): for e in
   `--error-rates`, `round(e * n)` trades drawn with `--seed` are wrong; "worst case": a wrong trade
   loses its cost (and its profit is not earned); "fair bet": it earns nothing and loses its cost
   with probability equal to its gap, i.e. its expected loss is cost * gap. Beside the drawn rows,
   the seed-free expectation (each trade wrong with probability e).

**A case by hand** (the test fixture, `tests/test_e1_study_economics.py::test_capital_model_on_paper`):
K = 1000, c = 0.02 (20 USDC), e = 0.04 (40 USDC), first delay 0, period 2 days. Relationship va
(event E1): window w1 opens at 0 s (ladder 10 -> 10.3, 100 -> 102, 1000 -> 1020; deadline 10
days after its opening; its virtual position reached half its gain at 20 s) and w2 at 120 s
(10 -> 10.1, deadline 10 days after its opening); va's resolution is not seen. vb (event E1): w3
at 30 s (10 -> 10.5, ...; deadline 30 days after its opening; its own virtual position was seen
resolved at 1 day, before the deadline). The only measured delay (vb's) is negative: D = 2 h
assumed. Entries: w1 at 0 s, w3 at 30 s, w2 at 125 s.
- hold: w1 takes the 10 budget (cost 10 <= 20; gain 0.3; released at 10 d + 2 h), w3 the 10 budget
  (E1 has 40 - 10 = 30 left; gain 0.5; released at 1 d), w2 is `busy` (va holds w1). Booked 0.8.
  Accrued: 0.3 * 2 d/(10 d + 2 h) + 0.5 = 0.060 + 0.5 = 0.560, x 15 = 8.39 per 30 days: 0.84 % a
  month on 1000 (booked would say 12, 1.2 %). 10 USDC still locked at the end.
- narrow:0.5: w1 sold at 20 s for 0.15 (counts whole); w2 enters at 125 s (gain 0.1, no virtual
  position: held until 10 d + 2 h after its opening, accrues 0.1 * (2 d - 125 s)/(10 d + 2 h - 5 s)
  = 0.019); w3 held (0.5). Accrued 0.67.
- K = inf (booked): hold takes w1 at 1000 (gain 20) and w3 at 1000 (cost 500, gain 25): 45, with
  1000 in positions at the end (w3's 500 came back at 1 day).
- strategy table at K = 1000: max days 1, 3, 7 take nothing (the dates are 10 and 30 days out);
  30, 90 and none take all; the best is narrow:0.5 with max days 30.
- every trade wrong (e = 1): worst case -(10 + 10) = -20; fair bet -(10 * 0.3/10.3 + 10 * 0.5/10.5).

What is reused from `study replay` (`observe/analysis.py`): its step-function rule for the ladder at
a time and its rule for the moment a trade reaches a share of its gain (milestone, else the
position's first mark scaled to the trade). Its portfolio loop is not: it caps per trade only (no
cap per relationship or event), counts only realised profit inside the range, holds every ladder of
every window in memory and knows no verdicts; the model here is a new, smaller loop.

**Reading the headline.** A per-month figure is only as good as the handful of trades it rests on.
Read the list of the ten relationships under each table before the figure: when a few relationships
carry most of the profit, or the trades were entered on markets at or past their end date (hours to
deadline near or below 0) and released by deadline + D rather than by a resolution seen, the result
is to be checked by hand (the questions, the end dates, when the markets actually paid) before it is
believed. Part 5b says how much of the in-band money sits in markets about to end, part 4e how long
the payout took after the end date in this period and how many markets are still waiting.

**Limits of the model** (printed under part 7): depth is known by the ladder budgets only (10 to
5000 USDC; no per-level sizes); the bid side comes from the virtual positions at their own budget,
scaled to the trade; no competition for the same liquidity (every recorded plan fills); the period
is scaled linearly to 30 days; fees as modelled by the recorder, no gas, redemption or transfer
costs; per month is accrued at a finite K and booked at K = inf (above); a held position is assumed
to pay its guaranteed payout (wrong verdicts are what the judge-error rows show).

## Part 9: by kind and shape, and `--only`

Why: gaps inside a ladder or a partition are taken within a second by faster programs; money a
slower trader can take, if any, is more likely in relationships ACROSS events. Part 9 shows the
plain valid class split that way, and `--only` runs the capital model on one part alone.

**The group** of a relationship is `kind|shape`. *kind*: `obs_windows.kind` of its first window in
the period: `cross_event`, `intra_event`, `negrisk_partition`, anything else `unknown`. *shape*: the
first part of its panel stratum as `study judge` takes it (`ladder`, `pair`, `other`); `partition`
for a negRisk partition without a stratum; `unknown` when there is neither.

**Part 9** (always over every relationship, never restricted by `--only`), one line per group of
the plain valid class present in the period and a total:
- relationships with a window; windows; opportunities (part 1's, of the plain valid class, counted
  in the group of their window with the largest `peak_profit`: an opportunity whose chain touches two
  groups counts once); `open_profit` and `peak_profit` summed over every window; each relationship
  once at its best (open, peak, as part 2); the median and p90 of the opening return per window;
- duration: the Kaplan-Meier p50, p75, p90 of part 4a (censored = not closed `gone`) and the
  `open_profit`-weighted median; the share of windows **still open at 5 s, 60 s and 600 s**: windows
  whose last sighting is at least t after their opening, over the windows whose fate at t is known
  (an uncensored window, or one seen for at least t); a censored window seen for less than t is left
  out of that column (the "of n" beside the share says how many count);
- in band: part 7's candidates (plain valid, inside `--band`): windows, `open_profit` sum, how many
  were still open at the model's entry time (as part 5b);
- saturation: for each exit rule of `--exits`, the capital model at K = inf over every candidate
  (booked per 30 days, as part 8's `sat./30d`) and the number of trades, both summed over the trades
  on the group's relationships. Without `--only` these are part 7's own K = inf runs (or, without
  `inf` in `--capitals`, one extra run per exit rule); with `--only` one extra run per exit rule over
  every candidate, with D measured over every relationship, so that part 9 does not change.
Below it, for `invalid` and `valid_doubtful`: relationships / windows / `peak_profit` per group, so
the reader sees where the judge's rejects sit.

**`--only GROUP[,GROUP...]`**: a group is a kind (`cross_event`) or a kind and a shape
(`cross_event|pair`; `cross_event:pair` for the shell). With it, parts 3, 4, 5, 7 and 8 take only
the relationships of those groups (every class): the distributions, durations, time to pocket, days
to resolution, the settle table and so D, the bands, the capital model's candidates and part 8.
Parts 1, 2, 6 and 9 stay whole. The text's second line says
`only: <groups> in parts 3, 4, 5, 7, 8 (parts 1, 2, 6, 9 whole): plain valid relationships n of N,
windows n of N`; the JSON has `only` at the top level (null without the option) and part 9 under
`part9`. A name that is not a kind / shape is refused at once (the message lists them); a name that
matches no relationship of the period is refused after the windows are read, with the groups
present and their relationships. Without `--only`, part 9 leaves parts 1-8 unchanged.

```sh
apab --config ~/apab/config.toml study economics --since 2026-12-05 --only cross_event
apab --config ~/apab/config.toml study economics --since 2026-12-05 --only cross_event:pair,cross_event:other
```

An example (synthetic data, 6,000 windows, the duration table only):

```
9. BY KIND AND SHAPE (plain valid relationships with a window in the period by group kind|shape ...)
  group                         rels  windows   opps  open USDC  peak USDC | best/rel open      peak | roi p50     p90
  cross_event|pair                15     2091    639     17,296     20,756 |         1,290     1,548 |   1.06%   5.10%
  cross_event|other               17      438    428      3,529      4,235 |         1,428     1,714 |   1.04%   4.20%
  intra_event|ladder              19      982    982      7,714      9,256 |         1,446     1,736 |   1.13%   4.89%
  intra_event|pair                15      381    381      3,384      4,061 |         1,443     1,732 |   1.06%   4.13%
  total                           66     3892   2430     31,924     38,308 |         5,608     6,730 |   1.07%   4.76%
  duration (s; ...) and still open (...):
  group                         KM p50     p75     p90  pw med   cens |        open at 5 s       open at 60 s      open at 600 s
  cross_event|pair               480.8   911.1    1528   502.2    215 |   99.1% of    2089   91.9% of    2072   39.9% of    1964
  intra_event|ladder             0.521   1.062   1.814   0.464    111 |    0.1% of     871    0.0% of     871    0.0% of     871
  ...
  in band (...) and saturation (...):
  group                         in band  open USDC open at entry |        hold /30d trades |  narrow:0.5 /30d trades
  cross_event|pair                 1472     12,208          1453 |            1,181     15 |            1,181     15
  intra_event|ladder                707      5,945             1 |            41.64      1 |            41.64      1
  ...
  invalid (relationships / windows / peak USDC): cross_event|pair 3 / 76 / 996.43; ...; total 8 / 196 / 2,521
```

## What needs the rolled-off detail files (`--detail-dir`)

Samples, ladders and virtual-position marks of past UTC days leave observe.db each night
(`observe/detail.py`); the archive directory is always searched,
`--detail-dir` adds more (for example a copy of the archive share). Needed only for:

- part 7, the ladder at entry when the entry is past the window's 10 s re-evaluation (a first
  window at 300 s, a window whose ladder changed between 10 s and its entry): without the file the
  last delay ladder stands in, or the window is `no_plan_at_entry`;
- part 7 `narrow:x` exits that come from marks (the window did not open its virtual position, or
  the milestone came before the entry) and part 4b for x other than the milestones: without the file
  such a position counts as never reached (held);
- the opening ladder of part 3 is replaced by the 100 ms re-evaluation's ladder (kept in the
  window row), so part 3 does not need the files.

The output lists each rolled-off day as `file`, `partial` or `missing`. Everything else (windows,
virtual positions and their milestones, truth, verdicts) stays in observe.db for the whole run.

## What the data cannot say

- Depth between the ladder budgets and above 5000 USDC; per-level sizes.
- The bid side of a window without a virtual position, or at another budget than the position's.
- The outcome of a basket on a relationship not resolved yet (`consistent_so_far`), and of a window
  whose basket legs (traits) or final prices are not recorded.
- Whether a "valid" verdict is right when the relationship resolved as claimed (see part 6).
- Competition for the same liquidity, gas and redemption costs, and fills at the recorded prices.
- Relationships the observer did not track (no window): the figures are totals of what was
  recorded, not estimates of the catalog (`study estimates` has the panel-weighted ones).

## Each window by its own basket (`--cases-from`, `--trade-classes`)

`--cases-from` reads the judge's cases exactly as `study judge` does (`docs/study_judge.md`, "The
judge's cases"): a relationship rejected in the file with a case checked `breaks` has each of its
windows classed by its own basket:

- **valid_basket**: no case the judge found pays that window's basket less than its guaranteed
  payout (the objection does not hurt what was bought);
- **valid_remote**: some case does, and every such case needs a remote, specific event;
- **invalid**: one such case is plausible.

The two classes are their own rows, after `valid`, never added into it: parts 1, 2, 3 ("other
classes", capacity), 4 (durations; virtual positions take the class of the window that opened them),
5 (two more columns `basket%` `remote%`), 6 (a relationship in each class it has a window in; the
window baskets realised by class) and 9's second table (the classes not traded). A relationship can
have windows in several classes: it counts in each (part 1's unit line says so); "each relationship
once at its best" is per relationship and class. The header's `--cases-from:` line gives the
relationships read and re-classed, the windows without legs (they keep the row's verdict), the
cautious ones, and the windows per class. JSON `cases_from` (absent without the option).

**`--trade-classes valid[,valid_basket][,valid_remote]`** (default `valid`; the last two need
`--cases-from`): the classes part 7 trades (its candidates, part 5b) and part 9's first table
covers; the rule line names them (`plain valid, valid_basket windows with ...`), the JSON has
`part7.trade_classes` (absent at the default) and part 9's unit starts `traded classes (...)`.
Without these two options, the two classes do not exist and no part shows them.

Time and memory (scratch generator, 300,000 windows, 600 relationships, 120 rejected with cases,
a Linux container): without the option 36.8 s, peak RSS 240 MB; with `--cases-from` 36.4 s,
223 MB (the classing itself 3.5 s for 54,180 windows); with `--trade-classes` widened 39.6-42.1 s,
233-238 MB. `study judge`: 23.7 s / 328 MB without, 25.4-26.0 s / 319-325 MB with.
