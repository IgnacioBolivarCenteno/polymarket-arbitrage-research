# Estimators of the observation test (`apab study estimates`)

This document defines every number `apab study estimates` prints: the estimand (what the number
is meant to be), the formula, the assumptions it rests on, and what it cannot tell you. The code is
`src/apab/observe/estimate.py` (pure estimators on plain rows) and
`src/apab/observe/estimate_report.py` (the read-only loader, the assembly and the text report). The proof that the
estimators do what this document says is the simulation test
`tests/test_observe_estimate_sim.py` (section 11).

Notation. Times are epoch milliseconds (UTC). The study period is `[T0, T1)` (`--since`,
`--until`; default: the first session start to the last recorded coverage time). A relationship is
`r`, its panel stratum `h(r)` (`shape|provenance|tier`, fixed when its panel key was first seen,
`obs_panel.stratum`), its draw `u(r)` (`obs_panel.u`) and its panel key `k(r)`.

## 1. The design

**Panel.** `obs_panel` holds, for every relationship ever considered, its stratum and draw `u`.
The rate of a stratum is a step function of time, `pi_h(t)`: the last row of
`obs_panel_rate_history` for `h` with `set_ms <= t` (schema 7). A file without a history (schema 6
and older) has only the current rate (`obs_panel_rates`) and the estimator uses it for the whole
period (stated in the output: `rates: current only`). Rates are only ever raised (lowering is
refused unless forced) so membership is nested: `r` is a panel member at time `t` iff
`u(r) < pi_h(r)(t)`. A relationship whose stratum rate is raised mid-test joins the panel at the
raise; it then contributes from that time on, with the new rate. A forced lowering or a seed change
in the period is reported as a warning (the stored `u` is that of the current seed).

**Weights.** Everything a member contributes at time `t` (exposure, an onset, an episode, a
landscape hour) gets the weight `w = 1 / pi_h(r)(t)`. This is the Horvitz-Thompson weight of
the Poisson sample in force at `t`: at each instant the members form a Poisson sample of the
relationships of the frame with probabilities `pi_h(t)`.

**Sampling unit.** Relationships that share a panel key share a draw (they enter together).
Relationships that share a market (or an event) do not share a draw but their outcomes move
together. Both are inside one CLUSTER (section 2), and all variances are computed over clusters.

**What is not in an estimate.** Relationships tracked outside the panel (the extended set) and the
time a relationship was tracked while not a member (before its stratum was raised) are never in
an estimate. They are used only where the whole tracked universe is needed by definition: to find
overlapping episodes for the de-duplicated profit (section 6.3).

## 2. Clusters, jackknife and intervals

**Clusters.** A graph whose nodes are the relationships of the panel and of the tracked
universe, with an edge between two relationships that share a member market, or whose member
markets belong to a common event (when the catalog says which event each market belongs to). A
cluster is a connected component. Member markets come from the catalog
(`relationship_markets`), else from `obs_rel_truth.members`, else from the panel key
(`<kind>:<condition ids>`; a partition key `event:<id>` names its event). Joining on the event is
coarser than joining on the market (a market belongs to one event): it can only merge clusters,
so variances are conservative where the two differ. The report prints both counts.

**Groups.** Clusters are mapped to at most `G = 200` jackknife groups: one group per cluster when
there are at most 200 clusters, else `group = int(sha256(cluster id)[:15], 16) mod 200`
(deterministic, independent of the data's order). The cluster id is the smallest relationship id
of the component.

**Delete-a-group jackknife.** For a statistic `theta` computed from the members of a cell
(a domain, or the whole panel), let `g = 1..G_c` be the groups that have at least one
contribution in the cell and `theta_(g)` the statistic recomputed without group `g`. Then

    v(theta) = (G_c - 1) / G_c * sum_g (theta_(g) - theta)^2,   se = sqrt(v)
    95% interval of a positive ratio of non-negative totals:  theta * exp(+- t_{0.975, G_c - 1} * se / theta)
    otherwise:                                                  theta +- t_{0.975, G_c - 1} * se

The jackknife is applied to the ratio itself (not to a linearisation) and to each Kaplan-Meier
and cumulative-incidence point. Restricting the groups to the cell is the domain version: for
`G_c` groups of equal size it reproduces the with-replacement linearisation variance
`G_c / (G_c - 1) * sum_g z_g^2 / X^2` exactly, and the `t` quantile with `G_c - 1` degrees of
freedom keeps small cells honest. The log scale (a delta-method interval for `log theta`) is used
because these ratios are right-skewed: a share of time or a profit total is carried by a few long
or large episodes, and a sample without them has both a low estimate and a low variance; in the
simulation the linear interval missed almost only on that side (time shares covered 90-94%, 92-95%
on the log scale). Proportions (shares) are clipped to [0, 1]. A cell whose numerator has no
non-zero contribution (`events = 0`) gets no interval: a jackknife of zeros has no width, and
"0 [0, 0]" would claim a certainty the data do not have. Every cell prints its clusters and relationships. A cell with
fewer than `--min-clusters` (default 10) clusters is marked `unstable`; under 3 clusters no
interval is printed; when a replicate is undefined (deleting a group removes the whole
denominator) no interval is printed either.

**What the interval is for.** The cluster jackknife treats the clusters of the sample as
independent draws. It therefore estimates the variance of the estimate around the PROCESS-LEVEL
quantity (the rate at which relationships of this kind open opportunities, of which the weeks
recorded are one realisation), not only the sampling variance around the finite set of
relationships watched in these weeks: the latter would be smaller (Poisson sampling of a fixed
population has no between-cluster term). This is deliberate: the questions are about what the
market does, not about these particular weeks. The simulation checks coverage against the
process-level truth.

**Ratios (Hajek).** Every rate and share is `R = sum_s w y / sum_s w x` over the members `s` of a
cell, numerator and denominator in the same cell.

## 3. Exposure and domains

**Exposure** of a member: the union of its coverage intervals (`obs_coverage`, `start_ms` to
`end_ms`; an interval still open counts to its `last_alive_ms`), clipped to `[T0, T1)` and to the
times it was a member. An interval's blips (`blip_ms`: interruptions shorter than
`observe.coverage_blip_s` that did not end it) are subtracted pro rata (the recorder does not
store where in the interval they fell). Coverage already ends at a feed outage, lag, staleness,
sleep, shedding, unloading, resolution, session end and crash (`coverage.END_REASONS`). Unit:
relationship-days (`ms / 86 400 000`).

**Shedding.** The load controller never sheds a panel member (`controller.py`: `RelInput.panel`
is excluded from every shed, the emergency one included) and the universe never drops a panel
member for the budget (`universe._select_panel`). Coverage intervals of members that end with
reason `shed` should therefore not exist; the report counts them and the time from such an end to
the member's next interval start (`time lost to shedding`), and prints the same for every other
end reason. A non-zero shed line is a bug to investigate, not something the estimate corrects.

**Domains.** A contribution at time `t` belongs to the domain values in force at `t`:

| domain | source | when it changes |
|---|---|---|
| `kind` | `obs_universe.kind` | at a universe row change |
| `shape` | first part of the panel stratum | never (fixed with the stratum) |
| `provenance` | `obs_universe.provenance` (else the stratum's middle part) | at a universe row change (`valid_from_ms`, else `loaded_ms`) |
| `liquidity` | `obs_rel_daily.event_liquidity_min` of the UTC day (else `obs_universe.event_liquidity`) | each UTC day |
| `volume` | `obs_rel_daily.event_volume_min` of the UTC day (else `obs_universe.event_volume`) | each UTC day |
| `tag` | first of `obs_rel_daily.tags` of the day (else the catalog event's first tag) | each UTC day |

The universe value in force at `t` is the last `obs_universe` row of `r` with
`loaded_ms <= t` (the first row before the first load). A day without an `obs_rel_daily` row takes
the nearest earlier day's row, else the next one, else `unknown`. Exposure pieces are cut at UTC
midnights, at universe row changes and at rate changes, so a relationship that changes liquidity
bucket splits its exposure between the two buckets. Liquidity and volume buckets: `<1k`,
`1k-10k`, `10k-100k`, `100k-1M`, `1M+` USDC (`analysis.LIQUIDITY_BUCKETS`). `--by a,b` gives the
two-way table of domains `a` and `b`; without `--by` every one-way table is printed.

## 4. Windows, episodes and onsets

**Windows** (`obs_windows`) are written by `recorder.Observer`. Close reasons, from the code:

| class | reasons | meaning |
|---|---|---|
| END SEEN (event) | `gone` | an evaluation with usable books found no plan any more |
| MARKET END (censoring, counted apart) | `excluded` | a basket market stopped being tradeable (closed, resolved, taker delay) |
| END SEEN INSIDE A SUSPENSION (event) | `stale`, `feed_down`, `lag` classified `event` (below) | the books came back within the blip limit without a plan |
| LOSS OF TRACKING (censoring) | `stale`, `feed_down`, `lag` classified `censored`; `sleep`, `shed`, `unloaded`, `stopped`, `restart`, any other reason given to `Observer.close` | the observer stopped seeing the relationship while the opportunity was still there |
| STILL OPEN | `closed_ms` NULL, or after `T1` | censored at `min(last_seen_ms, T1)` |

**Suspensions.** When a window's books become unusable the recorder SUSPENDS it
(`recorder.Observer._no_plan`): a positive evaluation with the same basket within
`observe.window_resume_s` (5 s; read from the sessions' settings) resumes it (the gap is in
`suspended_ms`; the window stays one window and stays at risk through the gap); otherwise it is
closed at its LAST SIGHTING with the suspension's reason (`stale` / `feed_down` / `lag`) in three
situations the row does not tell apart: (i) the books came back within the limit and there was no
plan: the opportunity ended inside the suspension, an end SEEN within 5 s; (ii) the books came
back with a plan of another basket, or just after the limit: a new window opens at that moment and
the opportunity did not end; (iii) the books were not back in time: loss of tracking. Treating (i)
as censoring removes from the risk set exactly the opportunities that ended, and biases the
survival up (in a simulation with 9% of window time suspended: S(10 min) 0.081 against a truth of
0.062). The classification (`estimate.classify_suspension_closes`): when the recorder stores
the suspension's outcome (`obs_windows.end_outcome`, or the last row of `obs_window_suspensions`
for the window: `books_back_no_plan` -> event, `never_seen_again` -> censored, `new_window` /
`resumed` -> continued) it is used; otherwise it is inferred from what is stored: the coverage
interval holding the last sighting ended within `window_resume_s` of it (the outage outlasted the
blip limit, `observe.coverage_blip_s` = 5 s too) -> censored (iii); else a window of the
relationship opening within `window_resume_s + 2 s` of the last sighting -> continued (ii, merged
into the same episode with delayed entry); else -> event (i), placed at the last sighting (the true
end lies up to 5 s later: a lower bound, the mirror of a `gone` close placed at the first
evaluation without a plan). The report prints the suspended share of window time and the number of
ends inside a suspension.

`left_censored = 1` means the relationship was already profitable at its first usable
evaluation after its coverage interval began (`tracking_since_ms`): the onset was not seen.
NULL (files of schema 6 and older) is treated as "not known to be observed".

**Episodes.** The windows of one relationship are taken in `opened_ms` order. Window `B` is
merged into the episode of the previous window `A` iff (a) `A` closed by loss of tracking, (b)
`B.left_censored = 1`, (c) `B.tracking_since_ms >= A.last_seen_ms` (B's coverage interval began
after A's last sighting) and (d) no coverage interval of the relationship began after
`A.last_seen_ms` and before `B.tracking_since_ms` (else the relationship was watched in between
and the opportunity was not seen). The episode is flagged `spans_outage`. Its onset is that of its
first window; its end is that of its last window. Two opportunities separated by an unseen end and
an unseen new start inside one outage are merged wrongly; with outages short against the time
between opportunities this is rare (it can happen in the simulation too, which still shows no bias).

**Onsets.** An episode has an OBSERVED ONSET iff its first window has `left_censored = 0`, its
`opened_ms` is in `[T0, T1)`, the relationship was a member at `opened_ms`, and `opened_ms` lies in
one of its coverage intervals (with a tolerance of 2 s on both sides: coverage times have the
tracker's tick resolution, about 1 s, window times are exact). Episodes without an observed onset
are excluded from onset counts and durations and counted in the "excluded" line (left-censored,
censoring unknown, outside coverage, not a member then).

## 5. Rates, time share and durations

**5.1 Onset rate** (opportunities per relationship-day):

    R_onset = sum_e w_e 1[e has an observed onset] / sum_p w_p x_p

over episodes `e` and exposure pieces `p` (`x_p` in days) of the cell; the episode's domain is the
one in force at its onset. Assumption: the recorder opens a window at the first usable evaluation
inside an opportunity; an opportunity shorter than the time between two evaluations can be missed
(section 9). The onset is interval-censored between the last clear evaluation and `opened_ms`
(the gap is at most one evaluation interval).

**5.2 Share of exposure time in an opportunity:**

    R_time = sum_w w * t_w / sum_p w_p x_p

where `t_w` is the time of window `w` (left-censored ones included) from `opened_ms` to
`last_seen_ms`, minus its `suspended_ms` pro rata, clipped to `[T0, T1)`. Counting to the last
sighting is the recorder's own convention (landscape `opportunity_ms`); the true end of a `gone`
window lies between `last_seen_ms` and `closed_ms`, so the share is low by at most one evaluation
interval per window. A window's time is split over the days (domains) it spans.

**5.3 Duration from observed onset (weighted Kaplan-Meier with delayed entry).** For an episode with
onset `o`, each of its windows `i` gives a risk interval on the time-since-onset scale:

    (entry_i, exit_i] = (opened_i - o, end_i - o],  entry_1 = 0
    end_i = closed_ms for a `gone` close (event), last_seen_ms for an end inside a suspension (event),
            else last_seen_ms (censored), capped at T1

Only the last window can carry the event. Between two merged windows the episode is not at risk:
an opportunity that ended unseen during the outage was censored at the outage start, and one that
survived re-enters at its first sighting after it (delayed entry). Treating the merged episode as
continuously at risk would keep only the survivors through the outage and bias the survival up.
With `d_j = sum w 1[event at t_j]` and `n_j = sum w 1[entry < t_j <= exit]`:

    S(t) = prod_{t_j <= t} (1 - d_j / n_j)

Events are on the time grid of the recorded milliseconds; when there are more than 3000 distinct
event times, event times are rounded UP to a geometric grid of 3000 points from 1 ms (relative
step < 1% for durations up to weeks), which always contains the reported times. A censored exit is
rounded DOWN to the grid (it is never counted at risk at an event time after its exit); a
censoring at an event time stays at risk at that time. The pointwise band is on the log scale,
`S exp(+- t se / S)` capped at 1 (the linear band undercovered S(1 h) = 0.004 in the simulation).
Reported: quartiles `q_p = min{t : S(t) <= 1 - p}` with intervals from the pointwise jackknife
band, `[min{t: S_lo(t) <= 1-p}, min{t: S_hi(t) <= 1-p}]` (test inversion: a quantile from a
jackknife of the quantile itself is not consistent), and `S` at 1 s, 10 s, 60 s, 10 min, 1 h with
jackknife intervals clipped to [0, 1]. `excluded` (market end) is censoring: the estimand is how
long prices keep the opportunity open while its markets trade; the count of market ends is
printed. Assumption: censoring (outages, sleep, restarts, the end of the period) is independent of
the remaining duration.

**Tail rule.** The jackknife band of `S(t)` is printed only when episodes of at least 5 clusters
are still followed after `t` (entry <= t < exit) and at least 5 events lie up to `t`; otherwise
"no interval (tail)". With survivors from one or two clusters the delete-a-group replicates hardly
move and the band is far too narrow: at 20 clusters S(1 h) (truth 0.004) was covered in 0.65 of
300 runs, the misses almost all on the low side. With the rule, at 20 clusters S(1 h) gets no
interval in 150 of 150 runs and S(10 min) keeps one in 94% of them with 0.97 coverage
(`test_survival_tail_rule_at_20_clusters`). A quartile's interval needs the rule at the estimate;
its upper bound is "not reached" where the band beyond it fails the rule. Every S(t) prints the
episodes and clusters still followed after `t` and the events up to and after `t`, and a cell under
`--min-clusters` clusters is marked `unstable`. The cumulative incidence uses the same rule (events
of that outcome up to `t`).

## 6. Profit

**6.1 Per episode** (USDC, from the first window unless said):

* at onset: `open_profit` / `open_payout` (probe budget `observe.probe_budget_usd`), and the
  largest profit over the opening size ladder (`obs_ladders`, the first row of the window: per
  budget `profit` and `payout` = the guaranteed payout, i.e. the size in shares) with the payout
  at that budget;
* best moment: the largest of `peak_profit` and every ladder profit over the episode's windows;
* time-averaged: `tw_profit` over `observed_ms`, combined over the windows of the episode
  (`sum profit_usd_s / sum observed_ms`);
* after a delay `d` in 100 ms, 1 s, 10 s: `p_100ms` / `p_1s` / `p_10s` of the first window. From
  the `delays` JSON: state `open` / `open_after_suspension` -> that profit; a window closed
  `gone` before `d` -> 0 (the opportunity was gone); closed for any other reason before `d` ->
  unknown, left out of that delay (counted).

**6.2 Estimands.** Profit available per relationship-day, `sum_e w_e P_e / sum_p w_p x_p` over
episodes with an observed onset, for `P` = profit at onset (ladder maximum, else probe), best and
after each delay; and the weighted distribution of each per episode (weighted quantiles 10/50/90:
the smallest value whose weighted cumulative share reaches the level). Per-relationship profits
ARE NOT ADDITIVE: relationships that share a market show the same money several times.

**6.3 De-duplicated profit.** Over all windows of the tracked universe (panel or not), two
episodes overlap when their BASKETS share a token (`basket_sig`: the same book, the same money;
member markets of the relationship only when a window has no basket) and their time intervals
`[opened, end]` intersect; an overlap group is a connected component. Only the episode with the
largest onset profit of its group (ties: the smallest first-window id) keeps its profit, the others count
0; the panel estimate is then `sum_e w_e P_e 1[e wins its group] / sum_p w_p x_p`. This is
unbiased for "profit per relationship-day with each overlapping opportunity counted once" only if
every relationship buying those tokens was tracked at the time; where the extended set did not
track one, an overlap is missed and the figure is an upper bound (stated in the output).

## 7. Closeness ("how close do prices get")

From `obs_landscape` (hourly) and `obs_landscape_daily` (the silent hours of a day; their gap was
never below the largest threshold, so they add only to the denominator) of members. Rows are
aggregates and cannot be cut: an hour (a day) row is in the period when it overlaps `[T0, T1)`, so
the landscape's period is the requested one rounded out to whole hours (days). Weight `1/pi` at
`max(hour_ms, T0)`:

    share below threshold c = sum w * below[c].ms / sum w * usable_ms

`usable_ms` is the time with a known gap (an infinite gap, where no buyable basket covers every world,
is known and is above every threshold). The smallest gap seen of a member in a cell is the
minimum of `gap_min` over its rows in the cell; its weighted distribution over relationships is
reported by weighted quantiles (p10, p50, p90) with the share of members whose minimum is below
each threshold (a Hajek ratio, with jackknife interval); a member's weight there is `1/pi` at its
last row in the cell. A member followed for a shorter time has had less chance to come close: the
distribution is of the minimum over the exposure each member actually had. Thresholds: `observe.gap_thresholds`
(the keys found in `below`).

## 8. Validity, verdicts and ground truth

**8.1 Validity by provenance group (verification sample).** Requests with trigger `sample`
(`obs_verify_requests`) of group `g` (`sample_group`) are the panel keys with
`u_v(k) < q_g` (`u` stored with the request, `q_g` from `obs_verify_sample_rates` in force at
`T1`). Before anything else:

* ONE request per relationship: its latest `sample` request (the current definition); older ones
  are superseded (re-asked after a re-definition) and counted;
* an answer with a NULL `verdict` (an error) is dropped with its request and counted;
* the CUTOFF of a group is the last time the verifier picked one of its requests (`picked_ms`,
  else `done_ms`, of the answered ones, before `T1`). Requests made after it had no chance to be
  answered yet (a new key with a small `u` arriving today would otherwise set `q_eff` to its `u`
  and drop every earlier answer: in one constructed case, 40 answered became 0 kept); they are left out of
  this estimate and counted. The estimate is then about the relationships requested by the cutoff.

The verifier answers pending requests in increasing `u`, so among those requested by the cutoff
the answered set is a Poisson sample with threshold

    q_eff(g) = min(q_g, u of the first request (in u order) without a verdict)

(every request with `u < q_eff` has a verdict). Answers with `u >= q_eff` are left out (counted:
they were answered out of order). A verdict is a `verification_results` row of this observe.db
(`obs_uid` = its `verify_uid`) with a non-NULL `verdict`, whatever `source_trigger` paid for it (a
reused verdict is the same model's judgement of the same definition). Membership and pi are read at
the relationship's UNIT TIME, `min(T1, its last time in the universe)` (the latest of its
`obs_universe` rows, where an open change-log row means still there; `obs_rel_truth.last_in_universe_ms`;
and its coverage): a relationship that left before a rate was raised was never a member even if
its `u` is under today's rate, and a member's probability is the rate while it existed (reading
both at `T1` instead would count a relationship with u = 0.3 that left at day 1, before a raise
0.2 -> 0.5 at day 2, and give a true member weight 2 instead of 5). Weight `1 / (pi_h(unit time) * q_eff(g))`. Estimate: Hajek shares of
`valid`, `invalid`, `uncertain` among the answered members. Interval for the valid share: Wilson
score interval with the effective sample size

    n_eff = min(n, clusters, p (1 - p) / v_jk)   (when 0 < p < 1 and v_jk > 0; else min(Kish's (sum w)^2 / sum w^2, clusters))

where `v_jk` is the cluster jackknife variance of `p` (Korn and Graubard's approach with the
Wilson interval in place of Clopper-Pearson). Answers in one cluster are not independent: n_eff is
never above the number of clusters, and no interval is printed under 3 clusters or 5 answered
members (with n_eff = n, 20 answers from 2 clusters, all valid, would print [0.84, 1]). The
strong-model-only seed (`import:*` groups) is selected by a strong model's verdicts: it is always
its own row and never in the pooled row ("all groups but the seed"). The pooled row is the Hajek
share over the other groups' answered members.

**8.2 Opportunities by verdict.** Two kinds of figure:

* JUDGED VALID (probability-based): items 5.1, 5.2, 5.3 and 6.2 over the verification sample with
  weights `1/(pi q_eff)` (numerator from relationships of the sample judged `valid`, denominator
  the exposure of the whole sample), so the rate is "opportunities on valid relationships per
  relationship-day of all relationships". negRisk partitions are never requested (the exchange
  defines them): they are in it as valid with `q = 1`. When nothing is judged the report says so.
* DESCRIPTIVE: the share of episodes, of opportunity time and of profit at onset by the latest
  verdict of any request (`open`, `near`, `sample`): `valid`, `invalid`, `uncertain`, `not judged`,
  episodes weighted `1/pi`. `open` and `near` requests are made BECAUSE an opportunity appeared and
  are served by profit when the daily cap binds (`discovery/verify.py`), so these shares are
  selected on the outcome and labelled descriptive.

**8.3 Ground truth: cumulative incidence.** For each relationship with an `obs_rel_truth` row that
was a member at its unit time (8.1; for `held` and a final `ambiguous`, at most the time the
outcome was learned: it left the universe then), weight `1/pi` at that time: time origin
`first_coverage_ms` when the recorder stores it, else `first_seen_ms` (first time in the universe); outcomes `violated` at
`first_violation_ms`, `held` at `learned_ms` (state `held`), `ambiguous` at `learned_ms` when
every member resolved and one at a non-0/1 price; otherwise censored at `T1`. Competing risks,
weighted Aalen-Johansen:

    CIF_k(t) = sum_{t_j <= t} S(t_j-) d_kj / n_j,   S = KM of "any outcome"

by provenance group, at 1, 7, 30, 90 days with jackknife intervals (the tail rule of 5.3; a cell
under `--min-clusters` clusters is `unstable`). Times are when this process
LEARNED the outcome (up to the resolution job's interval after the fact).

**8.4 Verdict x truth.** Weighted (1/pi) and raw counts of members by verdict class x truth state;
and the same over the verification sample only (weights `1/(pi q_eff)`), the only version in which
the verdicts are a probability sample.

## 9. What the recording cannot see (the floor)

The observer evaluates a relationship when one of its books changes (after the runtime's debounce,
`runtime.core.DEBOUNCE_S = 0.05 s`), every `window_recheck_s` (1 s) while a window is open, and at
opened + 100 ms / 1 s / 10 s (the delay profile). A window seen at one evaluation and gone at the
next therefore lasts at least about 50 ms, and an opportunity that starts and ends between two
evaluations is never seen at all. The report reads the debounce and the recheck interval from
`obs_sessions.settings` (`evaluation.debounce_s` / `evaluation.window_recheck_s`; schema 9) and,
for files without them, takes the code's defaults and says so. From `obs_windows.last_clear_ms` it
prints how long after the last clear evaluation openings were seen (p50, p90): the onset lies in
between. It prints the number of episodes seen at a single evaluation
(`observations = 1` and one window) and the number shorter than 100 ms: these sit at the floor.

For HEAVY relationships (a probe solve dearer than `probe_backoff_free_ms`, 20 ms) the floor is
higher when `observe.probe_backoff_fraction` / `window_resolve_fraction` are on (the probe
back-off and its duty cycle, see `docs/observe_operations.md`): after three fruitless probes the next waits (cost - 20 ms) /
fraction (14 s for 300 ms at 0.02, at most `probe_backoff_max_s`), with usable books and with
unusable ones alike, so an opening is seen up to that wait late and an opportunity shorter than it
can be missed (the back-off guard, `observe.probe_backoff_guard`, and, after unusable books, one
probe at their return shorten it); a
suspended window's resume or outcome can come up to one duty wait (cost / fraction, at most
`window_resume_s` / 2) late. The report cannot tell these relationships apart from what is stored
beyond `process.cpu.plan` `top` and the counters `probe_backed_off*`; treat their onsets and
short episodes as censored by that wait. Cheap relationships are untouched.

## 10. Quantities that cannot be computed from what is stored

These quantities are recorded from observe.db schema 9 on; older files read NULL in these
columns and the estimator falls back as the last column says. `estimate_report.load_inputs`
reads the recorder's names and maps them to the names used in sections 4 and 8.

| what | recorded as (schema 9) | how the estimator reads it (fallback for older files) |
|---|---|---|
| floor of durations, evaluation rate | `obs_sessions.settings` -> `evaluation.debounce_s`, `evaluation.window_recheck_s` (also tick, reload, resolution intervals, `eval_min_interval_ms`, tokens per socket, the relaxed strategy, `code.git_commit`); per minute `obs_eval_timing` (schema 8: evaluations, interval between evaluations p50 / p95 / max) | the floor note prints the recorded debounce and recheck interval and, from `obs_eval_timing`, the median of the minutes' interval p50 and the largest p95 (else the code's defaults) |
| onset time | `obs_windows.last_clear_ms`: the last evaluation with usable books and no opportunity before `opened_ms` (kept across outages; older than `tracking_since_ms` means left-censored) | onset uncertainty, for onsets seen only (else not printed) |
| ends inside a suspension | `obs_window_suspensions` (`window_id`, `start_ms` = last usable sighting, `detected_ms`, `end_ms` = books usable again, `reason`, `outcome`) and on the window `end_unseen`, `end_bound_ms` | the window's latest suspension: `gone` -> `books_back_no_plan` (an end seen inside the suspension, between `last_seen_ms` and `end_bound_ms`; event at the last sighting, a lower bound), `lost` -> `never_seen_again` (censored), `replaced` -> `new_window` and `resumed` (the opportunity went on), `open` -> the inference of section 4 (also for older files) |
| time to truth | `obs_rel_truth.first_covered_ms` (first start of a coverage interval); `resolution_ms` = the latest Gamma `umaEndDate` of the resolved members, per member `uma_end_ms` next to `closed_ms` in `outcomes` | `first_covered_ms` is read as `first_coverage_ms`, the time origin of section 8 (else `first_seen_ms`, the first universe load); `resolution_ms` is not read |
| volume / liquidity of the market itself | `obs_rel_daily.markets[]`: `volume`, `volume_24h`, `liquidity` (Gamma, at the last catalog sync; null when Gamma omits a field), and `yes_book` / `no_book` (best bid / ask, shares and USDC within 2 cents of the best, usable) | `liquidity` / `volume`, the smallest over the members when every member has one (else the events') |
| profit after a delay at size | `obs_windows.delay_ladders`: {delay: the ladder at the 100 ms / 1 s / 10 s re-evaluation that still found a plan} | not read: the estimator uses the probe budget only (`p_100ms` ...) |
| rate history before schema 7 | `obs_panel_rate_history` (schema 7) | the current rate for the whole period (section 1) |

Two quantities are deliberately not recorded: where in a coverage interval its blips fell (pro
rata costs at most `coverage_blip_s` per blip at a midnight cut), and the basket's condition ids
(`basket_sig` gives the tokens, the catalog their markets).

## 11. The simulation (proof)

`tests/test_observe_estimate_sim.py` (about 60 s alone) runs `build_estimates` (the code of the
report) on rows written as the recorder writes them, against truths computed from the process:

1. **Main test, 200 replicates**, each a NEW population and a new panel: 120 clusters of 1-6
   relationships; two strata with onset rates 3 and 1 per day and panel rates 0.5 and 0.2 raised
   to 0.45 after day 2 of 5 (members join mid-test); a cluster effect on the onset rate
   (Gamma(2, 1/2)) and on the median duration (log-normal(0, 0.4)); coverage per cluster with
   outages (up ~ Exp(8 h), down ~ Exp(15 min)) and 30 short outages an hour (0.5-4.5 s) that
   suspend windows (about 2% of window time; windows ending inside one are closed `stale` at
   their last sighting while coverage goes on); opportunities as an alternating renewal process
   (duration log-normal, median 60 s, sigma 1.5) started before the period; a profit at onset
   ~ Exp(mean 2) and a liquidity bucket per relationship and day, independent of the rest. Truths
   by Gauss quadrature over the cluster effects: onset rate `E[1 / (1/(lambda c) + mu(m))]`, time
   share `E[mu(m) / (mu(m) + 1/(lambda c))]`, episode-weighted survival `E[r S_m(t)] / E[r]`,
   profit per day = rate x 2, the rate in each liquidity bucket = the overall rate. Checked: bias
   within 3.5 Monte Carlo standard errors, 95% coverage in 88-99% (an S(t) printed without an
   interval under the tail rule counts for the bias only).
2. **Durations in large samples**: three populations of 2000 clusters; S(10 s), S(60 s), S(10 min)
   within 3 jackknife standard errors and the median within 2% (the main test's 3.5 Monte Carlo
   standard errors at 200 replicates cannot see a 5% bias).
3. **Tail rule at 20 clusters** (section 5.3): 150 runs.
4. **Verification sample**, 150 replicates: two LLM groups (validity 0.8 and 0.5 with a Beta
   cluster effect, 80 clusters of 3) and a seed group; panel pi 0.5; keys arriving over 10 days;
   q = 40 / members; answered once a day in increasing u, 6 a day per group; 5% errors; 5% of
   relationships re-defined and asked again; late keys unanswered. Truth: the pooled validity
   0.65 (seed apart).
5. **Cumulative incidence**, 150 replicates: violated / held competing (0.01 and 0.03 per day
   times a Gamma(2, 1/2) cluster frailty), first seen over 30 days, followed to day 120, panel rates
   0.5 and 0.25; truth `CIF_k(t) = (lambda_k / lambda) (1 - (1 + lambda t / 2)^-2)`.

Measured, main test (the test's seed and seeds 7 and 8): bias within 2.0 Monte Carlo standard errors
everywhere; coverage 0.92-0.97 for onset rates (also per liquidity bucket), 0.92-0.96 for time
shares, 0.93-0.95 for profit per day, 0.92-0.98 for the survival points and the median. The onset
rates lean high by +0.3% to +1.3%: the Hajek ratio's O(1/n) bias (measured +0.6% at 120 clusters
and +0.1% at 480 without short outages; with them +0.9% and +0.6%). Large samples: S within 0.7% of
the truth (1.3 standard errors), median +1.6% on that seed (over 10 other populations of 2000
clusters the median is within +-1.5%, mean +0.3%). Tail rule at 20 clusters: S(1 h) withheld in 150
of 150 runs, S(10 min) printed in 141 with coverage 0.972. Verification: pooled bias +0.85 standard
errors, coverage 0.98 pooled and 0.95 / 0.95 per group. Cumulative incidence: bias within 0.8
standard errors, coverage 0.93-0.97.

What the simulation shows about the alternatives the design rejects: (a) rounding censored exits
UP to the next event time counts them at risk after their exit (section 5.3 rounds them down); (b) keeping a merged episode at risk through its
outage, instead of the delayed entry, gives S(1 h) about 5% too high; (c) treating ends inside a
suspension as censoring gives, with 8% of window time suspended and 1500 clusters, S(10 min) 0.086
and a median of 69 s against 0.069 and 60 s; with the classification of section 4: 0.070 and 62 s
(the median's population-to-population spread is about 1.3%); (d) the simulated short outages
must not overlap, or they are summed twice into `blip_ms` (the tracker merges them) and the rate
looks 1% high. The interval is for the process-level quantity: with a FIXED population and only
the panel redrawn, the cluster jackknife is conservative by construction (section 2): over 200
panel draws of one population the onset rates and time shares covered the finite-population value
in 98.5-100% of draws.

## 12. What this cannot tell you

* **Selection by discovery itself.** The panel is a probability sample of the relationships
  discovery PROPOSED. Nothing is known about relationships discovery never proposed; "x% of
  relationships" means x% of what discovery finds, weighted by how it finds them.
* **Durations below the floor.** Opportunities shorter than the time between two evaluations are
  missed, and ones at the floor have only a bound (section 9). The onset rate is a rate of
  opportunities long enough to be seen.
* **The first days after a member joins.** A member that joins mid-test (a raised rate, a new
  relationship) contributes from its first coverage; an opportunity in progress when it joins is
  left-censored and never counted as an onset. Rates are per exposure, so this does not bias them,
  but early exposure is thin and strata whose rates were raised late have few clusters.
* **Profits are not executable amounts.** They are read from the books as seen, at the sizes in
  the book, ignoring our own market impact, queue position, latency beyond the recorded delays,
  and other traders reacting to us. Profits after a delay are for the probe budget only.
* **A model's verdict is not the truth.** Validity is what the verification model says about the
  definition; ground truth arrives only when markets resolve, months later for many, and the
  relationships that resolve during the test are not a random subset (they are the short-dated
  ones).
* **Rates are per exposure, not per calendar time.** Time without coverage (outages, sleep) is not
  in the denominator; if opportunities are more frequent exactly when the observer is down (for
  example in market-wide bursts that also cause feed lag), the rate is biased down. The report
  prints exposure lost per reason so this can be judged.
* **Heavy-tailed clusters.** The jackknife treats clusters as exchangeable draws. When a few
  clusters carry most of the events (a cluster effect with a very long tail), the sample often
  misses them and both the estimate and its variance are low: with a log-normal(0, 2) cluster
  effect on 120 clusters the onset rates and time shares covered the truth in only 0.79-0.84 of
  runs (0.73-0.87 in a second run of the same simulation). Every cell prints the share of its numerator
  carried by its 5 largest clusters: 22% typically in the simulation's design, 56% with the
  log-normal(0, 2) effect; when it is above about 50%, read the interval as too narrow.
* **Clusters are only as good as the membership data.** Relationships of one event that share no
  market and whose events are unknown fall in different clusters; their correlation is then not in
  the interval.
