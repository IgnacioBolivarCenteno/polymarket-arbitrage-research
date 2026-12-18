# What the observation measured, and why the project stopped

The system in this repository was built to answer one question before any money was put at
risk: **do logically guaranteed arbitrage opportunities on Polymarket pay enough, for a small
operator, to be worth trading?** To answer it, the recorder (`apab observe`) followed every
relationship in the catalog against the live order books for five and a half days, and two
studies (`apab study economics`, `apab study judge`) turned the recording into numbers.

The answer was no, and the project ended there. This page gives the figures and the reasoning.
Every figure below comes from a file in [`observation-2026-12/`](observation-2026-12/), which
holds the unedited text output of the studies (only a local file path was shortened). Nothing
here involved real money: no order was ever placed.

## The observation

- Period: 5 December 2026, 12:50 UTC, to 10 December 2026, 16:28 UTC, on one laptop, without
  a restart of the supervisor.
- About 35,000 open relationships followed at the end (52,673 in the catalog), on about
  115,000 outcome tokens over 236 WebSocket connections; 61 million feed records archived.
- 153,186 arbitrage windows read by the studies, on 1,331 relationships. A window is a stretch
  of time during which a basket of outcome tokens could be bought for less than the least it
  pays in every possible resolution, after the exchange's taker fees.

(The first two points are from the run's operations log; everything else is from the study
files.)

## Finding 1: most of the apparent profit sits on relationships that are wrong

A verifier model (Claude Opus, called "the judge" in the code) ruled on every relationship that
opened a window, reading the full market rules. Of the opening profit the recorder saw, 88.7%
was on relationships the judge rejects, and 0.5% on relationships it accepts without
reservation (`judge-study.txt`, part 1). A relationship that looks like free money is usually a
relationship whose logic is broken: an implication written the wrong way round, two markets
whose rules differ in a deadline or a tie-break.

The share of windows the judge accepts falls quickly with the size of the gap
(`economics-base.txt`, part 5):

| Return at opening | Windows | Accepted by the judge |
|---|---|---|
| under 0.25% | 98,369 | 96.1% |
| 0.5% to 1% | 12,630 | 82.1% |
| 1% to 2% | 3,972 | 49.7% |
| 2% to 5% | 2,988 | 14.1% |
| 5% to 10% | 2,366 | 5.9% |
| over 10% | 11,881 | under 1% |

How far the judge can be trusted was measured three ways (`judge-study.txt`, part 1, and
`economics-base.txt`, part 6):

- On a random sample of relationships, drawn per source so that it is unbiased, the judge
  accepted 321 of 331 (97.0%, 95% interval 94.5% to 98.4%).
- 343 accepted relationships resolved during the observation. None resolved against the logic
  the judge had accepted (upper 95% bound on the error rate: 0.87%).
- 404 simulated positions on accepted relationships were paid out: cost 18,837 USDC, payout
  18,930 USDC, none at a loss.

## Finding 2: real windows are small and close in a fraction of a second

For the windows on accepted relationships (`economics-base.txt`, parts 2 to 4):

- Half of them last under 0.24 seconds, three quarters under 4.3 seconds. Half of their profit
  is in windows that last under 1.6 seconds.
- Counted once per relationship at its best moment, their opening profit over the whole period
  adds up to 1,495 USDC, at a probe size of about 1,000 USDC per basket.
- A position is slow to leave. Selling the basket back at its cost was possible for 64% of the
  simulated positions, and then only after a median of 3.8 hours; the others wait for the
  markets to resolve, typically weeks to months away. The cheap offer that opens a window
  disappears, and the prices one could sell at do not move.

## Finding 3: what a trader would have earned

The capital model in `study economics` replays the recording as a trader with a fixed capital:
it enters a window a set time after it opens, holds one position per relationship, caps each
relationship at 2% of capital, sells when the gap has halved or else holds to resolution, and
counts profit as it is earned over the time the capital is locked. Results per month, as a
percentage of capital and in USDC (the "BEST at K" lines of the files named):

| Reaction time | 1,000 | 5,000 | 20,000 | 100,000 | File |
|---|---|---|---|---|---|
| 0 s, every relationship judged beforehand | 8.6% (86) | 7.4% (369) | 2.6% (527) | 0.7% (717) | `economics-instant.txt` |
| 0 s | 4.7% (47) | 4.0% (201) | 1.5% (290) | 0.4% (390) | `economics-react-0.txt` |
| 0.1 s | 3.1% (31) | 2.9% (145) | 1.0% (208) | 0.3% (297) | `economics-react-0.1.txt` |
| 0.2 s | 2.4% (24) | 2.4% (121) | 0.9% (185) | 0.3% (296) | `economics-react-0.2.txt` |
| 1.2 s | 1.7% (17) | 2.4% (120) | 1.0% (202) | 0.3% (318) | `economics-react-1.2.txt` |
| 5 s | 1.5% (15) | 2.2% (109) | 0.9% (172) | 0.25% (249) | `economics-base.txt` |

In every row but the first, the first window of a relationship waits for the judge (one minute,
or five minutes in the last row).

Reading the table:

- **Reaction time matters only below 0.2 seconds.** Between 0.2 and 5 seconds the result does
  not change; the gain is all in the first tenth of a second, where the competition is other
  automated traders with machines next to the exchange.
- **Judging every relationship beforehand nearly doubles the best case**, because the first
  window of a relationship is the richest. But about 2,000 new relationships appear per day
  (`judge-study.txt`, part 3), a judgement costs about 0.067 USD at API prices, and nobody
  knows in advance which of them will open a window: roughly 4,000 USD a month to judge them
  all, against a best case of a few hundred.
- **The percentages hold only on small capital.** The same few hundred USDC a month are spread
  over whatever capital is committed. With unlimited capital the trades entered in a month pay
  out about 1,400 to 2,500 USDC in the end, most of it months later.
- These are paper figures at the prices shown, with no competitor. Real fills would be worse.

Variations do not change the picture: a wider or narrower band of returns
(`economics-band-low.txt`, `economics-band-high.txt`), a larger cap per relationship
(`economics-cap5.txt`), other exit rules (`economics-exits.txt`, where selling at cost as soon
as possible earns 0.21% a month at 5,000 USDC), or an entry after one second
(`economics-fast.txt`).

## Finding 4: the slow, semantic relationships exist but do not pay

The original thesis was that the money would be in relationships between different events that
only a careful reading of the rules reveals, and that such gaps would last. Restricted to
relationships across events (`economics-cross.txt`, `economics-cross-pair.txt`,
`economics-cross-slow.txt`) the model earns 94 USDC a month at 5,000 USDC of capital and 151 at
20,000, and 78 and 121 when it enters only after 30 seconds. Some of those gaps do last, but
they are thin: held to resolution, half of the cross-event windows return under 1.5% a year
and three quarters under 3.3% (`economics-cross.txt`, part 4c), less than a bank deposit pays.
They persist because nobody wants them at that price.

Two further classes were tried near the end. The judge was asked to list, for each rejected
relationship, every way the rules allow the claimed logic to fail. A window was then classed by
its own basket: unaffected by any such case, affected only by cases the judge calls remote, or
affected by a plausible one (`src/apab/observe/basket_cases.py`). Adding the first class, and
then the second, raises the cross-event result to 110 and 139 USDC a month at 5,000 USDC
(`economics-cross-basket.txt`, `economics-cross-remote.txt`). The second class is not
reliable. Its largest entry in `judge-study.txt` is a ladder of price thresholds written the
wrong way round, for which the judge called "remote" an outcome that the market was pricing
as likely. A judgement of how remote a case is needs the price as a second check.

## Why the project stopped

Three ways of trading the recorded opportunities were set a bar before the final study, and
each missed it:

| Way of trading | Bar (USDC a month) | Measured |
|---|---|---|
| As built: react in seconds, from a home machine | 500 at 5,000 to 20,000 of capital | 109 to 172 |
| Relationships across events only | 500 | 94 to 151 |
| A fast trader next to the exchange, no delay | 5,000 at 20,000 of capital | 527 |

What remains for a newcomer is a race measured in milliseconds against established automated
traders, for a few hundred USDC a month in the best case, or sub-1% returns on capital locked
for months. Neither justifies the cost and the risk of operating it. One wrong verdict on a
relationship costs about a month of the profit shown above.

One variant was left unmeasured: posting resting orders at the basket's prices instead of
taking existing offers. It removes the speed handicap and adds the risk that only one side of
the basket fills. Measuring it would need a separate study of the archived trades.

## The files

All from the same recording (153,186 windows, 5.65 days). `economics-*.txt` are outputs of
`apab study economics --since 2026-12-05` with the options shown; `--cases-from` (the judge's
lists of cases for the rejected relationships) was given to every run.

| File | Options |
|---|---|
| `economics-base.txt` | defaults: entry 5 s after opening, 300 s for a relationship's first window, returns 0.5% to 10% |
| `economics-fast.txt` | `--entry-delay-s 1 --first-delay-s 60` |
| `economics-react-0.txt`, `-0.1`, `-0.2`, `-1.2` | `--entry-delay-s 0` / `0.1` / `0.2` / `1.2`, each with `--first-delay-s 60` |
| `economics-instant.txt` | `--entry-delay-s 0 --first-delay-s 0` |
| `economics-instant-wide.txt` | the same with `--band 0.001:0.1` |
| `economics-band-low.txt`, `economics-band-high.txt` | `--band 0.0025:0.05`, `--band 0.01:0.1` |
| `economics-exits.txt` | `--exits hold,narrow:0,narrow:0.25,narrow:1` |
| `economics-cap5.txt` | `--cap-per-rel 0.05 --capitals 2000,5000,10000,20000,50000` |
| `economics-cross.txt` | `--only cross_event` |
| `economics-cross-pair.txt` | `--only cross_event:pair` |
| `economics-cross-slow.txt` | `--only cross_event --entry-delay-s 30 --first-delay-s 60 --band 0.005:0.2` |
| `economics-cross-basket.txt` | `--only cross_event --trade-classes valid,valid_basket` |
| `economics-cross-remote.txt` | `--only cross_event --trade-classes valid,valid_basket,valid_remote` |
| `judge-study.txt` | `apab study judge --since 2026-12-05` |
| `screen-survey.txt` | how the title screen had classed the pairs of events behind known cross-event relationships |

The method of each study, with the meaning of every column, is in
[`docs/study_economics.md`](../docs/study_economics.md) and
[`docs/study_judge.md`](../docs/study_judge.md).
