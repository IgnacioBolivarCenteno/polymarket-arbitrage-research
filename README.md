# APAB: LLM-discovered arbitrage relationships on Polymarket, verified and measured

APAB is a research system that uses language models to find **logical relationships between
prediction markets** ("if A resolves Yes, B must resolve Yes", "at most one of these can
happen"), checks each one with deterministic code and an independent verifier model, and then
watches live order books for moments when a basket of outcomes costs **less than the least it
can pay in every possible resolution**.

It was built end to end, run against live market data in paper mode, and then stopped on its
own measurements: the opportunities are real but do not pay enough for a small operator
([what it found](#what-it-found)).

> **Status: finished research project, paper trading only.** No order was ever placed and no
> real money was involved. This public release contains no real-money trading code: it reads
> public market data and simulates trades, and a configuration that asks for live trading fails
> at load.
>
> **Where you are matters.** Polymarket restricts trading from a number of countries
> ([its list](https://docs.polymarket.com/api-reference/geoblock)), and national regulators
> restrict the site in others: Spain's gambling regulator was reported to have ordered it
> blocked in May 2026. Check what applies to you. Nothing here is financial or legal advice.

## The LLM pipeline

The hard part is not the arithmetic. It is knowing, among tens of thousands of markets, which
ones are logically tied by their **resolution rules**, and being right about it, because a
relationship that is wrong looks exactly like free money.

1. **Screen.** A small model (Claude Haiku) reads one line per event, in overlapping blocks,
   twice, and flags the pairs of events where one outcome could force or exclude another.
2. **Propose.** For each flagged pair, four independent Haiku runs read the **full rules** of
   the markets and propose constraints in a small logic language
   (`A -> B`, `at_most_one(A, B, C)`, `A <-> not B`). Plain code finds the regular families
   without a model: multi-outcome events, threshold and deadline ladders, price and number links.
3. **Check.** Deterministic code parses every constraint, enumerates the possible resolutions,
   rejects contradictions and trivial claims, and merges the runs by agreement.
4. **Verify.** An independent, stronger model (Claude Opus) gets the rules and one job: find a
   scenario in which the claimed logic breaks. It must name the counterexample, test each
   implication in both directions, and list every way the rules let the claim fail.
5. **Approve.** A person approves relationships before anything is traded on them.

The models never see a price and never place an order.

**Measured, not assumed:**

| Question | Result | Where |
|---|---|---|
| On markets with a known answer, how many true relationships does a proposer find? | Code alone 72%. Two Haiku runs plus code 95% with no false claim. Sonnet 98%, Opus 100%. | [benchmarks/discovery](benchmarks/discovery/README.md) |
| Of the related pairs of events that exist, how many does the pipeline ever show a proposer? | 47% with the first grouping. The audit led to the screen-and-pair protocol above, which finds 80% (95% interval 69 to 90%) of valid cross-event constraints. | [benchmarks/coverage](benchmarks/coverage/README.md) |
| Is the verifier right in the field? | It accepted 97% of a random sample. Of 343 accepted relationships that resolved, none resolved against it. 88.7% of the apparent profit sat on relationships it rejects. | [results](results/README.md) |

## What was built

- **Catalog and relationship store.** Every open event and market from the public catalog API,
  with change tracking: when the exchange edits the rules of a market, relationships that rely
  on it are suspended until checked again.
- **Discovery pipeline.** The five steps above, with prompt variants selected by benchmark,
  usage caps, resumable runs, and a nightly job.
- **Solver.** A mixed integer linear program over every possible resolution of a relationship,
  the full depth of the order books, the exchange's fees and minimum order sizes. It reports a
  basket only if it stays profitable when every order fills at its worst allowed price.
- **Paper trading.** Simulated fills against the live book after a realistic delay, partial
  fills, recovery of a half-filled basket, early exit when prices correct, payout at resolution.
- **Recorder (`apab observe`).** A long-running observer of about 35,000 relationships and
  115,000 order books: several worker processes, a compiled core in Rust for the feed path
  ([`rust/apab_core`](rust/apab_core): order books, message decoding, socket readers), a
  supervisor with restart and memory guards, a raw feed archive, a local dashboard, and a
  self-check command.
- **A judge on the first window.** When a relationship first shows an opportunity, the verifier
  is called at once (median 26 seconds) instead of the next night.
- **Studies.** `apab study economics` replays a recording as a trader with a given capital and
  reaction time; `apab study judge` measures the verifier against random samples and against how
  markets resolved.

About 88,000 lines of Python and a small Rust crate (4,200 lines), with about 4,500 tests.

## What it found

Five and a half days of recording (5 to 10 December 2026, 153,186 windows) gave a clear answer.
The full write-up with every figure is in [results/README.md](results/README.md).

- **Real windows are small and gone in a fraction of a second.** Half of the windows on verified
  relationships last under 0.24 seconds.
- **Reaction time matters only below 0.2 seconds.** A trader reacting in 5 seconds and one
  reacting in 0.2 seconds earn the same: about 2.2% a month on 5,000 USDC, which is about 110
  USDC, and it does not grow with capital. An instant trader with every relationship verified
  beforehand would earn about 370 USDC a month on 5,000, as a best case with no competitor.
- **Capital gets stuck.** The cheap offer that opens a window disappears, the prices to sell at
  do not move, and positions wait hours, or until the markets resolve months later.
- **The slow, semantic relationships exist but do not pay.** Gaps between different events can
  last for hours, but held to resolution half of them return under 1.5% a year.

What is left for a newcomer is a race measured in milliseconds against established automated
traders for a few hundred USDC a month, or sub-deposit returns on capital locked for months.
The project was stopped there, before any money was put at risk. That was the purpose of
building the recorder and the studies first.

## Architecture

```mermaid
flowchart LR
    G[Catalog API] --> C[Catalog and rule-change tracking]
    C --> K[Code layers: partitions, ladders, price and number links]
    C --> S[Title screen: Haiku]
    S --> P[Proposers: Haiku x4, full rules]
    P --> D[Deterministic checks and merge]
    K --> R[(Relationships)]
    D --> R
    R --> V[Verifier: Opus]
    V --> A[Human approval]
    B[Order-book feed] --> M[Solver: MILP over every resolution]
    A --> M
    M --> X[Paper trading]
    B --> O[Recorder]
    R --> O
    O --> T[Studies]
```

Details: [docs/architecture.md](docs/architecture.md) (design),
[docs/strategy.md](docs/strategy.md) (what counts as an arbitrage and why),
[docs/contracts.md](docs/contracts.md) (module interfaces),
[docs/observe_operations.md](docs/observe_operations.md) (the recorder),
[docs/study_economics.md](docs/study_economics.md) and
[docs/study_judge.md](docs/study_judge.md) (the studies), and
[docs/research/](docs/research/) (notes on the exchange's APIs and mechanics).

## Run it in paper mode

Requirements: Python 3.11 or newer, and a network that can reach Polymarket's public data APIs.
No account, key or credential is needed.

```bash
git clone https://github.com/IgnacioBolivarCenteno/polymarket-arbitrage-research.git
cd polymarket-arbitrage-research
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements.lock && pip install -e . --no-deps
apab init                      # creates config.toml and the database
apab catalog sync              # downloads the open markets (a few minutes)
apab discover negrisk          # relationships of multi-outcome events, no model needed
apab rel approve --all-verified --kind negrisk_partition
apab scan                      # one pass over the current order books
apab monitor --duration 600    # paper trading for ten minutes
apab report                    # opportunities seen and simulated results
```

The model-based discovery (`apab discover llm`, `apab discover verify`) needs access to Claude,
through the Claude Code command line with a subscription or through an API key; see
`config.example.toml`. The compiled core is optional
([docs/core_build.md](docs/core_build.md)).

Tests: `pip install -e ".[dev]" && pytest` (about 20 minutes; nothing in the suite touches the
network).

## Repository layout

| Path | What it holds |
|---|---|
| `src/apab/discovery/` | screen, proposers, prompts, deterministic checks, verifier, benchmark scorer |
| `src/apab/logic/` | the constraint language and the enumeration of resolutions |
| `src/apab/arb/` | the solver, fees, ladders |
| `src/apab/execution/` | paper trading, positions, risk limits |
| `src/apab/observe/` | the recorder, its dashboard, the studies |
| `src/apab/polymarket/` | clients for the public catalog, order-book and WebSocket APIs |
| `rust/apab_core/` | the compiled core of the recorder's feed path |
| `benchmarks/` | the discovery benchmark and the coverage audit, with data to rerun the scoring |
| `results/` | the outputs of the studies on the December 2026 recording, and the conclusion |
| `docs/` | design, operation, methods, research notes |

## Limits and risks

- Arbitrage on a prediction market is not risk-free in practice: a relationship can be wrong, a
  market can resolve against its apparent rules, a basket can fill on one side only, and capital
  is locked until resolution.
- The figures in `results/` are paper figures at displayed prices, from one period of five and a
  half days.
- The benchmark and result files name real markets by their ids and questions as they stood at
  the time. They are a record, not current data. The rules text that the models read belongs to
  Polymarket and is not redistributed here; it can be fetched from the public catalog API.
- The verifier is a model. Its error rate was bounded, not shown to be zero.

## Use of AI

The code in this repository, and many of its design decisions, were produced by Claude
(Anthropic's models, working through Claude Code) under my supervision: I set the goals, chose
between the options, reviewed the results and made the decisions, including the decision to
stop. Inside the system, Claude Haiku screens event titles and proposes relationships, Claude
Sonnet is the stronger proposer used in the benchmarks, and Claude Opus is the verifier.

## Licence

[MIT](LICENSE).
