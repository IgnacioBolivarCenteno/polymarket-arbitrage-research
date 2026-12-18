# APAB architecture

This document describes how APAB is built: the package layout, the relationship database and
how relationships are discovered and verified, the arbitrage math, execution and its safety
gates, storage, and the monitor at run time.

APAB finds groups of logically related Polymarket markets, writes the logic down in a small
formal language, and watches live order books for moments when buying a combination of
outcome tokens costs less than the minimum it is guaranteed to pay out, in *every* possible
resolution of those markets.

The guiding principle: **LLMs only propose and review logic. Every decision that moves money
is made by deterministic, unit-tested code** (state enumeration + linear programming over live
order-book depth). An LLM never sees a price and never places an order. When anything is
uncertain (a book, a fee schedule, a market's identity, an order's fate), the code fails
closed: it skips the market, refuses the trade or stops trading until a human has looked.

```
                 daily / on demand                                      continuously
 ┌──────────────────────────────────────────────┐   ┌─────────────────────────────────────────────┐
 │ catalog sync (Gamma API) ──► SQLite catalog   │   │ CLOB check of every watched market           │
 │   └► rules-change check (suspends relations)  │   │ WebSocket market feed ──► local order books  │
 │        ▼                                      │   │        │ (REST /books resync)                │
 │ negRisk partitions, code ladders (no LLM)     │   │        ▼                                     │
 │ candidate groups ─► LLM proposer runs (∪)     │   │ dirty relationships ──► solver (LP/MILP)     │
 │   (Claude Code CLI or Claude API)             │   │        ▼                                     │
 │ proposed ─► observe ─► discover verify        │   │ opportunity gates + risk limits              │
 │   (verifiers, verdict templates) ─► verified  │──►│        ▼                                     │
 │   ─► active (human approval or auto policy)   │   │ executor: paper trading (simulated fills)    │
 └──────────────────────────────────────────────┘   │        ▼                                     │
                                                    │ journal + database ──► positions: early exit │
                                                    │ or hold to resolution                        │
                                                    └─────────────────────────────────────────────┘
```

## 1. Package layout

```
src/apab/
  models.py              shared dataclasses (Market, BookSnapshot, Relationship, Opportunity, ...)
  config.py              settings (TOML file + environment), safety gates
  logic/
    dsl.py               constraint language: tokenizer, parser, AST, 3-valued evaluation
    states.py            enumerate feasible worlds -> StateSpace, payoff vectors
  arb/
    fees.py              fee model (USDC cost of a fill at a price)
    ladders.py           order books -> fee-adjusted ladders; YES/NO book consistency check
    solver.py            LP/MILP: max guaranteed value over feasible worlds and book depth
    detector.py          relationship + books -> gated Opportunity
  polymarket/
    http.py              shared REST client: retries, backoff, client-side rate limit
    gamma.py             Gamma REST client (events/markets catalog, market clarifications) -> Market/Event
    clob.py              CLOB public REST client (books, /clob-markets records, history, time)
    reconcile.py         cross-check catalog markets with their CLOB records (ids, negRisk, fees)
    ws.py                WebSocket market-channel client (subscribe, parse, reconnect, ping)
    books.py             OrderBookStore: apply snapshots/deltas, staleness, resync
  storage/
    db.py                SQLite schema + repository functions
    journal.py           write-ahead journal of bookings (executions, exits, payouts); write_with_retries
  discovery/
    catalog.py           sync the Gamma catalog into the DB (retires markets only after a complete listing);
                         refresh market clarifications
    negrisk.py           auto-generate negRisk partition relationships
    candidates.py        deterministic candidate grouping, rules fingerprints
    llm.py               LLM backends: Claude Code CLI (subscription) and Claude API
    prompts.py           proposer / verifier prompts and output schemas
    pipeline.py          propose (runs unioned) -> deterministic checks -> N verifiers (inline) or
                         PROPOSED (on demand) -> status/approval; verdict-template reuse;
                         rules-change suspension; code ladders at the start of a run
    slots.py             value tokens of market text (numbers, dates, times), skeletons, infer_year
    ladders.py           code ladders: threshold / deadline families found without an LLM
    templates.py         verdict-template keys (relationships identical up to their values), audits
    verify.py            verification on demand (`apab discover verify`), observed ones first
    compare.py           recall check: the bulk proposer on groups the top proposer analysed
    benchmark.py         gold sets, offline prompt export, reply scoring, sampling, merging, live runs
  observe/               `apab observe` (records opportunities, never trades) and the study:
    universe.py          which relationships are observed (observe.statuses: proposed ones too)
    analysis.py          `apab study report|export|replay`: counts relationships verified/active now
  execution/
    base.py              Executor: pre-checks, leg ordering, submission, recovery, exits
    paper.py             paper gateway (fills simulated against live books after latency; consumed
                         liquidity kept in the database across restarts)
    risk.py              exposure / per-trade / daily-loss limits, loss hard stops, kill switch
    positions.py         open baskets: early exits, resolution payouts (+ their hard stop), P&L
  monitor.py             asyncio orchestrator wiring feed -> detector -> executor -> positions;
                         single-instance lock; `build_report`
  cli.py                 `apab` command line (typer)
```

## 2. The relationship ("correlation") database

A **relationship** is a set of binary markets, each given an alias, plus constraints that hold
in every possible joint resolution. Example, the case that motivated the project:

```
markets:  TRUMP, VANCE, HALEY, ...   (candidate markets in "Presidential Election Winner")
          REP                         ("Will a Republican win the presidency?")
constraints:
  at_most_one(TRUMP, VANCE, HALEY, DESANTIS, OTHER_R1, ..., HARRIS, NEWSOM, ...)
  REP <-> (TRUMP or VANCE or HALEY or DESANTIS)
```

If an unlisted Republican could win (the candidate event has an "Other" outcome or new
candidates can be added), the second line is **false** and the arbitrage is not risk-free. This
is exactly the kind of detail the verifiers and the human approval step exist to catch.

Lifecycle: `proposed → verified → active`, or `rejected`; `active → suspended | retired`.
`proposed` means found (by an LLM proposer or the code ladders) and through the deterministic
checks, but not verified yet: with `discovery.verify_mode = "on_demand"` (the default)
relationships wait there until `apab discover verify` verifies them (2.6). `verified` means
`num_verifiers` independent verifiers accepted it, or it took the verdict of an identical
verdict template (2.6), which never activates it automatically. Automatic suspensions: the
rules-change check (2.4) also suspends proposed and verified relationships, a template audit
that disagrees suspends the relationships that inherited that template's verdict (2.6), and a
position that resolves below its guaranteed payout suspends its relationship (section 4). Only
`active` relationships are traded; `apab observe` also watches `proposed` and `verified` ones
(`observe.statuses`), and the study counts only `verified` and `active` ones. Approval policy
(`discovery.approval_mode`):

| mode | effect |
|---|---|
| `manual` (default) | every relationship needs `apab rel approve <id>` |
| `auto_negrisk` | negRisk partitions (mechanical, see 2.1) auto-activate; LLM ones need approval |
| `auto_all` | LLM relationships also auto-activate, but only when every verifier answers "valid" with high confidence and suggests no weaker constraint, and the relationship covers every open market of any negRisk event it touches; otherwise they stay `verified` for a human |

### 2.1 negRisk partitions (no LLM)

A negRisk event ("Who will win X?") is a set of binary questions of which **at most one**
resolves YES. Generated automatically per event with constraint `at_most_one(all questions)`.

It is upgraded to `exactly_one(...)` only when the outcome set is known to be closed
(verified by an LLM verifier reading the rules *and* approved). Reason: Polymarket can add new
questions to a negRisk event later, and augmented events have placeholder / "Other" outcomes.
If an unlisted outcome wins, a "buy every YES" basket pays **0**. The "buy every NO" basket is
safe either way: with NO on all n listed questions the payout is n-1 if a listed outcome wins
and n otherwise. Placeholder questions that exist on-chain but are not tradeable are kept as
aliases without tokens, so the solver accounts for the worlds in which they win.

A partition's id is derived from the event and its member set, so a new question creates a new
partition. A human hold carries over: if the event's latest partition was suspended or rejected,
the new one starts in the same state (with the approval cleared). A partition retired because
its event left the catalog gets its previous status back when the event returns (its approval
too if its logic is unchanged; a human hold always comes back).

### 2.2 Constraint DSL (`apab.logic.dsl`)

One constraint per line. `#` starts a comment. Identifiers are market aliases
`[A-Za-z_][A-Za-z0-9_]*` meaning "this market resolves YES". Reserved words (case-insensitive):
`and or not true false` and the function names below.

```
expr    := iff
iff     := implies ( ("<->" | "==") implies )*      # left-assoc, binary semantics
implies := or ( "->" implies )?                     # right-assoc
or      := and ( ("or" | "|") and )*
and     := not ( ("and" | "&") not )*
not     := ("not" | "!") not | atom
atom    := "true" | "false" | IDENT | FUNC "(" expr ("," expr)* ")" | "(" expr ")"
FUNC    := exactly_one | at_most_one | at_least_one | all | none | implies | iff | xor
```

Semantics: `exactly_one(a,b,..)` exactly one argument true; `at_most_one` ≤ 1; `at_least_one`
= or; `all` = and; `none` = not or; `implies(a,b)` = a -> b; `iff(a,b)` = a <-> b; `xor(a,b)` = a != b.
Evaluation supports three-valued logic (True / False / Unknown) for pruning during enumeration.

### 2.3 Feasible worlds (`apab.logic.states`)

`enumerate_states(aliases, constraints) -> StateSpace` returns every assignment of booleans to
aliases that satisfies all constraints. Top-level `exactly_one`/`at_most_one` constraints over
plain identifiers become categorical groups (n or n+1 choices instead of 2^n); the rest is a
backtracking search with three-valued pruning. Hard caps: `max_states` worlds (default 20 000)
and a deterministic work budget of `WORK_PER_STATE` (2 500) x `max_states` constraint-node
evaluations. The cap on worlds alone does not bound the search, since constraints decided only
once every alias is set make it try all 2^n assignments. Exceeding either raises `TooManyStates`,
and so does a relationship with more markets than the recursion allows (about a thousand); a
constraint nested too deeply is a DSL error. A proposal that hits any of these is saved REJECTED
with a `state space: ...` problem, and the detector refuses such a relationship. The checks of
one proposer reply also share a `WorkBudget` of `REPLY_WORK_BOUNDS` (2) such bounds, so a reply
with many costly proposals holds a run up for at most about two enumerations: the proposals left
when it runs out (`WorkBudgetExhausted`) are not checked: not saved, never a pass. The group is
analysed again by later runs (the proposals saved earlier are duplicates then), but only for
`BUDGET_ATTEMPTS` (3) such replies: after the third it is marked seen, with `not_checked` and
`budget_replies` in its seen summary, and its unchecked proposals are dropped until the group's
markets or their rules change, so a reply that varies between calls cannot spend a proposer call
every run. When aliases repeat a market the checks stop before the state space is enumerated, at
most 10 backwards date-ladder pairs are named per relationship, and a REJECTED relationship stores
at most 50 problems (the first 25, a '... and N more' line, the last 24), so one reply's work and
storage stay bounded.

Sanity analytics used by verification: `forced` (aliases constant across all worlds: usually
a bug), `is_unconstrained` (every combination feasible: no arbitrage possible), state count.

Payoff of a token in a world: YES pays 1 if the alias is true else 0; NO pays the opposite.
A 50-50 resolution (both tokens pay 0.5) is not a world; it is reported as a stress test
(`void_stress`, recorded in the opportunity's notes).

### 2.4 LLM discovery (`apab.discovery.pipeline`)

For each candidate group the tier's proposer is called `top_proposer_runs` (top tier, default
1) or `proposer_runs` (bulk tier, default 2) times with one prompt; each reply holds
relationships over the group's markets, and the replies are unioned by relationship id: of the
copies of one relationship the most confident one is processed (high > medium > low; the
earliest run among equals) with the edge cases and risks of every copy merged, so the run order
never decides whether a relationship is rejected for "proposer confidence is low". A group is marked seen only when every run
succeeded. Candidate groups leave taker-delayed markets out (`discovery.skip_taker_delayed`:
they are never traded) and any event may anchor a cross-event group
(`min_event_liquidity_usd = 0`). Each proposal goes through deterministic checks first (`check_relationship`: valid DSL, known
markets, feasible and constrained state space, ...), before any verifier call. Three of them
target classic mistakes, judged on the feasible worlds and the catalog, never on alias names:

* **one winner per negRisk event.** At most one question of a negRisk event resolves YES and any
  of them can be that one, so constraints must allow each member to win while the
  relationship's other members of that event resolve NO. `CUT_50 -> CUT_25` over Fed rate
  buckets, `A <-> B` inside one event, or `ALICE or BOB` in a relationship over the complete
  set ALICE, BOB, OTHER (it rules out OTHER winning) are rejected.
* **no forced winner.** A claim that at least one of some negRisk questions resolves YES is
  rejected unless those questions are exactly the event's complete (Protocol-V2) outcome set
  (questions can be added, and "Other" can win). This exemption applies to this rule only.
* **date ladders run earlier -> later.** Inside one `cumulative_markets` event ("by June",
  "by December", or daily "by Dec 31" / "by Jan 1"), a member that ends on a later calendar day
  (UTC; a date-only end date names its day) than another must be able to resolve YES while the
  earlier one resolves NO, since the event can happen between the two dates. A ladder written
  backwards, or an equivalence across dates, is rejected. End dates on the same day, and timestamp
  end dates less than 12 h apart even across UTC midnight, are time-of-day noise (thresholds
  measured at one moment) and are not judged; daily rungs 24 h apart are distinct. Members of
  different events are left to the verifiers; an end-date spread, differing resolution sources
  and 50-50 exposure are recorded as risk notes, not problems.

Proposals that pass are verified right away with `verify_mode = "inline"`; with "on_demand"
(the default) they are saved PROPOSED (checks, fingerprints, proposer and risk notes recorded,
no verifier call), and `apab discover verify` verifies them later (2.6), the same way.
Verifying means `num_verifiers` independent verifier calls, each seeing the same event
context the proposer saw (event rules, flags, the other markets of the event) and only the
canonical form of the constraints. A verdict counts only if it says "valid", with more than low
confidence and no counterexample. Both prompts show each market's clarifications (official notes
Polymarket published after listing it) after its rules, untruncated and oldest first, and the
system prompts say they are part of the rules and override the rules text where they differ.
Market text is untrusted input: it is fenced, and character runs that could fake a fence or a
section are neutralised. Under `approval_mode = "auto_all"` a relationship still waits for a
person when a verdict is not highly confident or suggests weaker constraints, when it has
negRisk members of an event it does not fully cover, or when two of its members share a
cumulative event and one has no end date (the ladder's direction cannot be checked).

**Rules changes.** Every saved LLM relationship records what it was checked against: a
fingerprint of each member's rules (question, rules text, resolution source, end date, event
description and, only when it has any, the clarifications Polymarket published for it;
whitespace and date formatting do not count) and the market set of every negRisk event it has
members of. `check_rules_changes` compares them with the current catalog and suspends any
proposed / verified / active relationship whose logic may no longer hold:

* a member's rules changed (a new clarification included) or the member vanished
  (`rules changed: <aliases>`);
* a negRisk event it uses gained or lost questions: a question added later may be an outcome
  the relationship does not cover (the note names the event and its new markets);
* the negRisk checks of `check_relationship` (one winner, no forced winner), run again on the
  current catalog within `strategy.max_states` (the bound discovery checked them with), fail,
  or cannot be done because the worlds are too many or too costly to enumerate
  (`state space: ...; the negRisk check cannot be done`);
* `auto_all` activated it and one of its negRisk events now lists an open market it does not
  cover: auto_all required full coverage, so that market may have been added since (the note
  ends `auto_all approved it as covering every open market of the event, so they may have been
  added since`). This holds whether or not the event's market set was recorded;
* an LLM relationship with no recorded fingerprints has nothing to compare with and fails
  closed (`rules not recorded: ...`); a row that lacks only some of the recorded parts gets them
  recorded.

Clarifications are not in Gamma's event listing: `catalog.refresh_clarifications` fetches them
(`/market-clarifications`, one request per market) and stores those that changed. Failed and
cancelled rows are ignored; pending, queued, successful and unknown ones count. A market without
clarifications has the same fingerprint as if clarifications were not part of it, so only a
market with clarifications can change its fingerprint through them. A fetch that fails (an HTTP error,
a 404, an unexpected response) never erases what is stored, and the market's rules count as
unknown, not unchanged: `catalog sync` warns, `discover llm` skips the group, and the monitor
keeps the relationships using it out of trading until a refresh succeeds (section 8). The
refresh runs during every `apab catalog sync` (members of every rules-checked relationship),
at the start of every `apab discover llm` run (the same members, then each candidate group's
markets right before it is analysed) and at every monitor (re)load (members of every ACTIVE
relationship that is not a negRisk partition).

The details (note, changed aliases, event changes, uncovered markets, check problems and the
catalog state at that moment) are kept in `verification["rules_change"]`. The check runs after
every `apab catalog sync` that listed an event or stored a changed clarification, at the start
of every `apab discover llm` run and at every monitor (re)load; `catalog sync` and
`discover llm` print each suspended relationship with its note. The monitor fails closed: when
the suspensions cannot be saved (another process holds the database write lock) or the check
fails, the read-only `rules_changes` (the same assessment, writing and logging nothing) names
what it would suspend, and those relationships are not entered for that (re)load
(`Monitor.status()["rules_excluded"]`; open positions on them keep their exits); every
relationship the check covers is kept out if even that fails. Saved relationships are
date-checked again only through a new verification, which a change of their rules (end dates
included) brings about.

A suspended relationship comes back only through a person or a new verification (code
ladders: see below). When a person
activates it (`apab rel resume` / `rel approve`), `settle_rules_change` compares the catalog of
that moment with the state the suspension recorded: if it is unchanged, the person accepted it
and it becomes the new baseline; if not (the edit was reverted, or the catalog moved on), nothing
is accepted: the record is dropped and the relationship is checked against the baseline it was
verified on (or last accepted) again, so the next check suspends it again for any difference
from that baseline, a later return of the recorded state included. The CLI prints the
suspension note and which of the two happened. A discovery run that proposes it again verifies
it again in place (`DiscoveryReport.reverified`). So that it is proposed again even when its
candidate group's key did not change (a question added outside a capped group, an old row, a
failed negRisk re-check), `run_discovery` queues the candidate group of every relationship the
rules check suspended, once per suspension (`groups_reopened`); if the proposer does not
propose it then, it stays suspended until a person acts. A person's suspension or rejection is
never queued again, nor is a suspension for a basket that resolved below its guaranteed payout
(section 4). A code ladder (2.6) has no candidate group to reopen: the code ladders at the start
of the next `discover llm` run (or `apab discover ladders`) find its family again in the current
catalog and save it PROPOSED in place (history kept, approval dropped, compare-and-set), to be
verified on demand again; if the family no longer holds, it stays suspended. negRisk partitions
are not rules-checked: their logic is enforced on-chain.

**A person's decision wins.** Every write that keeps a relationship tradeable or re-verifies it
(a discovery run saving its result, the rules check recording an acceptance, a baseline or a
dropped record, a group reopened) is a compare-and-set on the row it read
(`Database.save_relationship(expected_updated_at=...)` or `insert_only=True`): a status change a
person (or the monitor) saved meanwhile is kept, and `discover llm` lists the relationship whose
result it did not save among its errors. The rules check's suspension is a compare-and-set too;
when it loses the race it decides again on the stored row: nothing to do once that is rejected,
suspended or retired (so a person's reject stands and no discovery run reopens it), else that
row is suspended with its status notes kept. If it still cannot be saved after three attempts,
the check finishes the other relationships and raises `RulesCheckNotSaved` (the monitor then
falls back to `rules_changes`; `discover llm` lists it among its errors; `catalog sync` lists the
suspensions it did save, prints the error and exits with code 1).

### 2.5 Catalog sync (`apab.discovery.catalog`)

`apab catalog sync` pages through every open Gamma event and upserts events and markets.
Markets and events still open in the database but no longer listed are marked closed, but
**only after a listing known to be complete**: no HTTP or pagination error, no `--max-events`
cut-off, a non-empty listing, and not served by Gamma's deprecated offset endpoints (they can
skip rows). A keyset page that comes back empty but still carries a cursor does not end the
listing. Otherwise nothing is retired (a false retirement would also retire the negRisk
partitions built on those markets). A market the WebSocket feed reported resolved
(`Database.mark_market_closed`) is never reopened by a sync, even while Gamma still lists it
open. Upserts keep each market's stored clarifications. After the listing the sync refreshes
the clarifications of every member of a rules-checked relationship (section 2.4), so
`--max-events 0` refreshes only those; the rules check then runs if an event was listed or a
clarification changed, and its suspensions are printed even when the listing itself failed.

### 2.6 The discovery protocol: code ladders, verification on demand, verdict templates

Goal: capture as many logical relationships as possible, at the lowest cost, with no (or a
negligible number of) mistakes. Proposing is cheap (a bulk Haiku proposer costs about $0.003
per group, API-equivalent); verifying is not (an Opus verifier call costs about $0.09). So the
stages run cheapest first, and verification is targeted and reused:

1. **Catalog** (`apab catalog sync`), with each market's creation time (`Market.created_at`,
   Gamma `createdAt`, else `startDate`).
2. **Code** (free, deterministic): negRisk partitions (2.1) and **code ladders**
   (`apab.discovery.ladders`): families of markets whose full comparison text (question, rules,
   resolution source, group item title, event title and description, clarifications) is
   identical except for one number or date, consistently substituted. A whitelisted comparator
   must govern every occurrence of that value and every rules reference to it, and all must
   agree: UP ("above", "more than", "at least", "3+", "or more": a higher threshold implies
   every lower one), DOWN ("below", "at most", "or fewer") or BY (a date under "by", "before",
   "no later than", "between <unchanged start> and": an earlier deadline implies every later
   one). Anything else ("on <date>", ranges and bins, spreads, ranks and chart positions,
   races (also with the value in the second leg: "reach $150k before it dips below $X"), outer
   counts bounded from above or exactly ("fewer than 3 earthquakes of magnitude X+", "only once
   by D"), window lengths ("over 10 consecutive days"), numbers that name the comparand ("the 200
   day moving average", "the 2024 high", a version), deadlines over totals or comparisons
   ("outperform ... between Nov 1 and D") or over a state without a number ("worth more than
   Apple by D"), negations, mixed units, unclear references) is deferred to the LLM proposers
   and counted by reason. A question that is only a line ("Points O/U 9.5") is read from the
   rules, and only when they state the Yes side and its complement as the No side, agreeing.
   UP/DOWN members must end within 12 h of each other; BY members need deadlines with a known
   year, end dates in deadline order and no deadline more than a day after its end date. When
   the rules start the window at market creation, a link is nested only if the implied market
   was created no later than the implying one (+1 h); otherwise (or when a creation time is
   unknown) it is still proposed with a risk note: every market shown is live now, so from now
   on the windows agree. A ladder is a chain of one implication per neighbouring pair, split into
   chunks overlapping by one market above `discovery.max_ladder_size`; its id is the one an LLM
   proposal of the same chain gets, so the two deduplicate. It is saved PROPOSED (source
   `code:ladder`) only after the pipeline's deterministic checks pass (else not saved at all),
   insert-only, except that a stored ladder whose rules changed, or that automation suspended,
   is saved PROPOSED again in place when its family still holds (2.4). `run_discovery` runs this
   at the start of every run (`discovery.code_ladders`), after the rules check and before any
   cost-cap check; `apab discover ladders` runs it alone. Measured with `apab discover ladders
   --dry-run` on a catalog snapshot of 8 November (111,823 open markets, 15,863 candidates;
   now = 8 Nov 20:00 UTC): 1,478 families (1,103 UP, 40 DOWN, 335 BY), 4,981 links over 6,434
   markets, 334 of them NBA player-prop O/U lines read from both rules sides; the count depends
   on `now` (games that ended drop out).
3. **LLM proposers** (2.4): top tier x `top_proposer_runs`, bulk tier x `proposer_runs`, unioned.
   The system texts carry the notes `discovery.prompt_notes` / `verifier_notes` name
   (`prompts.NOTES`): `live_now` (every market shown is open and unresolved now, so windows that
   started at creation or at a past date agree from now on, not a counterexample by itself; the
   user message then starts with `Current time: YYYY-MM-DD HH:MM UTC`, so the system text stays
   the same across calls), `outcome_sets` (exactly_one only when the rules route every case to a
   listed outcome) and `shared_5050` (a 50-50 clause with the same trigger in every member
   breaks no ladder or equivalence; one in only some members does). Each market shown has a
   `created:` line.
4. **Deterministic checks** (2.4): problems -> REJECTED, no LLM call.
5. **Observation** (`apab observe`): observes PROPOSED relationships too (`observe.statuses`
   default `["proposed", "verified", "active"]`), provisionally, so the verification knows which
   ones show windows.
6. **Verification on demand** (`apab.discovery.verify`, `apab discover verify`): the queue is the
   PROPOSED relationships (and those a template audit suspended; never a person's hold): first
   every one with windows in `observe.db` (opened read-only while `apab observe` writes it), best
   `peak_profit` first, then longest total window duration; with `--all` the rest (top tier
   first, then the liquidity of their most liquid event, then oldest). Each one is read again
   from the catalog (clarifications refreshed first), checked again (problems -> REJECTED), then
   verified like an inline proposal (verdict template or `num_verifiers` verifiers, stopping at
   the first dissent; the auto_all rules), and saved compare-and-set. The discovery limits apply
   per invocation (all `--loop` passes): `max_llm_calls_per_run`, `max_cost_usd_per_run`, the
   shared `max_cost_usd_per_day`, the usage-limit stop; calls are recorded with purpose `verify`.
   Code ladders are verified this way in either `verify_mode` (inline runs never verify them).
7. **Verdict templates** (`apab.discovery.templates`, `discovery.template_reuse`): a complete
   automated verifier outcome ("valid" when all `num_verifiers` accepted, "invalid" on any
   dissent (an uncertain or low-confidence verdict included) is stored under the
   relationship's template key, only after the relationship itself was saved. The key is equal
   only for relationships whose members read the same up to their values (per-field skeletons,
   flags, event structure, the event's other markets, the constraints between corresponding
   members) with the same order, equality and sign pattern of every value (small values, ordinals
   and 50/100% exactly; the order across units too, cents and percent as fractions of their base,
   so "60¢ -> $0.50" and "40¢ -> $0.50" differ), so a weekly series' date ladders share one key
   and swapped deadlines do not. When the members are not all one wording, their numbers may be
   tied by arithmetic rather than order (two candidates' vote shares sum to at most 100%), so
   then every number that is not year-like keeps its exact value (key format 2, `tpl2-`).
   A later relationship with the key takes the verdict without verifier calls: "invalid" ->
   REJECTED, "valid" (from at least `num_verifiers` verifiers) -> VERIFIED, never ACTIVE by
   auto_all (it needs a verification of its own for that). A deterministic share
   (`template_audit_share`, `int(sha1(id + key)[:8], 16) / 2**32 < share`) is verified for real
   instead and compared; any real verification that disagrees marks the template in conflict
   (never reused or rewritten again), also one whose verifiers ran while another process wrote
   the template with the other verdict (`Database.store_verdict_template` writes atomically and
   never overwrites a verdict with the opposite one) and suspends every VERIFIED / ACTIVE relationship that
   inherited it (compare-and-set: a person's decision wins), which the verify queue then verifies
   on its own. Measured on the 1,478 code ladders of the 8 November snapshot: 1,452 distinct
   keys (13 shared keys cover 39 ladders). The event's other markets and the subjects' names differ between most families, so reuse mostly
   pays off for LLM proposals of recurring series.
8. **Study** (`apab study report|export|replay`, `apab.observe.analysis`): counts only windows,
   virtual positions and landscape rows of relationships that are VERIFIED or ACTIVE in the
   catalog now (`--catalog`, default `general.db_path`); the rest is reported as excluded, by
   status. `--include-unverified` also counts PROPOSED ones (provisional). Without a readable
   catalog nothing is filtered and the report says so in a warning.

**Benchmark** (`apab.discovery.benchmark`, `apab discover benchmark export|score|sample|merge|
run`, files under `benchmarks/discovery/`): a gold file (groups with full market and event data,
gold relationships, traps, unknowns) measures a proposer configuration's recall (gold items
implied by its proposals, per repeat and as union@N), precision (supported / trap / unknown /
malformed), mistakes (trap hits), cost and the code ladders' contribution. Implication is
decided by enumerating worlds; more than 16 markets without an answer counts as undecided, never
dropped. On gold_v1 (30 groups, 182 markets, 87 gold items): Haiku v1 68, Haiku v2 49, their
union 76, Opus 84, code ladders 24 (all supported), Haiku v1 + code 74.

## 3. Arbitrage math (`apab.arb`)

### 3.1 Ladders

For each token we build an **ask ladder**: price levels `(price, size, unit_value)` where
`unit_value` is the USDC cost per *received* share including fees (bids: net proceeds per share).
Only each token's OWN book is used: the YES and NO books of a market are mirrored views of one
set of resting orders (a NO bid at q is a YES ask at 1-q), so adding liquidity from the
complementary book would double count. Levels priced above `max_price` (default 0.995) are
dropped; at most `max_levels_per_token` levels are used.

A market is skipped (its alias still constrains the worlds) when it is not tradeable, when it
delays taker orders at all (`taker_delay_ms` != 0, e.g. sports, whatever
`strategy.max_taker_delay_ms` says: no gateway can fill an order there, see section 4), when
its fee schedule is unusable, or when its two books contradict
each other: a crossed book, best asks YES + NO < 1 or best bids YES + NO > 1 cannot all be
current (the orders behind them would have matched), so a stale book would otherwise show a
phantom "merge". The detector then marks both books dirty until a fresh snapshot arrives.

### 3.2 Solver (`apab.arb.solver`)

**Limit safety.** Every leg is sent as ONE limit order priced at the deepest ladder level it
walks. Such an order may legally fill every share at that limit price (a competitor takes the
cheap levels first), and a FOK BUY (signed for `shares·L` USDC) that fills below its limit may
spend all of that on more shares (taker price improvement), each charged a taker fee at a price
between the best ask `b` and `L` (each maker's, the average or the limit: not confirmed
against the live exchange; the code marks such points `VERIFY-LIVE`). So a
plan is only acceptable if it still meets its threshold with every leg valued at its worst case,
fees included:

```
worst_case_payout + Σ sells·(L − fee(L)) − Σ buys·W(L) − baseline ≥ min_improvement
Σ buys·W(L) ≤ budget                                          (the budget bounds the worst-case spend)
W(L) = L + max_{p ∈ [b, L]} fee(p) · L / b                    (per share; ladders.worst_buy_cost)
```

`W(L)` is `L + fee(L)` for an order that only takes the best level, and exactly `L` on a
fee-free market. It is the one worst-case BUY cost used everywhere: by the solver's limit row
and budget row, the detector's profit at limit prices (`Opportunity.cost_at_limits`), the
executor's pre-send check and its between-legs check (`limit_cost` / `_leg_cost_bound`, for every
BUY (fee-free ones at `shares x L`) from the lowest ask it can fill at: the plan's or the
current book's), and paper booking (the highest fee per share between the best level a fill took
and its limit, on every share a price-improved fill takes), so on a book that shows no cheaper
ask than the plan saw a limit-safe basket books at least `min_profit_usd` within its budget and
the sequential re-check does not stop it mid-basket. A cheaper ask that appears before sending
raises a fee-enabled BUY's worst case (more shares, more fees); the pre-send check counts every
BUY so (a fee-free one at all of its `shares x L`, as paper books it, also in a basket that
mixes fee and fee-free markets) and sends nothing when less than `min_profit_usd` would be left
or the worst case exceeds the execution's budget (on unchanged books it is `cost_at_limits`,
which the detector and the solver already held to both); one that appears during the order's
own latency is booked by paper as it would be charged. The deepest-level binaries fix `L` (and
the ladder fixes `b`), so the per-share coefficient is a constant of each segment and the MILP
stays linear.

The MILP models this exactly: each token side is one order whose deepest level is chosen by
one-hot binaries; on that level's segment the walked value, the notional and the value at the
limit are all linear in the size. Further rows: the payout in every feasible world, minimum
order size and minimum notional, and **exclusivity**: one plan never sells a token and buys the
other outcome of the same market (or the token itself), because a YES bid and a NO ask are the
same resting orders. For entries, optional ratio rows `z ≥ (1+min_roi)·cost` and
`(1−min_edge)·z ≥ cost`.

The LP relaxation is solved first (it settles the common "no arbitrage" case alone), then an
exact rounding heuristic, and HiGHS branch and bound only when needed (0.1% gap). The time limit
`solver_time_limit_s` covers LP and MILP together. The plan is rounded down to the 0.01 share
step, re-priced by walking the ladders and re-verified; a rounding shortfall triggers one
re-solve with a raised threshold, otherwise the plan is dropped. Because the payoff is evaluated
over every feasible world, the same solver handles complete baskets, implications (`A -> B`: buy
YES B + NO A), equivalences, party-vs-candidate sums and any mix: for entries, for recovery after
a failed leg (holdings, buys and sells) and for early exits (sells only).

### 3.3 Opportunity gates (`apab.arb.detector`)

Fresh books only: every book must be consistent (not dirty) and its feed connection alive within
`max_book_age_ms`. Hard gates, in order:

1. no open market of the relationship ends within `exclude_ending_within_minutes`;
2. `guaranteed_profit ≥ min_profit_usd` on the walked cost;
3. **profit at limit prices** `guaranteed_payout − cost_at_limits ≥ min_profit_usd` (the
   detector re-checks the solver's invariant and records `Opportunity.cost_at_limits`);
4. positive guaranteed payout;
5. lock-up gates: a known resolution date and `days_to_resolution ≤ max_days_to_resolution`.

Then the ratio gates: `roi ≥ min_roi`, `profit/guaranteed_payout ≥ min_edge` and, where the
lock-up gates apply, an annualised return `roi·365/days ≥ min_annualized_return`. When the most
profitable plan fails only a ratio gate (thin-edge depth dilutes it), the solver is asked again
with the ratios as constraints, so a smaller, better basket is still found. Then the risk manager
must approve.

Settlement classification: equal YES+NO of one market → `merge`; NO on every question of a
negRisk event whose markets charge no convert fee (`neg_risk_fee_bips`: the larger of the
market's and the event's Gamma `negRiskFeeBips`; an invalid value counts as 10 000 bips, so such
a basket is never priced as a fee-free conversion) → `convert`; otherwise `resolution` (hold, or
sell early when prices correct). **With `execution.onchain_settlement = false` (the default),
merge and convert baskets are held to resolution like any other**, so the lock-up gates apply to
them too and paper trading does not book an instant profit that needs an on-chain merge or
convert. `onchain_settlement = true` is a what-if simulation of that settlement.

## 4. Execution (`apab.execution`)

**Leg risk is the main way an arbitrage bot loses money.** Polymarket has no atomic
multi-order transaction: if leg 1 fills and leg 2's liquidity vanishes, we hold an unhedged
position. Mitigations, all implemented in `base.py`:

1. Every leg is a limit order at the planned worst price: fill-or-kill BUYs, fill-and-kill SELLs.
   Nothing is ever sent without a price cap. A FOK BUY is bounded by what it may spend (shares x
   limit): one that fills below its limit may receive more shares than its size, a normal fill
   (on the exchange: taker price improvement; paper books the worst case, exactly its size at its
   limit).
2. **Pre-check (re-walk).** Right before sending, every leg is checked against the CURRENT fresh
   book (after the paper gateway's consumed-liquidity view), and the whole basket is re-priced on
   those books with fees. Nothing is sent when a leg no longer fits at its limit, when the
   re-priced basket no longer makes `min_profit_usd` or exceeds the budget, or when filling every
   leg entirely at its limit price could cost more than the guaranteed payout.
3. Legs go most-fragile first (least slack between needed size and depth), and before each
   further leg the remaining ones are re-priced: if finishing the basket could no longer make
   `min_profit_usd` or would exceed the budget, the entry stops and recovery decides
   (`execution.leg_submission = "batch"` sends all legs at once instead).
4. If a leg fails, **recovery** re-solves from what is actually held, on fresh books: complete the
   basket at worse prices, unwind at the bids, or a mix, whatever is worth most in the worst case
   (at most 3 rounds: enough for liquidity that first fails inside recovery to fail again, be
   distrusted and be worked around). Recovery restores the hedge and never adds exposure: a
   recovery BUY of a token is capped at the planned shares of that token minus what is held (0 for
   a token outside the opportunity; after an exit, at most what the exit sold of it). The rule
   holds per plan, not per order: a recovery plan improves the worst-case value of what is held
   if its legs fill at their limit prices (the solver guarantees it). When one of its sells
   under-fills, the rest of the plan goes out only if it still improves the worst case of what
   is held then (every share at its limit price); otherwise the round stops ("... no longer
   improves the worst case of what is held (a sell under-filled); stopped to re-plan"). A plan can
   also stop part-way when a later FOK BUY is killed. Either way the next round re-plans from
   what is held. Liquidity that keeps failing is no longer trusted (asks after 2 failed buys,
   bids after 2 failed sells, mirrored onto the complementary token).
5. **Unknown order state.** A gateway raises `OrderStateUnknown` when it cannot tell whether an
   order reached the exchange (e.g. a timeout while posting it). The executor then stops at once
   (no further legs, no recovery orders) and flags the result `state_unknown`; the risk manager
   trips the kill switch until a human has reconciled with the exchange. A gateway may also halt
   itself (its `halted` attribute); the executor then sends nothing more.
6. **Kill switch (reduce-only mode).** While `data/KILL` exists no entry leg and no exit leg is
   sent: the executor checks right before each order, so a
   switch that appears mid-entry or mid-exit stops the remaining legs (noted as not sent; not
   counted as liquidity failures). Recovery orders still go out, BUYs included, because each
   recovery plan restores the hedge and improves the worst case of what is held (item 4); they
   are passed as `reduce_only=True` to gateways that declare `supports_reduce_only` (paper does).
   See section 5.
7. **Markets that delay taker orders** (`Market.taker_delay_ms` != 0, e.g. sports) get no order
   at all (no entry leg, no recovery order) unless the gateway declares
   `fills_delayed_orders = True`, which the paper gateway does not: the exchange answers such
   an order "delayed" and cancels every order not matched at once, and paper refuses them to
   match. The ladders already leave these markets out (section 3.1); a basket
   that still has such a leg is aborted before any order is sent, with a note that the market
   "delays taker orders", and recovery skips their tokens.
8. Every fill and every step is recorded in the `ExecutionResult`. If the monitor is stopped or
   cancelled mid-execution, the partial result is kept in `Executor.interrupted` and recorded (a
   cancelled batch first waits for its legs to finish or cancel, so the fills of every finished
   leg are kept).

Paper mode (default) simulates fills against the live book *after* a configurable latency, so
opportunities that vanish within the latency show up as failed executions: an honest picture of
competition. Liquidity a paper fill consumed stays subtracted from that book level whether the
level later grows, shrinks or stays unchanged, however long (it shows `max(0, size − taken)`):
the exchange never saw the paper fill, so an unchanged level is no evidence that anything
replaced the orders paper took. The record is dropped only when a book the store holds shows its
level gone (size 0 or absent; a level that vanishes and comes back counts as new liquidity). A
book the store does not hold (a token a reload unsubscribed, or one not subscribed yet after a
restart) is no evidence: its records wait for the token's next snapshot. There is no time
limit, and the records survive restarts: they are kept in the database (`kv` key
`paper:consumed_liquidity`), written after each paper fill and when the monitor stops (never on
a book update; a failed write is retried every 5 s) and loaded at start, when the records of
closed markets, or of markets the catalog does not list, are dropped (which keeps them bounded).
A paper FOK BUY is booked as exactly its shares at its limit price, even when it walks cheaper
asks: a live FOK BUY that fills below its limit may spend all of shares × limit (its signed
makerAmount) on extra shares, which sit on one leg and do not raise the basket's guaranteed
payout (not confirmed against the live exchange). Paper also counts the liquidity such a fill would take, and books the
highest fee any fill of the order could be charged (the highest fee per share between the best
level it took and its limit, on every share taken), never more than the plan's limit-safety
bound (§3.2) while the book shows no cheaper ask than the plan saw. So paper trading never buys
the same liquidity twice and its P&L errs on the pessimistic side.
It fails safe: a database it cannot read at start keeps the paper monitor from starting, and
saved records it cannot parse (corrupt, or a newer format) make every level of a book count as
taken the first time paper sees that book, until the level disappears, run after run, since the
unreadable value is never overwritten, until a person deletes it (`apab paper reset-consumed
--yes`, which lets paper buy again what earlier runs took).

**Positions** (`positions.py`). An execution that leaves holdings opens a position (cost basis,
guaranteed payout). Merge/convert baskets close at once at the guaranteed payout only with
`execution.onchain_settlement` on (paper); otherwise they are held. Early exits
(`exit_min_profit_usd`) go through `Executor.execute_exit`: the least liquid leg is sold first,
selling stops at the first partial fill and recovery re-hedges from what is really held, so an
exit never leaves a naked leg. A partial exit first recovers the cost basis; anything above it
is realised at once as a closed row of its own ("partial early exit of position N"), so a cost
basis never goes negative. Exits are valued only over the worlds that agree with the final YES /
NO resolutions of the relationship's markets, held or not (`restrict_to_resolved`; the monitor
asks Gamma at start and at every resolution check: every 600 s, and at once after a feed
`market_resolved`); a 50-50 resolution pins nothing, and resolutions no world agrees with (the
logic looks wrong) are logged and ignored. While a market of the relationship is closed (the
feed's `market_resolved`, the catalog) or in resolution, or Gamma reports it so, but Gamma has
not reported its outcome final, the relationship's early exits are held (reported once per
position): that resolution may already have ruled worlds out. So a basket a resolution made
certain is held rather than sold below its payout, from the moment the monitor sees the market
close. Only an exit that beats holding in EVERY world still goes out during a hold (any world
may be the real one; its recovery must beat holding in every world too), and it never trades the
resolving members. That guarantee covers the whole plan, while its sells go out one by one and
stop at the first under-fill, so the escape (and each recovery plan after it) goes out only while
every prefix of its send order (filled at its limit prices, the later legs filling nothing)
leaves the position at most `risk.max_unwind_loss_usd` worse than holding in every world
(`base.legging_loss`); otherwise it is held, and the refusal reported once per hold. Each is
measured against what is held when it is sent, so once an escape fills only in part (or is
cancelled after a fill) no further one goes out until the hold ends; an escape that fills in
full beats what was held before it in every world, so the bound covers the whole hold. That much
legging loss remains possible, below what the position held when the hold began, in the world of
a leg that filled while a later one did not (holds are kept in memory: after a restart a hold
begins again from what is held then). It is small on purpose, because holding to the resolution is the
safe default: with the default cap only a small position escapes (50 fee-free shares sold at
0.99 can lose exactly 0.5; 51, or 50 on a fee-enabled market, are held), and a larger one waits
for the resolution. `risk.max_unwind_loss_usd` thus has three uses (the kill switch, this
escape, its recovery): raising it loosens all three. A hold ends only on a final
outcome or a record that says the market is explicitly open (`closed` false, open UMA / V2
statuses): a partial or malformed Gamma record changes nothing. Held exits are listed in the
monitor's status (`exits_held`, with how long they have been held) and logged as a warning once
a hold lasts `positions.EXIT_HOLD_WARN_S` (24 h).
An exit, and its recovery, never sends an order on a market Gamma reported resolved, whatever
the store's last book of it still shows (the exchange has closed that book): its tokens are held
to redemption and valued at their payout (after a 50-50 resolution, 0.5 per share in every
world: `FiftyFiftySpace`). A leg on a market that delays
taker orders is never sold (item 7): it is valued at its worst case, so such a basket is held
to resolution unless selling only its other legs beats its worst case. Closing is race-safe: `Database.close_position` returns None (and
`update_position_holdings` False) when the position was already closed elsewhere, and nothing is
booked twice. Exit fills and resolution payouts are booked like executions (section 8):
journaled first (`kind` `exit` / `resolution`), then written from a worker thread with retries
while another process holds the database write lock; one the database never takes, or an unknown
order state during an exit, trips the kill switch and stops the review (or the resolution check)
at once.

**Resolutions.** Resolved paper positions are paid out from Gamma's final prices, as if redeemed
at once.

A position that resolves more than `RESOLUTION_SHORTFALL_TOL` (0.01 USDC) below its guaranteed
payout means the relationship's logic, or the resolution, failed: the kill switch is written
and the relationship suspended with the note `resolved below its guaranteed payout: X < Y` (once
per position): a hold discovery never lifts, like a person's suspension;
the payout is still booked, and so are the other positions resolved in the same check. While the
kill switch exists the monitor books no resolution payout (the stored holdings may be wrong
until a human has reconciled them), but it still asks Gamma: a shortfall still suspends its
relationship and is appended to the kill switch, so the person reviewing it sees it before
deleting the file, and the outcomes the exits are valued with are still learned. Once the file
is deleted the check runs within about a second (not up to `resolution_interval_s`, 10 minutes,
later) and books what waited. While trading is halted for the run, Gamma is not asked.

**Risk** (`risk.py`). Every limit is enforced in code: per-trade cost, total exposure, open
positions, paper balance and the daily loss. The per-trade/exposure budget bounds the spend at
limit prices (`Opportunity.cost_at_limits`), not only the walked cost. Two daily figures (UTC
days, per mode):

* The **daily loss** is today's execution losses minus today's realised P&L **plus the shortfall
  locked into open positions** (`max(0, entry_cost − guaranteed_payout)`, on every day a position
  stays open), so leftover dust cannot hide a loss. Reaching `daily_loss_limit_usd` refuses new
  entries (logged once per UTC day; `Monitor.status()["entries_refused"]`) but writes no kill
  switch: otherwise a position whose shortfall alone reaches the limit would re-create the switch
  as soon as a human deleted it, and the switch would block the exit that closes that position.
* The **realised daily loss** is the same without the open positions. Reaching the limit is a
  hard stop: the kill switch is written, so the stop does not clear itself at 00:00 UTC without
  anyone having looked. It is raised at most once per UTC day and mode (a `kv` row), so a human
  who reviewed it and deleted the switch is not overruled; entries stay refused while the daily
  loss is over the limit. It is checked after every execution, before every entry and right
  after the position manager books a loss (an exit or a resolution).

`daily_loss_limit_usd` must be a finite amount greater than 0: the config validator rejects 0,
negative values, NaN and infinity at load (0 would write the kill switch every UTC day with
nothing lost, NaN would never trip). Settings built in code or changed after loading skip the
validator, so the risk manager checks again (`daily_loss_limit_error`): with such a value every
new entry is refused with the reason, logged CRITICAL once; no kill switch is written, and exits,
recovery and resolution bookings go on.

The kill switch (`data/KILL`) is written for every hard stop: an order's state is unknown; one
execution's guaranteed result is below `−max_unwind_loss_usd`; the realised daily loss reaches
the limit; a position resolves below its guaranteed payout; a booking (execution, exit, payout)
cannot be written to the database, or was written without its write-ahead journal line (the
journal cannot be appended to: the booking is completed, then trading stops (an exit review
sends no further exit after it) and the reason names the journal and the error); or the journal holds unconfirmed bookings at start. No path
that trips it raises when the file cannot be written: it logs CRITICAL and sets
`RiskManager.halt_reason` / `PositionManager.halted`, and the monitor halts all trading for the
rest of the run (section 8).

## 5. Safety gates

APAB trades on paper only: `execution.mode` accepts the single value `"paper"` (any other value
fails at load), and no code signs or sends a real order or reads a wallet key. Paper trading
still runs every guard a real-money run would need, so its results are not more optimistic
than the exchange allows. The monitor warns at start when the data directory or the execution
journal cannot be written (the kill switch and the journal live there; a journal left
root-owned by a `sudo` run, immutable or blocked by an ACL counts as not appendable) and when
the single-instance lock cannot be taken (section 8; on a platform without `fcntl` file locks,
such as Windows, the guard is skipped). Config validation errors name the offending key but
never quote its value (it could be an API key typed into the wrong place). Risk limits are
enforced in code. Nothing in the test suite talks to a real exchange.

**Kill switch = reduce-only mode.** While `data/KILL` exists (written by a human or by a hard
stop, section 4), no entry starts, the position review starts no exit, and an execution or exit
under way sends no further entry or exit leg (checked before each order).
Only recovery orders still go out, BUY or SELL: each recovery plan restores the hedge (it never
adds exposure) and improves the worst case of what is already held if its legs fill at their
limits, so a basket the switch catches half done is re-hedged or unwound (whichever is worth
more in the worst case) instead of being left half hedged. The rule holds per plan, not per
order: the rest of a plan goes out after an under-filled sell only if it still improves the
worst case, and a plan can stop part-way, the next round re-planning from what is held (section
4, item 4). The executor marks them `reduce_only` for gateways that declare it. While it exists (or trading is halted) no
resolution payout is booked either (section 4). A human reviews what happened and deletes the
file to resume.

## 6. LLM backends (`apab.discovery.llm`)

* `claude_cli` (default): runs the Claude Code CLI headless (`claude -p`), so usage draws from
  the user's Claude subscription. The CLI runs with tools disabled, JSON output validated against
  a schema, a minimal allow-listed environment (no `ANTHROPIC_*`, `POLYMARKET_*`, cloud or wallet
  variables) and `--setting-sources ""` (no user/project settings, hooks or apiKeyHelper).
  `apab discover llm` asks the CLI how it is logged in and refuses to run unless that is the
  Claude subscription (claude.ai login or `CLAUDE_CODE_OAUTH_TOKEN`), or the user passes
  `--allow-api-billing`.
* `anthropic_api`: the Anthropic Python SDK (`claude-opus-5-5`, structured outputs, adaptive
  thinking, server-side refusal fallbacks) billed per token.

Both implement `LLMBackend.complete_json(system, prompt, schema, model, effort) -> LLMResult`. A
reply is accepted only as whole JSON or exactly one fenced JSON block. Every call is logged with
token usage / cost in the `llm_calls` table, with a per-run call budget; any backend failure
fails only its candidate group.

## 7. Storage (`apab.storage`)

`db.py`: SQLite (WAL mode, explicit busy timeout, default 5 s). Tables: `events`, `markets`,
`relationships`, `relationship_markets`, `opportunities` (detection windows: first/last seen,
best profit, duration, outcome), `executions`, `fills`, `positions`, `llm_calls`,
`discovery_seen`, `kv` (small records such as paper's consumed liquidity and the once-a-day
markers of the loss stops). `journal.py`: the
append-only journal of bookings on their way into the database,
`<data_dir>/execution-journal.jsonl`, shared by the monitor (executions) and the position manager
(exits, resolution payouts), and `write_with_retries`, which writes a critical booking from a
worker thread and retries it while another process holds the write lock (section 8).

Relative `general.data_dir` and `general.db_path` in a config file are resolved against that
file's directory (`~` is expanded), so the database, kill switch, journal and monitor lock do
not depend on the directory a command was started from (cron, a service). Absolute paths, and
runs without a config file (built-in defaults, relative to the current directory), are
unchanged. `apab init` prints the database path, and `apab monitor` the absolute database and
kill-switch paths it uses.

## 8. The monitor at run time (`apab.monitor`)

**One monitor per data directory.** For its whole run the monitor holds an exclusive `flock` on
`<data_dir>/monitor.lock`, which holds its pid: two monitors sharing a journal, kill switch and
(by default) database would each trade the same opportunity, past the exposure limit. A second
monitor raises `MonitorAlreadyRunning` and `apab monitor` exits with code 1, naming the other
pid. The kernel releases the lock when the process ends, `kill -9` included, so it never goes
stale and the file is never deleted; a monitor started while the previous one is still shutting
down is refused, so back-to-back `--duration` runs need a gap. When the file cannot be opened
(e.g. root-owned), the monitor warns and runs unguarded; without
`fcntl` (Windows) the guard is skipped with a warning. `apab paper reset-consumed` takes the
same lock, so it refuses to run while a monitor is running.

**Loading.** At start and at every reload (every 5 minutes, and whenever new CLOB records
arrive) the monitor first refreshes the clarifications of the markets of every ACTIVE
relationship that is not a negRisk partition (one Gamma request per market, outside the
execution lock), then runs the rules-change check (failing closed, see 2.4), so a clarification
posted since the last catalog sync suspends its relationships at that (re)load. A market whose
clarifications cannot be fetched or stored keeps every relationship using it out of trading
until a later refresh succeeds: they stay ACTIVE in the database, are listed under
`status()["rules_excluded"]` with a warning in the log, and count in
`stats.clarification_failures`. It then loads ACTIVE relationships plus those of open positions
(for exits only), and builds one evaluator per relationship. Each market's YES and NO tokens are
subscribed next to each other, so both books of a market share one WebSocket connection. Before
the first load it also learns the resolutions of the markets of open positions' relationships
(section 4).

**Status changes between reloads.** Right before every entry the monitor reads the
relationship's status from the database again (one primary-key read; one that cannot be read
refuses that entry): a suspension or rejection made by another process (`apab rel
suspend|reject`, the rules check of a catalog sync or a discovery run) stops new entries at
once, drops the relationship from trading and wakes a reload (open positions keep their exits;
`stats.status_changes` counts these refusals). Approvals and resumes are still picked up at the
next reload.

**CLOB cross-check.** Gamma is the catalog; the CLOB's `GET /clob-markets/{condition_id}` record
is the authority at execution time. Every watched tradeable market is checked against it
(`apab.polymarket.reconcile`): the token ids, their YES/NO labels and the negRisk flag must match,
and the fee schedule is merged so fees are priced at least as high as either source says (a
fee-enabled Gamma schedule without a usable rate/exponent is filled in from the CLOB). A market
without a usable, matching record is not traded (in memory only, the catalog is untouched) and
is listed in the status (`untraded_markets=N`, `Monitor.status()["market_problems"]`). Records
are cached, refreshed after 10 minutes, retried a minute after a failed fetch and distrusted
after an hour without a successful refresh. A (re)load waits at most 10 s for missing records,
so a long watch list never holds up the feed: the rest are fetched in the background and
trigger a reload when they arrive. `apab scan` runs the same check.

**Freshness.** Only WebSocket traffic makes a book fresh. A text PING every second keeps quiet
connections proven alive (config validation requires the ping interval to stay below
`max_book_age_ms`). The REST `/books` resync (every 60 s) heals drifted books but never makes a
book fresh and never replaces a newer local book with an older snapshot. After a disconnect a
book is usable again only once the feed's own snapshot of it arrives: a REST copy taken
meanwhile replaces its levels but cannot vouch for it. A market the feed reports resolved stays
closed for the rest of the run and is marked closed in the database, where catalog syncs never
reopen it (so it stays closed after a restart too). Each book's update age (`oldest_book_update`
in the status line, `status()["book_update_age_ms"]`) is informational only and never gates
trading: the market channel sends nothing for a book that does not change, so a healthy quiet
book ages without bound; ages far beyond the resync interval point at a failing resync.

**Serialisation.** Executions, exit reviews, resolution bookings and reloads take one execution
lock, so a reload never drops the markets of a basket being executed and a resolution never
interleaves with an exit of the same basket.

**Execution journal.** Every execution that filled something (or whose order state is unknown),
every early exit that filled something and every resolution payout is first appended to
`execution-journal.jsonl` (`pending`, with `kind` `execution`, `exit` or `resolution`), then
written to the database from a worker thread with retries while another process holds the
write lock (about 40 s in all), then confirmed (`recorded`). If it cannot be recorded, a
`failed` line lists what is missing and the kill switch is tripped. A booking whose `pending`
line could not be written (the journal cannot be appended to) is still booked in full, then
trips the kill switch (or halts the run if that cannot be written) with a reason naming the
journal and the error: a crash before the next booking would otherwise lose it unnoticed. An exit
review checks for that before each position, so it stops before the next position's orders. At
start, journal entries of the mode without a `recorded` line trip the kill switch. To resume after reconciling the
database with the exchange, append `{"event": "reconciled", "key": "<key>"}` for each such
entry (or move the journal away) and delete `data/KILL`. Non-critical bookkeeping (opportunity
windows) gives up quickly while the database is busy, so the event loop never stalls.

**Halt.** When a hard stop cannot write the kill switch (e.g. an unwritable data directory),
nothing raises: an execution that hit it is still booked in full (execution row, risk
accounting, position), and then `Monitor.halted` (set by the monitor, by the position manager's
`halted` or by `RiskManager.halt_reason`) stops all trading for the rest of the run: no entry,
no exit, no recovery, no resolution booking. A restart forgets the halt, which is why the
monitor logs a warning at start when the kill switch cannot be written (`kill_switch_unwritable`).

**Resolution bookings** wait while the kill switch exists or trading is halted (checked before
asking Gamma and again under the execution lock): after an unknown order state or an unrecorded
exit the stored holdings may be wrong, and a payout booked from them would be too. While only
the kill switch exists, Gamma is still asked: nothing is booked, but a shortfall still suspends
its relationship and is appended to the kill switch, and outcomes are still learned for the
exits (section 4). The pause is logged when it starts and when it ends; once the kill switch is
deleted the check runs within about a second (the one-second window job wakes it) and books
what waited. A halt lasts until the restart, and while it lasts Gamma is not asked.

**Status.** Every minute the monitor logs a status line: relationships, tokens, fresh books,
`oldest_book_update`, feed connections and frames, evaluations, opportunities, open windows,
executions, open positions, `exits_held=N` (open positions whose early exit is held for a
member's resolution, with the longest hold, e.g. `exits_held=1(longest 3.5h)`), exposure,
`untraded_markets=N`, `rules_excluded=N` (the
relationships kept out of trading, see `rules_excluded` below), `kill=off|ON|HALTED` (ON: the
kill-switch file exists; HALTED: trading is halted for this run), `entries=ok` or
`entries=REFUSED (<reason>)` (why no new entry would be made right now: `trading halted for this
run (...)` whenever the run is halted, the position manager's halt included, else the reason
`RiskManager.entry_budget` gives, e.g. the daily loss limit, which writes no kill switch) and the
most frequent evaluation reasons. `Monitor.status()` carries the same and more:
`market_problems`, `rules_excluded` (rules changed but the suspension is not saved yet, or a
market's clarifications could not be refreshed), `book_update_age_ms`, `halted`,
`entries_refused`, `resolutions_paused` and the counters in `stats` (among them
`clarification_failures` and `status_changes`).

**Graceful shutdown.** Ctrl-C / SIGTERM, `--duration`, a cancellation or a crashed task all
drain: nothing new starts (no execution, exit, resolution booking or reload), the other jobs
stop, and work already in flight gets up to 60 s to finish while the feed keeps its books fresh
(an execution may still have to complete or unwind its basket). A second Ctrl-C stops waiting:
the work in flight is cancelled and records what it filled.
