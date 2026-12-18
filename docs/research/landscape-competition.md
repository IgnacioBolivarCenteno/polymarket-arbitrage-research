# Landscape: competition, economics and resolution risk (research notes, as of 2026-11-03)

Research notes on the environment APAB was designed for, as of 2026-11-03: prior studies of
Polymarket arbitrage, competition and latency, the 2026 fee regime, and cases where markets
resolved in disputed or inconsistent ways. They describe the situation
on that date and are not advice of any kind.

> Compiled 2026-11-02/03 by LLM research agents from Polymarket's open-source code (github.com/Polymarket/*)
> and web search, then checked claim by claim by a second, independent agent (see "Independent
> verification"). First-person statements are the research agent's. docs.polymarket.com and the live APIs
> were not reachable from the research environment, so [web] and [prior] items and the open questions
> are to be confirmed against the live API (`apab diag mirror` and `apab diag fees` cover two of them).
> These notes record what the sources said when they were read; what APAB does is in `src/apab/`.

Evidence tags: **[source]** = read in official Polymarket source code (local clone; path:line given). **[web]** = from a WebSearch result summary (URL given). Polymarket hosts and arxiv.org could not be fetched from the research environment, so no primary page was read directly. **[prior]** = the research agent's background knowledge (unverified). **[calc]** = its own arithmetic from the cited formulas.

> **Most important takeaways for the implementer**
> 1. **Fees are now the biggest structural hurdle for basket arbitrage.** Since 2026 nearly every category charges a taker fee of `shares * rate * (p(1-p))^exponent`. For an N-leg "buy all YES" basket that adds up to roughly `rate * (1 - sum p_i^2)` per $1 of payout. That is about 0.8 to 3.5 cents, which is larger than most of the gaps the 2024-25 study measured. Read the fee **per market** from the API. Never hard-code it.
> 2. **Most of the documented arbitrage profit came from single-event rebalancing (NegRisk "sum != 1"), not from LLM-found cross-market combinatorial arbitrage.** Across all of Polymarket in one year, combinatorial arbitrage was reportedly about $95K out of about $40M (~0.24%).
> 3. **"Logically dependent" markets can resolve inconsistently.** UMA votes, ambiguous wording, "Other" outcomes, and 50-50 outcomes all do it. This is not a rare edge case. Disputes have run at more than 1,150 markets in the first five months of 2026.
> 4. **The platform changed under us.** CTF Exchange V2 and pUSD collateral became mandatory on 2026-04-28, the old `py-clob-client` and `clob-client` are archived as non-functional, and "Protocol V2" markets started around 2026-11-02. Mechanics researched before April 2026 may be wrong now.

---

## 1. Prior art

### 1.1 "Unravelling the Probabilistic Forest: Arbitrage in Prediction Markets" (Saguillo, Ghafouri, Kiffer, Suarez-Tangil)
- arXiv:2508.03474 (Aug 2025), published at AFT 2025 (LIPIcs vol. 354, paper 27). Funded by Flashbots Research Proposal FRP-51. [web] https://arxiv.org/abs/2508.03474 , https://drops.dagstuhl.de/entities/document/10.4230/LIPIcs.AFT.2025.27 , https://collective.flashbots.net/t/arbitrage-in-prediction-markets-strategies-impact-and-open-questions/5198
- **Data:** markets resolved between April 2024 and April 2025. They reconstructed order-book and bid histories from on-chain data: 17,218 conditions (8.56K NegRisk, 8.66K single-condition), of which 7,051 (~41%) had at least one opportunity "within our parameters". [web] https://www.emergentmind.com/papers/2508.03474 , search summary of the IMDEA PDF https://suarez-tangil.networks.imdea.org/papers/2025aft-arbitrage.pdf
- **Opportunity threshold:** one excerpt defines an opportunity as a VWAP sum that deviates from 1 by more than **0.02**. The paper also notes the median profit per dollar was "much higher than our 2 cents bound". [web] (same PDF via search summary; exact table not seen)
- **Arbitrage taxonomy:**
  - **Market Rebalancing Arbitrage (intra-market or intra-event).** Single condition: buy YES and NO when `ask_yes + ask_no < 1` (long), or split $1 into YES+NO and sell both when `bid_yes + bid_no > 1` (short). NegRisk multi-condition: the sum of YES prices across mutually exclusive outcomes is not equal to 1. [web] https://medium.com/@navnoorbawa/negrisk-market-rebalancing-how-29m-was-extracted-from-multi-condition-prediction-markets-2f1f91644c5b
  - **Combinatorial Arbitrage (inter-market):** mispricing between logically dependent markets in different events, for example "Trump wins" against "Republican wins popular vote by X". A naive search is O(2^(n+m)). [web] Flashbots summary above.
- **Profit:** about **$40M realized** (often quoted as $39.59M) over the year. [web] abstract and Dagstuhl page. A secondary split, which I could not verify in the paper excerpts: **~$29M (73%) from NegRisk rebalancing and ~$10.6M (27%) from single-condition rebalancing**. arXiv:2608.00666 repeats this split and attributes it to the paper. [web] https://arxiv.org/html/2608.00666v1
- **LLM methodology:**
  - Heuristic pruning comes first: same end date and same topic. Then embeddings and clustering. Then an open-source LLM (**DeepSeek-R1-Distill-Qwen-32B**) judges whether the conditions of two markets are logically dependent.
  - Analysis is limited to **pairs**, because of compute and LLM context limits. Large market sets degrade LLM performance. Keeping the top 4 markets by volume covers about 90% of liquidity. [web] https://www.emergentmind.com/papers/2508.03474 and search summaries.
- **Combinatorial results (the part closest to APAB's thesis):**
  - The pipeline flagged 1,576 "dependent" markets. Manual checks of 374 candidate pairs found only **13 pairs** (11 NegRisk-NegRisk, 2 NegRisk-single) that met the strict combinatorial-arbitrage definition.
  - A secondary write-up says only about 5 pairs produced realized profit, totalling about **$95,157**. That gives the "62% of LLM-detected dependencies fail to generate profit" headline, which is the blog's framing rather than a number stated in the paper. [web] https://navnoorbawa.substack.com/p/combinatorial-arbitrage-in-prediction , https://medium.com/@navnoorbawa/combinatorial-arbitrage-in-prediction-markets-why-62-of-llm-detected-dependencies-fail-to-26f614804e8d
- **Pitfalls reported or critiqued:**
  - **Non-atomic execution:** legs fill separately.
  - Fragmented liquidity.
  - The LLM misses weak dependencies and has false positives.
  - Assumptions such as a 1-hour window and no fees need sensitivity testing. Polymarket charged almost no fees in 2024-25, so profits computed then overstate what is available under 2026 fees.
  - [web] https://jolalfissues.substack.com/p/peer-review-unravelling-the-probabilistic

### 1.2 Other studies
| Study | Key findings relevant to APAB | Evidence |
|---|---|---|
| **Gebele, Mutzel, Matthes, "Executable Arbitrage and Market Efficiency in Prediction Markets"**, arXiv:2608.00666 (Aug 2026) | Distinguishes payoff-space no-arbitrage from **protocol-executable** no-arbitrage. The NegRisk Adapter only supports NO→YES conversion (`convertPositions`). A "sum of YES < 1" violation therefore **cannot be closed before settlement** through the adapter: you must hold to resolution or sell back into the book. A "sum of NO" style basket *can* be converted immediately. Converter-enabled profit first appears in Jan 2024, after the adapter was deployed on 2023-11-28. The paper walks order-book depth across component markets to measure executable size. | [web] https://arxiv.org/html/2608.00666v1 ; mechanism confirmed in **[source]** `refs/neg-risk-ctf-adapter/src/NegRiskAdapter.sol:244-358` |
| **Cheng, Yang, Zou, "Arbitrage Analysis in Polymarket NBA Markets"**, arXiv:2605.00864 (May 2026) | 173 NBA games, 2026-02-04 to 2026-03-04, 3,042 markets. **Only 7 executable single-market arbitrage episodes**, median duration **3.6 s**. **290 combinatorial episodes**, concentrated in the final minutes of games, median return **101 bps**. 76.9% of combinatorial opportunities were capped at an average executable size of **14.8 shares**. Polling a market took 3.6 to 5.5 s, so durations are structural estimates. | [web] https://arxiv.org/html/2605.00864v1 |
| Gebele & Matthes, "When Certainty Is Not Worth It: Capital Lock-Up and Settlement Discounting", arXiv:2605.31431 | Near-certain outcomes trade at a discount because of capital lock-up. NegRisk conversion partly offsets this. The paper is relevant because "arbitrage" that has to be held to resolution earns a return on capital that competes with this discount. | [web] https://arxiv.org/html/2605.31431 |
| "Agentic AI for Clustering, Relationship Discovery, and Semantic Trading in Prediction Markets", arXiv:2512.02436 (Columbia) | v1 reports that **LLM agent-identified relationships were only ~60-70% accurate**. A later version reports 14.12% net ROI after fees over 2 months in 2026 for one strategy. These are directional or statistical relationships, not riskless arbitrage. | [web] https://arxiv.org/abs/2512.02436v1 |
| SoK: Market Microstructure for Decentralized Prediction Markets, arXiv:2510.15612 | Survey. | [web] |
| ArtBreguez/polymarket-coherence (GitHub) | Small reproducible study. Naive **mid-price** NegRisk "coherence violations" look frequent and large, but are **largely explained by the bid-ask spread**. | [web] https://github.com/ArtBreguez/polymarket-coherence |
| OddsPapi blog, 42-leg Champions League basket | With augmented NegRisk, six placeholder legs ("Other", "Team H-L") had bid 0 and ask 1. That pushed the sum of mids to 4.05 while the sum of bids was 0.998. **Size baskets from executable bids and asks, never from mids or last prices.** | [web] https://oddspapi.io/blog/polymarket-negative-risk-arbitrage/ |
| Third-party spread data | Quoted spreads are widest for prices below 0.10 (~1,300-1,800 bps) and about 400 bps mid-range. | [web] https://philippdubach.com/posts/the-anatomy-of-a-decentralized-prediction-market-notes-from-the-polymarket-order-book/ |
| Bitquery "Racing the Oracle" | For 551,453 markets settled Sep 2025 to Aug 2026, the **median settlement delay was 26 s**. This concerns short crypto markets, not arbitrage windows. | [web] https://bitquery.io/investigations/polymarket-oracle-race |
| "2.7 s average arbitrage window (down from 12.3 s in 2024)" | Widely repeated in blogs and attributed to a Yahoo Finance 2026 report I could not find. It appears to concern Kalshi-Polymarket cross-venue arbitrage. **Unverified.** | [web] https://www.turbinefi.com/blog/prediction-market-arbitrage-latency-speed-2026 |
| "Only 0.51% of wallets made >$1,000" | Syndicated on-chain analysis of 95M transactions. Single source, no data published. Weak evidence. | [web] https://theideamagazine.com/business-industry/are-polymarket-trading-bots-actually-profitable-the-math-behind-2026-s-predictio/ |

### 1.3 Open-source arbitrage bots (reference only: do not run or trust)
- `matthewnyc2/arbitrage`: Python asyncio NegRisk complete-set scanner. It has paper-trading mode, a daily loss stop and a kill-switch file. https://github.com/matthewnyc2/arbitrage [web]
- `JackBean2134/polymarket-ai-bot`: Go, research-grade. Read-only NegRisk basket scanner that fires when `sum(yesAsk) + fees < 1`. [web]
- `ivanzzeth/polymarket-go-gamma-client` example `find-related-markets-arbitrage`. It notes that an overpriced sum (>1) is not true arbitrage for a buyer. [web] https://pkg.go.dev/github.com/ivanzzeth/polymarket-go-gamma-client/examples/find-related-markets-arbitrage
- `ImMike/polymarket-arbitrage`: Polymarket and Kalshi, watches 10,000+ markets. `tufstraka/polybot` has a multi-market mutually-exclusive mode with dry-run by default. [web]
- Several others (`cryptomoonday/...`, `zgsxywpwxpol/...`) look like marketing pages, and some "bot" repos in this space are known malware or wallet-drainer vectors [prior]. Never paste private keys into third-party code.
- Polymarket's own `Polymarket/agents` is LLM trading tooling. Its last commit was 2024-11-05, so it is stale. [source] `refs/agents` git log. **Note:** the official `py-clob-client` and `clob-client` READMEs now say "archived ... no longer functional ... migrate to https://github.com/Polymarket/py-sdk". [source] `refs/py-clob-client/README.md:1-7`

---

## 2. Competition and latency

- **Who competes:**
  - Professional market makers. **Jump Trading** reportedly took equity stakes in Polymarket and Kalshi in exchange for supplying liquidity (Bloomberg, Feb 2026), and has a team of about 20 for prediction markets. SIG and DRW have dedicated teams.
  - Polymarket is building an **in-house market-making desk** that may trade against users.
  - Many latency bots.
  - [web] https://www.theblock.co/post/389086/jump-trading-to-serve-as-polymarket-and-kalshi-market-maker-in-exchange-for-stake-bloomberg , https://cointelegraph.com/news/polymarket-in-house-market-making-desk-trade-users
  - Reporting says bots captured the $40M because they reacted faster, not because they forecast better. Typical arbitrage profit was 1-5%. [web] https://beincrypto.com/arbitrage-bots-polymarket-humans/ , https://www.dlnews.com/articles/markets/polymarket-users-lost-millions-of-dollars-to-bot-like-bettors-over-the-past-year/
- **How long windows last:** about 3.6 s median for single-market arbitrage in NBA markets (above). Blogs claim about 2.7 s on average (unverified). Assume any arbitrage that is visible on a 1-second REST poll has already been taken by co-located bots, unless the market is thin and obscure. [web, my inference]
- **Where the engine is hosted:**
  - Polymarket docs (via search) name **AWS eu-west-2 (London)** as the primary server region. [web] https://newyorkcityservers.com/blog/polymarket-server-location-latency-guide
  - An independent test found the CLOB API and WebSocket edge terminate in **Amsterdam**: ~1.2 ms from an AMS host against ~88 ms from US-East. [web] https://dev.to/bluewhale-quant-lab/i-measured-polymarkets-api-latency-from-5-regions-heres-the-script-and-the-results-3mjm
  - **Co-location in eu-west-2** is offered to KYC/KYB-verified market makers and individual traders on their own account, and is **not** offered to Builder Program participants or apps trading for end users. [web] same docs page.
- **Taker-order delays:**
  - Sports markets can have a configured delay on **marketable** orders. Historically this was 3 s. A 1 s delay was tested on NBA/MLB. A 27 Oct 2026 check found Premier League at 1 s and NBA at 0.
  - A delayed order gets status `"delayed"`.
  - Field names: Gamma `takerDelayMs` (new) and `secondsDelay` (deprecated). [source] `refs/py-sdk/src/polymarket/models/gamma/market.py:256-265`, `refs/py-sdk/src/polymarket/models/clob/order_response.py:13`; py-sdk 0.15.0 (2026-10-29) "add taker delay in milliseconds" [source] `refs/py-sdk/CHANGELOG.md`
  - [web] https://help.polymarket.com/en/articles/13364444-limit-orders , https://docs.polymarket.com/concepts/order-lifecycle , https://startpolymarket.com/strategies/in-play-trading/
  - The 500 ms crypto taker delay was reportedly removed on 2026-02-18. [web] same search.
  - **Impact:** a multi-leg basket that crosses a delayed market has guaranteed leg risk for that delay. The monitor must read `takerDelayMs` per market and either exclude these markets or treat them as non-atomic.
- **Rate limits** (current docs page via search; numbers change, so read the `Poly-RateLimit-*` headers):
  - `POST /order`: 3,500 per 10 s and 36,000 per 10 min. An older page says 5,000 per 10 s and 120,000 per 10 min.
  - CLOB `/book` and `/price`: 1,500 per 10 s. `/books` and `/prices`: 500 per 10 s.
  - Gamma: 4,000 per 10 s general, `/events` 500 per 10 s, `/markets` 300 per 10 s.
  - Enforced by Cloudflare throttling, which delays requests rather than rejecting them, but 429s happen in practice.
  - [web] https://docs.polymarket.com/api-reference/rate-limits , https://dev.to/bluewhale-quant-lab/polymarket-rate-limits-are-per-10-seconds-not-per-second-and-429-traps-35b2
  - There are also **per-signer token buckets** for order and cancel requests. The headers are `Poly-RateLimit-Remaining`, `-Reset`, `-Tier`, `-Warning`, and there is a warning mode before enforcement. [source] `refs/py-sdk/src/polymarket/rate_limit.py:10-33`; [web] https://docs.polymarket.com/cn/api-reference/trading-rate-limits.md
  - Use the WebSocket market channel rather than polling `/book` every second.

---

## 3. Fees and incentives (2025-2026)

### 3.1 Rollout timeline [web]
- 2026-01-05: taker fees and maker rebates on 15-minute crypto markets.
- 2026-02-18 (some say 02-11): selected sports (NCAAB, Serie A).
- 2026-03-06: all crypto timeframes, **new markets only**.
- 2026-03-30: nearly all categories. Geopolitics stays fee-free.
- 2026-07-10: sports coefficient raised **0.03 → 0.05**, and the sports maker rebate cut from 25% to 15%. Announced only in the developer changelog.
- Sources: https://docs.polymarket.com/changelog , https://pineanalytics.substack.com/p/polymarket-fee-rollout , https://defirate.com/news/polymarket-revenue-surges-10x-fee-rollout-usd-token-platform-overhaul-ahead/ , https://medium.com/coinmonks/polymarket-just-changed-its-fees-heres-what-bot-traders-need-to-know-c11132e55d5c
- Before 2026, most Polymarket markets had **0 trading fees** [prior/web], which is the regime the $40M study measured.

### 3.2 Formula (global platform)
- **[source] (authoritative for code):** the py-sdk computes the platform taker fee as
  ```
  effective_rate = fee.rate * (price * (1 - price)) ** fee.exponent
  platform_fee   = (amount_usdc / price) * effective_rate      # = shares * effective_rate
  ```
  `refs/py-sdk/src/polymarket/_internal/actions/orders/market.py:409-423`
- **Where to read it:** fee parameters come from `GET {CLOB}/clob-markets/{condition_id}` → field `fd` = `{ "r": rate, "e": exponent }`. A missing `fd` means rate 0. [source] `refs/py-sdk/src/polymarket/_internal/actions/orders/market_data.py:92-101, 207-222`
- Gamma market objects also carry `feesEnabled`, `feeType`, and `feeSchedule {exponent, rate, takerOnly, rebateRate}`. [source] `refs/py-sdk/src/polymarket/models/gamma/market.py:231-275`
- Trade and order records carry `fee_rate_bps`. [source] `refs/py-sdk/src/polymarket/models/clob/account.py:117,154`
- An optional **builder taker fee** is added on top when orders carry a builder code: `amount * builder_taker_fee_rate`. [source] `market.py:419`
- **Docs (via search):** `fee = C * feeRate * p * (1-p)`, with C = shares and p = price. That is the exponent = 1 case. **Makers are never charged.** [web] https://docs.polymarket.com/trading/fees
- **Published coefficients (docs, via search; verify live):**

  | Category | Taker rate | Maker rebate share |
  |---|---|---|
  | Crypto | 0.07 | 20% |
  | Sports | 0.05 | 15% |
  | Finance, Politics | 0.04 | 25% |
  | Economics, Culture, Weather, Other | ~0.05 (third-party) | 25% |
  | Geopolitics | 0 | none |

  Peak effective rate is at p = 0.5: rate × 0.25, which is 1.0% of notional for politics and 1.75% for crypto. [web] https://docs.polymarket.com/trading/fees , https://docs.polymarket.com/programs/maker-rebates
- **Fee collection (third-party, verify):** on **BUY**, the fee is taken **in shares**, so you receive fewer shares. On **SELL**, it is taken in pUSD. Fees are rounded to 5 decimals, with a minimum of 0.00001. [web] https://startpolymarket.com/learn/polymarket-fees/ , https://help.polymarket.com/en/articles/13364478-trading-fees
  - **Implication:** buying 100 YES on each leg can leave you holding fewer than 100 of each. The basket payout is then `min_i(shares_received_i)`. Size each leg up so the net shares are equal.
- **On-chain conversions:** NegRisk `convertPositions` has its own per-market `feeBips`, out of 10,000, applied to the amount out. [source] `refs/neg-risk-ctf-adapter/src/NegRiskAdapter.sol:330-341`. Usually 0 [prior]; read it per market.

### 3.3 Effect on arbitrage math [calc]
- For a NegRisk "buy one YES of every outcome" basket at ask prices `a_i` with taker rate `r` and exponent 1:
  - Fee per basket ≈ `r * sum a_i(1 - a_i)`.
  - When `sum a_i ≈ 1`, that is ≈ `r * (1 - sum a_i^2)`, which is maximized at `r * (1 - 1/N)` for N equal outcomes.
  - **Politics (r = 0.04):** a 5-way even race costs about 3.2¢ per $1 basket. A heavy favourite at 0.9 costs about 0.8¢.
  - **Sports (r = 0.05):** up to about 4¢.
  - **Required condition:** `sum a_i + r * sum a_i(1 - a_i) + builder_fee + gas/convert_fee < 1 - safety_margin`.
  - Most historical gaps were about 2¢, so **under 2026 fees, most taker-taker rebalancing arbitrage outside geopolitics is unprofitable.**
- **The motivating example** (Republican candidates' YES plus NO on "Republican wins"): each leg pays its own `r * p(1 - p)` at its own price. The NO leg at a price q costs `r * q(1 - q)`.
- **Rebates:** maker rebates are a share of taker fees. Liquidity rewards are paid daily at midnight UTC to resting orders, scored on two-sided depth and closeness to mid. [web] https://docs.polymarket.com/programs/liquidity-rewards
  - A **maker-first** strategy pays no fee and earns a rebate: rest limit orders on the cheapest legs, and take the remaining legs only after a fill. This changes the economics, but it creates **leg risk**.
- **Taker rebate tiers (global):** launched 2026-05-28/29. Based on 30-day "Weighted Volume" of taker trades, with 7 tiers from Bronze (~$2K wV, 3%) to Obsidian ($10M+, 50%), paid daily in pUSD. Only the docs page is official; the thresholds come from third parties. Small bots will sit at 0-3%. [web] https://docs.polymarket.com/trading/taker-rebates , https://startpolymarket.com/learn/polymarket-taker-tiers/

---

## 4. Resolution-risk case studies

| Case | What happened | Lesson for APAB |
|---|---|---|
| **Ukraine mineral deal, Mar 2025 (~$7M)** | Resolved YES on 2025-03-25 after two disputes, although the deal was not signed until 2025-04-30. One whale reportedly cast ~5M UMA (~25% of votes) from 3 wallets. Earlier, similar markets had resolved NO. No refunds. | Similar wording in different markets can resolve differently. [web] https://www.theblock.co/post/348171/polymarket-says-governance-attack-by-uma-whale-to-hijack-a-bets-resolution-is-unprecedented , https://cryptoslate.com/polymarket-faces-backlash-over-resolving-disputed-7-million-trump-ukraine-market/ |
| **Zelenskyy suit, Jul 2025 (~$237M)** | Initially proposed YES. After disputes, a UMA vote resolved NO despite media calling the outfit a suit. UMA's market cap (~$95M) was below the market's volume. | Interpretation risk on subjective terms. [web] https://decrypt.co/329210/polymarket-rules-no-237m-controversial-bet-over-zelenskyys-suit |
| **Venezuela 2024 election** | Resolved for Edmundo González on 2024-08-06 citing "credible reporting", while the named primary source (the CNE) declared Maduro the winner. | A market can resolve against its stated source. Cross-market pairs that rely on different sources can diverge. [web] https://frankmuci.substack.com/p/polymarket-settles-bet-against-its , https://www.criptonoticias.com/comunidad/polymarket-cierra-capitulo-elecciones-venezuela-ganador |
| **"US invades Venezuela", Jan 2026 (~$10.5M)** | The US operation that captured Maduro was ruled **not** an "invasion" under the rules: "military offensive intended to establish control". A clarification note was added on 2026-01-04. | An LLM would plausibly infer "Maduro captured by US ⇒ invasion = YES". It would be wrong. Encode the **literal rule text**, not real-world semantics. [web] https://qz.com/polymarket-says-us-raid-venezuela-not-invasion , https://casinobeats.com/2026/01/07/polymarket-backlash-venezuela-wasnt-invaded/ |
| **Strategy (MSTR) bitcoin sale, Jun 2026** | UMA voted 98.6% NO despite criticism, including from Galaxy Research, over the date standard. Lawsuits followed. | Date or time-zone definitions matter. [web] https://www.theblock.co/post/403600/polymarket-upholds-no-outcome-strategy-bitcoin-sale-market |
| **US-Iran "permanent peace deal", Jun 2026 ($120M single; ~$345M family)** | Whether a 60-day MOU counted as "permanent" was disputed. The UMA vote went 99% YES. Lawsuit threats followed. | Families of date-laddered markets carry correlated interpretation risk. [web] https://www.theblock.co/post/405117 |
| **WSJ and Bloomberg investigations (May 2026)** | About 20% of disputed outcomes involved voters with stakes in the market. At least 60% of active UMA voters were linked to Polymarket accounts. About 9 wallets hold close to half of the voting power. More than **1,150 disputed markets in Jan-May 2026**, already above all of 2025. | Dispute frequency is non-trivial. [web] https://cryptobriefing.com/polymarket-dispute-resolution-scrutiny/ , https://news.bloomberglaw.com/crypto/nine-crypto-whales-dominate-polymarket-disputes-worth-billions |
| **Academic: disputed markets price adjudication** | In 233 audited disputed markets, the "genuine" mis-resolution rate was about 3.4%. Prices in disputed markets forecast the vote, not the event. | Within disputed markets, assume a few-percent wrong-resolution rate. [web] https://www.sciencedirect.com/science/article/abs/pii/S0165176526003721 |
| **50-50 resolutions** | An "Unknown/50-50" outcome pays $0.50 per token. It is used for cancelled, postponed or ambiguous events, and some markets' rules specify it explicitly. | A basket that assumes {0,1} payoffs can be broken by one leg resolving at 0.5. Read every rule for 50-50 clauses. [web] https://docs.polymarket.com/concepts/resolution |
| **Augmented NegRisk "Other" and placeholders** | Events with `enableNegRisk` **and** `negRiskAugmented` have placeholder outcomes that are named later, plus "Other". The docs advise against trading "Other" directly because its meaning narrows over time. | A "sum of named outcomes" basket is **not** complete unless it includes "Other" and every placeholder. [web] https://docs.polymarket.com/developers/neg-risk/overview |
| **UMA process change** | UMIP-189 (Aug 2025) moved Polymarket to MOOV2: **only whitelisted proposers** may propose, but anyone can dispute. Whitelisted proposers were 99.7% accurate against 85.8% for others. A bond of about $750 is cited by third parties. Per-market whitelists followed in Nov 2025. | Lower base rate of bad proposals, but the vote-driven tail remains. [web] https://www.theblock.co/post/366507/polymarket-uma-oracle-update , https://blog.uma.xyz/articles/managed-proposers |

**Platform-change risk:**
- CTF Exchange V2 cutover was 2026-04-28 ~11:00 UTC. All order books were cleared, V1 orders are rejected, collateral is **pUSD** (USDC.e wrapped 1:1), and new approvals are required. [web] https://www.kucoin.com/news/flash/polymarket-to-migrate-collateral-from-usdc-e-to-pusd-on-april-28 , https://github.com/nautechsystems/nautilus_trader/issues/3844
- "Polymarket Protocol V2" (PositionManager plus Binary, NegRisk and Combinatorial modules, Exchange v3) applies to new markets from about 2026-11-02 (tentative). [source] `refs/polymarket-v2-external/README.md` (contract table); [web] https://crypto.news/polymarket-v2-could-change-how-users-bet-on-events/
- Combos (parlays) exist natively, which is relevant to cross-market pricing. [web] https://docs.polymarket.com/trading/positions/how-positions-work

---

## 5. Realistic expectations for a small retail arbitrage bot

**Sizing the pie:**
- About $40M was extracted across all of Polymarket in Apr 2024 to Apr 2025. That was a zero-fee, US-election year, and most of it went to a few fast actors.
- Cross-market combinatorial arbitrage, APAB's core thesis, was about **$95K in total across about 5 pairs** that year (blog-derived).
- In 2026 NBA data, executable combinatorial windows were about 1% returns on roughly **15 shares**, so **cents to about $1 per event**.
- [web, sources above]

**My estimate [calc/prior, not measured]:**
- A retail bot taking only riskless taker-taker baskets after 2026 fees will find **few opportunities per week** that survive fees, spread and depth. Typical gross per opportunity is likely **$0.10 to $10**.
- Capital saturates quickly, at a few hundred to a few thousand dollars, because depth at the arbitrage price is thin.
- A realistic range is **tens of dollars per month, possibly zero after costs**.

**Main ways such bots lose money (ranked by likelihood):**
1. **Leg risk or non-atomic execution.** The CLOB has no all-or-none multi-market order [prior]. One leg fills, the price moves, and the rest becomes a directional bet. Mitigations:
   - FOK or FAK on each leg.
   - Take the thinnest or most volatile leg first.
   - Pre-compute an unwind plan.
   - Hard per-basket loss caps.
2. **Stale or phantom books.** Basing decisions on mids, last-trade prices or `/price` instead of executable depth. Placeholder legs with 0/1 quotes. WebSocket gaps. Cloudflare throttling delays.
3. **Fees mis-modelled.** Hard-coded rates, ignoring the shares-denominated buy fee, builder fees, or fee changes such as the sports 0.03→0.05 jump on 2026-07-10. Fees must be fetched per market (`/clob-markets/{cid}` `fd`) at decision time.
4. **Resolution risk.** Logically linked markets resolving inconsistently, 50-50 legs, "Other", UMA vote overrides, and cross-event pairs with different sources, dates or time zones. This is mainly a risk for combinatorial (cross-event) baskets. Same-event NegRisk baskets are internally consistent by construction, apart from 50-50 and "Other".
5. **Logic errors from the LLM step.** LLM relationship detection is about 60-70% accurate in the literature, and the paper's strict-definition yield was 13 of 374 pairs. Every rule set needs formal encoding plus human review.
6. **Capital lock-up.** YES baskets in NegRisk and all cross-event baskets must be held to resolution, which can take months, or sold back at a loss. The opportunity cost can exceed the spread captured. NO→YES conversion is the only pre-settlement exit.
7. **Competition.** Co-located market makers (Jump, an in-house Polymarket desk) and sub-100 ms bots take most windows within seconds. A 1 Hz poll from a US VPS is roughly 100 ms or more behind.
8. **Operational.** Protocol migrations (V2 on 2026-04-28, Protocol V2 in Nov 2026), deprecated SDKs (`py-clob-client` is archived; use `polymarket` py-sdk), and gas or relayer issues.

**Where an edge might still exist (hypotheses to test with paper trading, not established):**
- Fee-free categories (geopolitics).
- Old markets created before fees, which may keep a zero fee schedule (unverified).
- Obscure, long-dated NegRisk events with many outcomes where nobody makes markets.
- Maker-first legging, which earns rebates or rewards instead of paying fees.
- NO-basket plus `convertPositions` (instant exit).
- Rule-change or new-outcome-insertion moments in augmented NegRisk events.


## Critical claims

- **[claim 1]** (high) The platform taker fee is shares * rate * (p*(1-p))^exponent. rate and exponent are per-market and must be read live from GET {CLOB}/clob-markets/{condition_id} field fd={r,e}; a missing fd means rate 0. Makers pay no fee.
- **[claim 2]** (medium) Published 2026 taker coefficients: crypto 0.07, sports 0.05 (raised from 0.03 on 2026-07-10), finance and politics 0.04, geopolitics 0. Maker rebate shares are crypto 20%, sports 15%, most others 25%. These values change without broad announcement.
- **[claim 3]** (medium) Under 2026 fees, the taker fee on an N-leg 'buy every YES' basket is about rate*(1 - sum p_i^2) per $1 payout: up to about 3.2 cents at r=0.04 for 5 equal outcomes and about 0.8 cents with a 0.9 favourite. That exceeds the ~2 cent gaps typical in the 2024-25 study, so most taker-only rebalancing arbitrage outside fee-free markets is unprofitable.
- **[claim 4]** (medium) On BUY orders the taker fee is collected in shares, so you receive fewer shares than ordered; on SELL it is collected in pUSD. Basket legs must be oversized so that net shares are equal on every leg.
- **[claim 5]** (high) NegRisk convertPositions only converts NO positions into (k-1) collateral plus YES of the other outcomes, minus a per-market feeBips. There is no on-chain YES-basket→collateral path before settlement, so a 'sum of YES asks < 1' arbitrage must be held to resolution or sold back into the book.
- **[claim 6]** (high) In augmented NegRisk events (enableNegRisk and negRiskAugmented both true), placeholder outcomes and an 'Other' outcome exist, and placeholders can carry 0/1 quotes. A basket is complete only if it includes 'Other' and every placeholder, and must be priced from executable book depth, never from mids.
- **[claim 7]** (medium) Arbitrage windows are very short and thin. In 2026 NBA markets there were only 7 executable single-market arbitrage episodes in a month (median 3.6 s), and 290 combinatorial episodes with a median return of 101 bps, mostly capped at about 15 shares. A 1-second REST poll from outside Europe will rarely catch them.
- **[claim 8]** (medium) Almost all historical arbitrage profit was single-event rebalancing (~$40M total in Apr 2024 to Apr 2025, reportedly ~$29M NegRisk and ~$10.6M single-condition). LLM-found cross-market combinatorial arbitrage was tiny: 13 strict pairs out of 374 checked, and about $95K realized (blog-derived).
- **[claim 9]** (high) LLM-detected market relationships are unreliable: about 60-70% accuracy in one study. Literal rule text can contradict 'common-sense' implications (for example, the US capture of Maduro was ruled not an 'invasion'). Every encoded dependency needs human verification against the exact rules.
- **[claim 10]** (high) Resolution disputes are frequent (more than 1,150 disputed markets in Jan-May 2026) and UMA votes have produced contested outcomes (Ukraine minerals, Zelenskyy suit, Venezuela 2024, MSTR, Iran peace). Markets can also resolve 50-50, paying $0.50 per token. Cross-event baskets therefore carry non-negligible inconsistency risk.
- **[claim 11]** (high) Some sports markets apply a taker delay to marketable orders (configured per market; historically 3 s, recently 0-1 s). It appears in Gamma as takerDelayMs (secondsDelay is deprecated), and delayed orders return status 'delayed'. Multi-leg baskets that touch these markets are not atomic.
- **[claim 12]** (high) Since 2026-04-28 the exchange runs CTF Exchange V2 with pUSD collateral; V1 orders are rejected and the old py-clob-client and clob-client are archived as non-functional (use the Polymarket py-sdk). Protocol V2 (PositionManager with NegRisk and Combinatorial modules) applies to new markets from about 2026-11-02.
- **[claim 14]** (medium) Rate limits are enforced per 10-second window by Cloudflare throttling (delay rather than reject, though 429s occur). Current docs give POST /order 3,500/10s, /book 1,500/10s, /books 500/10s, Gamma /markets 300/10s. There are also per-signer order and cancel token buckets reported in the Poly-RateLimit-* headers.
- **[claim 15]** (medium) The primary infrastructure is reported in AWS eu-west-2 (London), with the API and WebSocket edge measured in Amsterdam (~1 ms from AMS, ~88 ms from US-East). Co-location is limited to KYC/KYB market makers and own-account traders. Professional market makers (Jump, an in-house Polymarket desk) compete.

## Independent verification

- [claim 1] **confirmed**
- [claim 2] **uncertain**: Treat these as indicative only. The crypto (0.07/20%) and sports (0.05/15%) values are reasonably supported. Politics/finance at 0.04 and the 'most others 25%' rebate are not confirmed from an official page, and the exponent has been 2 for crypto in the past. To settle it, sample GET {CLOB}/clob-markets/{condition_id} fd.r/fd.e/fd.to and Gamma feeSchedule {rate, exponent, takerOnly, rebateRate} across categories at runtime. Never hardcode these values.
- [claim 3] **confirmed**
- [claim 4] **refuted**: Under CTF Exchange V2 (live since 2026-04-28) and the Protocol V2 Exchange, the taker fee is charged in pUSD on both sides. On BUY it is paid on top of the order's collateral, so you receive the full share count and pay notional + fee. On SELL it is deducted from pUSD proceeds. Basket legs do NOT need share oversizing, but the cash budget must include notional + fee (+ any builder fee). Verify with one tiny live trade by comparing pUSD debit and shares received against the OrderFilled/FeeCharged events.
- [claim 5] **refuted**: For legacy (NegRiskAdapter) markets: true. convertPositions is NO→(k-1) collateral + complementary YES, minus feeBips, and there is no YES-basket merge. For Protocol V2 NegRiskModule events: a full YES basket (every real condition PLUS the synthetic 'Other' at index arity) can be merged into pUSD immediately via horizontalMerge, through the Router with the pre-transfer pattern. NO→YES conversion goes through convert with no fee and no collateral out. The bot must branch on which protocol a market lives on (legacy CTF position ids vs V2 structured position ids with moduleId=2).
- [claim 6] **confirmed**
- [claim 7] **confirmed**
- [claim 8] **uncertain**: Only the ~$40M total and the 13 dependent pairs are verified. The split and the $95K figure come from secondary sources. Settle them by reading the full PDF (arxiv.org/pdf/2508.03474 or the LIPIcs AFT 2025.27 PDF at drops.dagstuhl.de).
- [claim 9] **confirmed**
- [claim 10] **confirmed**
- [claim 11] **confirmed**
- [claim 12] **confirmed**
- [claim 13] **confirmed**
- [claim 14] **confirmed**
- [claim 15] **confirmed**

### Additional findings from the verifier

1. BUY fees are paid in pUSD on top of the notional, not in shares (most important correction; see claim 4). Evidence: github.com/Polymarket/ctf-exchange-v2/src/exchange/mixins/Trading.sol:312, 367-382, 676-682 and github.com/Polymarket/polymarket-v2-external/src/exchange/Exchange.sol:729, 843-844. The py-sdk's market BUY sizing (adjust_buy_amount_for_fees) solves amount = max_spend / (1 + effective_rate/price + builder_rate). The cost model should be cost = Σ(shares*ask) + Σ shares*r*(ask*(1-ask))^e (+ builder fee). The fee is validated on-chain against maxFeeRateBps (default 500 = 5% of cash value in ctf-exchange-v2/src/exchange/mixins/Fees.sol:17; immutable MAX_FEE_RATE in the Protocol V2 Exchange).

2. Protocol V2 (new markets from about 2026-11-02, tentative) materially changes the arbitrage mechanics. The researcher's open question about this can be partly resolved from github.com/Polymarket/polymarket-v2-external:
   (a) NegRiskModule.horizontalSplit/horizontalMerge turn pUSD into a full YES basket and back (every real condition plus a synthetic 'Other' at index arity). A 'sum of YES asks < 1' basket can therefore be redeemed into pUSD immediately, without waiting for resolution. Conversely, 'sum of YES bids > 1' can be captured by splitting and selling. Source: src/modules/NegRiskModule.sol:184-207.
   (b) NegRiskModule.convert(NO_i → YES_j for all j≠i, including Other) has no fee and releases no collateral. This differs from the legacy adapter, which pays (k-1) collateral minus feeBips. Source: NegRiskModule.sol:209-234.
   (c) CombinatorialModule supports conjunction positions of up to 50 legs (split/merge, splitOnEvent, mergeFromYesBasket, convertToYesBasket, wrap/unwrap). The Exchange has matchOrdersAndPrepareCombinatorial. This is relevant to the open question about atomic multi-leg ('Combos') execution. Source: docs/modules.md:62-97, docs/exchange.md:51.
   (d) Position IDs become structured: [moduleId|baseHash|arity|reserved|resolutionChain|conditionIndex|outcomeIndex]. ConditionId is bytes31 and EventId is bytes29. Legacy CTF ids differ, so the bot must handle both id schemes and both exchange addresses. The V2 Exchange proxy is 0xe3333700cA9d93003F00f0F71f8515005F6c00Aa and the pUSD CollateralToken is 0xC011a7E12a19f7B1f670d46F03B03f3342E82DFB (README.md).
   (e) In V2, result reporting allows at most one YES per neg-risk event, and the synthetic Other derives YES if all real conditions resolve NO. The admin can pauseResolution(eventId). See modules.md:41, 145.

3. Taker delays are not only on sports markets. Per news reports and the CN order-lifecycle docs, crypto and finance up/down markets have had a ~250 ms taker hold since about June 5 2026. The API waits out the hold before returning. Sports delay is 1 s per the current docs; the help center still says 3 s. Read takerDelayMs per market from Gamma or the CLOB market info.

4. The /clob-markets/{condition_id} compact response fields parsed by py-sdk are: nr (negRisk bool), t (array of {t: token_id}), mts (min tick size) and fd {r, e} (plus 'to' = takerOnly per the docs). Source: github.com/Polymarket/py-sdk/src/polymarket/_internal/actions/orders/market_data.py:225-252. The Gamma FeeSchedule model is {exponent, rate, takerOnly, rebateRate}, alongside feesEnabled and feeType. Source: py-sdk/src/polymarket/models/gamma/market.py:231-275.

5. UMA resolution parameters per docs.polymarket.com/concepts/resolution:
   - Proposer bond is typically $750 pUSD, with a 2-hour challenge window.
   - A disputed proposal goes to a UMA vote of about 48 h; total dispute timelines run about 4-6 days.
   - 50-50 ('Unknown') pays $0.50 per token.
   These settle part of the UMA open question.

6. Polymarket US has its own Market Maker Program (CFTC filing, effective 2026-10-15). It explicitly gives no rate-limit or latency advantages. This is separate from the international venue's KYC/KYB co-location route.

7. The maker-rebate rounding note found in search: fees are rounded to 5 decimals with a minimum of 0.00001 pUSD. That is from the docs via search summary; I could not confirm it in contract code, where fee amounts are supplied by the operator.

## Open questions (need a live check)

- Current per-market fee parameters, including whether markets created before the fee rollout (pre-2026-03-30) are still fee-free and whether the exponent is 1 everywhere. Settle by sampling GET /clob-markets/{condition_id} (fd.r, fd.e) and Gamma feeSchedule/feesEnabled across categories and creation dates.
- Whether the BUY-side fee is really deducted in shares (and how it is rounded) under CTF Exchange V2. Settle with a tiny live test trade or by reading the ctf-exchange-v2 fee code, then comparing filled shares against order size.
- The exact Saguillo et al. numbers that I could only see through secondary sources (the $29M/$10.6M split, the 5 profitable pairs and $95K, LLM precision). Settle by reading the full PDF at arxiv.org/abs/2508.03474 (not reachable from the research environment).
- How Protocol V2 (NegRiskModule, CombinatorialModule, Exchange v3) changes NegRisk conversion, merge/split and fees for markets created after about 2026-11-02, including whether YES-basket→collateral becomes possible. Settle with the polymarket-v2-external docs/ folder and the live docs.polymarket.com/resources/contracts page.
- Whether multi-leg atomic execution (an all-or-none basket across markets) is offered anywhere: RFQ, Combos or Exchange v3 batch matching. Settle with py-sdk rfq.py and the docs on Combos and RFQ.
- Real per-signer rate-limit tier values for an unverified account. Settle by reading the Poly-RateLimit-Tier and Poly-RateLimit-Remaining headers on live order and cancel calls.
- Actual frequency and size of fee-adjusted executable NegRisk and combinatorial opportunities in late 2026. Settle by running the read-only monitor in paper mode for 2-4 weeks with WebSocket books and logging opportunities net of live fees and depth.
- The current UMA proposer bond, dispute bond and liveness for Polymarket markets, and how often 50-50 resolutions occur. Settle with UMA docs and on-chain data from the uma-ctf-adapter events.
