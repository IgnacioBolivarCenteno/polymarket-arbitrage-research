# Strategy notes and realistic expectations

The expectations APAB was designed around, distilled from the research notes in
`docs/research/` (sources and confidence levels there, as of November 2026). Figures are
indicative; Polymarket changes fees and mechanics often.

These were the assumptions before the build. What the finished system then measured on live data
is in [`results/README.md`](../results/README.md): it confirms the short windows and the thin
margins, and puts numbers on them.

## What the evidence says

* **Most historical arbitrage profit came from single multi-outcome events**, not clever
  cross-market logic. An academic study of April 2024 to April 2025 estimated about $40M of
  realised arbitrage, mostly "rebalancing" inside negRisk events (prices of all outcomes not
  summing to 1). LLM-detected cross-market pairs were rare and small (13 strict pairs out of
  374 checked in one study). APAB therefore treats negRisk partitions as the core strategy and
  cross-market logic as a bonus.
* **LLM relationship detection is unreliable** (~60-70% accuracy reported). Literal rules beat
  common sense: an event most people would call an "invasion" was ruled not to be one.
  Keep human approval on for cross-market relationships until the verifiers have a track record.
* **Windows are short and thin.** One 2026 measurement in NBA markets: 7 executable
  single-market episodes in a month (median 3.6 s) and ~290 combinatorial episodes with a median
  ~1% return, mostly capped around 15 shares. A bot polling once a second from far away will
  rarely be first; APAB uses the WebSocket feed instead.
* **Taker fees kill most of it in fee markets.** In 2026 the taker fee per share is
  `rate * (p(1-p))^exponent` (rates reported: crypto ~0.07, sports ~0.05, politics/finance
  ~0.04, geopolitics 0). For a basket "buy every YES" the fee is roughly
  `rate * (1 - sum p_i^2)` per $1 of payout: about 3 cents for five equally likely outcomes at
  rate 0.04, larger than the ~2 cent gaps typically seen. **Fee-free categories are where taker
  arbitrage can still work.** APAB reads each market's live fee schedule and prices it in.
* **Sports markets often delay taker orders** (Gamma `takerDelayMs`), which breaks
  near-simultaneous multi-leg execution, and such an order never fills at once (Polymarket
  answers it "delayed" and cancels it). APAB never trades these markets (not
  for entries, early exits or recovery), whatever `strategy.max_taker_delay_ms` says.
* **Disputes are common** (over 1,000 disputed markets in the first five months of 2026) and
  some resolutions were contested or overridden. Cross-market baskets carry that risk;
  same-event NO baskets mostly do not.

## Recommendations

1. **Start in paper mode and measure.** `apab report` shows how many opportunities appeared,
   how long they lasted and how many paper executions would have filled after a realistic
   delay. Two weeks of this tells you more than any estimate. Paper results lean pessimistic on
   purpose: liquidity a simulated fill took is never "bought" again until that price level
   disappears from the book, because the exchange never saw the paper trade. This record is
   kept in the database, so it holds across monitor restarts too. Read the report's `net P&L`,
   which subtracts what failed baskets lost while being unwound, not just `realized P&L`.
2. **Latency decides who is first.** Polymarket's infrastructure is reported in AWS eu-west-2
   (London), with the API edge measured near Amsterdam (about 1 ms from there against about
   90 ms from US East). Trading on Polymarket is only permitted where Polymarket allows it for
   the person trading: `GET https://polymarket.com/api/geoblock` reports what Polymarket thinks
   of a server's IP address.
3. **Focus on fee-free markets and negRisk NO baskets first.** NO baskets are the most robust
   structure: they only rely on "at most one outcome wins", which the contracts enforce.
4. **Keep sizes tiny at first** (defaults: $5 per trade, $40 total exposure, $3 daily loss
   limit) and raise them only after paper results hold up.
5. **Watch AI costs.** With $50-100 of capital, daily profits may be cents. AI discovery on the
   pay-per-token API could easily cost more than that; the default `claude_cli` backend uses a
   Claude subscription instead. Limit runs with `discovery.max_llm_calls_per_run`.
6. **Later improvements worth considering:**
   * *Maker-side arbitrage*: makers pay no fee and earn rebates. Posting resting orders that
     complete a basket only if filled avoids taker fees but adds partial-fill risk: a separate,
     more advanced strategy.
   * *Protocol V2 events* (new markets from Nov 2026): a full YES basket including the synthetic
     "Other" outcome can be merged into cash immediately, and Polymarket's combinatorial module
     may eventually allow atomic multi-leg trades.

## Access

Polymarket restricts trading by country. Its documentation publishes the list
(https://docs.polymarket.com/api-reference/geoblock) and its terms forbid using a VPN to get
around a restriction. National regulators can restrict the site independently of that list.
