# Polymarket CLOB: REST API and order mechanics (research notes, 2026-11)

Research notes on Polymarket's CLOB as of 2026-11-02/03: hosts and contract addresses, the public
market-data endpoints, the signed order model, order types and responses, fees, authentication,
rate limits and the geoblock check.

> Compiled 2026-11-02/03 by LLM research agents from Polymarket's open-source code (github.com/Polymarket/*)
> and web search, then checked claim by claim by a second, independent agent (see "Independent
> verification"). First-person statements are the research agent's. docs.polymarket.com and the live APIs
> were not reachable from the research environment, so [web] and [prior] items and the open questions
> are to be confirmed against the live API (`apab diag mirror` and `apab diag fees` cover two of them).
> These notes record what the sources said when they were read; what APAB does is in `src/apab/`.

## 0. Read this first: the older reference repos are OBSOLETE (V1)

Every V1 client and contract in `refs/` (local clones of the public github.com/Polymarket repositories) is archived:

- `py-clob-client`, `clob-client`, `rs-clob-client` and `ctf-exchange` (V1) all carry the banner "This repository has been archived ... **The client is no longer functional** ... Please migrate to [py-sdk / ts-sdk / rs-clob-client-v2]" [source].
  - Files: `github.com/Polymarket/py-clob-client/README.md:1-8`, `refs/clob-client/README.md:1-7`, `refs/rs-clob-client/README.md:1-7`.
- The migration docs say legacy `py-clob-client` and `@polymarket/clob-client` "only work against V1 and no longer work against production CLOB V2" [web: https://docs.polymarket.com/v2-migration].
- CLOB V2 went live around 2026-04-28 [web: cryptoslate, via changelog].

I therefore cloned the current official repos (read-only, never executed); `$V2` below stands for `github.com/Polymarket/`.

| Repo | HEAD date | Status |
|---|---|---|
| `py-sdk` (PyPI `polymarket-client`) | 2026-11-02 | Current, authoritative |
| `ts-sdk` | 2026-11-02 | Current |
| `rs-clob-client-v2` | 2026-10-28 | Current |
| `py-clob-client-v2` | 2026-10-15 | Deprecated in favour of py-sdk, but a clean, readable V2 reference |
| `clob-client-v2` | 2026-10-15 | Same as above |
| `ctf-exchange-v2` | 2026-04-13 | V2 exchange contracts. Audited by Quantstamp and Cantina, March 2026 |

**Second layer of change: "Protocol V2".** New markets created from 2026-11-02 use Protocol V2 [web: https://www.theblock.co/news/business/2026-10-06-polymarket-rolls-out-v2-upgrade-with-single-erc-1155-positions-contract-pusd-collateral-417804, https://cryptobriefing.com/polymarket-protocol-v2-mainnet-switchover/]:

- Positions live in a single ERC-1155 `PositionManager` instead of Gnosis CTF.
- There are per-type modules (binary, neg-risk, combinatorial).
- Orders for these markets go to `ExchangeV3`.
- Existing markets stay on CTF plus Exchange V2.

The SDK routes orders for a "v2 position id" to `exchange_v3` with EIP-712 domain version "3" [source: `$V2/py-sdk/src/polymarket/_internal/actions/orders/context.py:66-71`, `$V2/py-clob-client-v2/py_clob_client_v2/order_builder/builder.py:188-215`].

**The bot must support both market generations.**

Evidence tags: **[source]** = read in official source, **[web]** = web search summary (URL), **[prior]** = the research agent's background knowledge (unverified).

---

## 1. Hosts, contracts and constants

### Hosts [source: `$V2/py-sdk/src/polymarket/environments.py:101-109`]

| Service | URL |
|---|---|
| CLOB REST | `https://clob.polymarket.com` |
| Market WebSocket | `wss://ws-subscriptions-clob.polymarket.com/ws/market` |
| User WebSocket | `wss://ws-subscriptions-clob.polymarket.com/ws/user` |
| Gamma | `https://gamma-api.polymarket.com` |
| Data API | `https://data-api.polymarket.com` |
| Relayer | `https://relayer-v2.polymarket.com` |
| RTDS | `wss://ws-live-data.polymarket.com` |
| Chain | Polygon, chainId 137 |

### Polygon contracts (py-sdk PRODUCTION) [source: `environments.py:41-46, 91-99`]

| Role | Address |
|---|---|
| Collateral token **pUSD** (6 decimals, ERC-20, 1:1 USDC-backed; replaces USDC.e) | `0xC011a7E12a19f7B1f670d46F03B03f3342E82DFB` |
| Conditional Tokens (CTF, ERC-1155) | `0x4D97DCd97eC945f40cF65F87097ACe5EA0476045` |
| **CTF Exchange V2** (standard markets) | `0xE111180000d2663C0091e4f400237545B87B996B` |
| **NegRisk CTF Exchange V2** | `0xe2222d279d744050d28e00520010520000310F59` |
| Exchange V3 (Protocol V2 positions) | `0xe3333700cA9d93003F00f0F71f8515005F6c00Aa` |
| Protocol V2 router | `0x12121212006e4CD160D18e3f00711DA5c3372600` |
| PositionManager (Protocol V2 ERC-1155) | `0x006F54F7f9A22e0000CC2AB60031000000ae9fEF` |
| Binary module | `0x1000008dD9001B968442c1000017eaE6E0dA00Ba` |
| NegRisk module | `0x200000900045e3B6259600682756002200028933` |
| Combinatorial module | `0x30000034706c7d8e12009dab006be20000c031a8` |
| NegRisk adapter (CTF-era) | `0xd91E80cF2E7be2e162c6513ceD06f1dD0dA35296` |
| Collateral adapter | `0xAdA100Db00Ca00073811820692005400218FcE1f` |
| NegRisk collateral adapter | `0xadA2005600Dec949baf300f4C6120000bDB6eAab` |
| Auto-redeem operator | `0xa1200000d0002264C9a1698e001292D00E1b00af` |

Address caveats:

- **Collateral adapters conflict.** The `ctf-exchange-v2` README lists different adapter addresses (`0xADa100874d00e3331D00F2007a9c336a65009718`, `0xAdA200001000ef00D07553cEE7006808F895c6F1`). The docs search result names `0xadA2005600Dec949baf300f4C6120000bDB6eAab` as "current", which matches py-sdk [web: https://docs.polymarket.com/v2-migration]. Trust py-sdk and verify on Polygonscan.
- **Do not use the V1 addresses.** The V1 exchanges are `0x4bFb41d5B3570DeFd03C39a9A4D8dE6Bd8B8982E` and NegRisk `0xC5d563A36AE78145C45a50134d48A1215220f80a`, and V1 collateral is USDC.e `0x2791Bca1...4174` (`refs/py-clob-client/py_clob_client/config.py:13-28`). These are V1 only.

Other constants:

- Collateral and conditional tokens both use **6 decimals**: 1 share = 1,000,000 base units [source: `$V2/py-clob-client-v2/py_clob_client_v2/constants.py:39-40`].
- Pagination: start cursor `"MA=="`, end cursor `"LTE="` [source: `constants.py:28-29`].

---

## 2. Public (no-auth) market-data endpoints

Paths come from `$V2/py-clob-client-v2/py_clob_client_v2/endpoints.py:1-91` [source]. All are GET unless noted. `token_id` = ERC-1155 position id as a decimal string (also called `asset_id`).

| Endpoint | Request | Response / notes |
|---|---|---|
| `GET /ok`, `GET /time`, `GET /version` | none | `/version` → `{"version": 2}`. The client re-reads it on `order_version_mismatch` (client.py:284-289, 1242-1258) [source]. |
| `GET /book?token_id=` | none | See below. |
| `POST /books` | body `[{"token_id": "..."}, ...]` | Array of book objects. **Max items not documented** [web: none found]. |
| `GET /price?token_id=&side=BUY\|SELL` | none | `{"price": "0.53"}`. **side=BUY returns best BID, side=SELL returns best ASK.** The side names the resting orders, not your action. The API reference says so and live observations agree; the trading guide contradicts it [web: https://docs.polymarket.com/api-reference/market-data/get-market-price.md, py-clob-client issue #180]. Prefer reading `/book` directly. |
| `POST /prices` | body `[{"token_id", "side"}]` | `{token_id: {"BUY": "0.52", "SELL": "0.53"}}` [source: py-sdk `_internal/actions/clob.py`, `_PricesAdapter`] |
| `GET /midpoint?token_id=` | none | `{"mid": "0.525"}` |
| `POST /midpoints` | body `[{"token_id"}]` | `{token_id: "0.525"}` |
| `GET /spread?token_id=` | none | `{"spread": "0.01"}` |
| `POST /spreads` | body `[{"token_id"}]` | `{token_id: "0.01"}` |
| `GET /last-trade-price?token_id=` | none | `{"price": "...", "side": "BUY"\|"SELL"\|""}`. Empty side = no trade. |
| `POST /last-trades-prices` | body `[{"token_id"}]` | `[{"token_id", "price", "side"}]`. Max 500 ids per call per the CN docs [web]. |
| `GET /tick-size?token_id=` | none | `{"minimum_tick_size": 0.01}` |
| `GET /neg-risk?token_id=` | none | `{"neg_risk": true}` |
| `GET /fee-rate?token_id=` | none | `{"base_fee": <bps>}`. **V1 legacy.** The V2 order does not carry a fee rate; see §6. |
| `GET /clob-markets/{condition_id}` | none | **Use this for market parameters in V2.** Compact keys, see below. |
| `GET /markets-by-token/{token_id}` | none | `{"condition_id": "0x..."}` |
| `GET /prices-history` | `market` (= token id), `startTs`, `endTs`, `fidelity` (minutes), `interval` (`1h`, `6h`, `1d`, `1w`, `max`) | Needs either `interval` or both `startTs` and `endTs`. The ts-sdk caps a range at 15 days [source: `clob-client-v2` endpoints; py client.py:441-455; ts-sdk markets.ts:598]. |
| `GET /markets?next_cursor=`, `GET /simplified-markets`, `GET /sampling-markets`, `GET /sampling-simplified-markets` | `next_cursor` | `{"data": [...], "next_cursor": "...", "limit", "count"}`. Loop until `next_cursor == "LTE="`. |
| `GET /markets/{condition_id}` | none | Full market object |
| `GET /markets/live-activity/{condition_id}` | none | Trade events (V2 path; V1 was `/live-activity/events/`). |

### `GET /book` response [source: py-sdk `models/clob/order_book.py:31-49`, `py-clob-client-v2/utilities.py:8-48`]

```json
{"market":"0x<condition_id>","asset_id":"<token_id>","timestamp":"1757908892351",
 "hash":"<sha1>","bids":[{"price":"0.48","size":"120"},{"price":"0.50","size":"30"}],
 "asks":[{"price":"0.56","size":"10"},{"price":"0.53","size":"200"}],
 "min_order_size":"5","tick_size":"0.01","neg_risk":false,"last_trade_price":"0.52"}
```

- **Ordering (critical).**
  - `bids` are **ascending**: lowest first, **best bid = last element**.
  - `asks` are **descending**: highest first, **best ask = last element**.
  - The py-sdk docstrings say exactly this ("Ascending price order, lowest bid first" / "Descending price order, highest ask first", order_book.py:41-44). Its HTML repr uses `bids[-1]` and `asks[-1]` as best (order_book.py:78-79). Every SDK walks `reversed(asks)` to fill a BUY (py-sdk estimate.py:199-226) [source].
  - **Do not assume `[0]` is best. Sort defensively by price.**
- `timestamp` is epoch milliseconds as a string. Prices and sizes are decimal strings.
- `hash`: server SHA1 over compact JSON in the key order market, asset_id, timestamp, hash="", bids, asks, min_order_size, tick_size, neg_risk, last_trade_price (utilities.py:26-48) [source].

### `GET /clob-markets/{condition_id}` compact schema [source: `$V2/rs-clob-client-v2/src/clob/types/response.rs:760-805`, py-sdk `market_data.py:288-333`]

```json
{"c":"0x<condition_id>","t":[{"t":"<yes_token_id>","o":"Yes"},{"t":"<no_token_id>","o":"No"}],
 "mts":0.01,"mos":5,"nr":false,"fd":{"r":0.07,"e":1,"to":true},"mbf":..., "tbf":..., "rfqe":false}
```

| Key | Meaning |
|---|---|
| `mts` | Minimum tick size |
| `mos` | Minimum order size (shares) |
| `nr` | neg_risk. **Omitted when false.** |
| `fd` | Platform fee: `r` rate, `e` exponent, `to` taker_only. **Absent means zero fee.** |
| `mbf` / `tbf` | Legacy V1 base fees, "unused in V2 settlement" |

`MarketDetails` also documents `accepting_orders`, `seconds_delay`, `taker_order_delay_enabled`, `game_start_time`, `clear_book_on_start`, `blockaid_check_enabled` [source: `py-clob-client-v2/clob_types.py:454-505`].

---

## 3. CRITICAL: YES and NO books are views of ONE book (do not double-count)

**Determination: the YES book and the NO book of a binary market are mirrored views of the same resting orders.** Confidence: medium-high (~85%).

- A resting BUY NO at q appears **as itself** in the NO book's bids.
- It also appears in the YES book's asks as a SELL YES at 1−q, with the same size.
- `GET /book?token_id=<NO>` is the complement-mirror of `GET /book?token_id=<YES>`: NO asks at (1−p) mirror YES bids at p, and NO bids at (1−p) mirror YES asks at p.

Evidence:

1. **Official docs:** "Designed for binary markets, the contract enables complementary tokens to match across a unified order book" [web: https://docs.polymarket.com/developers/CLOB]. The prices/orderbook concept page says a YES bid and a NO bid summing to $1.00 match by minting one YES plus one NO [web: https://docs.polymarket.com/concepts/prices-orderbook.md].
2. **Secondary sources:** "every BUY order for Outcome 1 at price X is simultaneously visible as a SELL order for Outcome 2 at price (100¢ − X)"; "the YES and NO sides are two views of one book" [web: awesome.ecosyste.ms polymarket-apis page; defirate.com]. One web summary claimed the books are separate. It rests on UI and token separation and gives no API evidence, so I weight it low.
3. **Contract design [source]:** `ctf-exchange-v2/src/exchange/libraries/Structs.sol:77-84` defines `MatchType {COMPLEMENTARY (buy vs sell, same token), MINT (both BUYs, opposite tokens), MERGE (both SELLs, opposite tokens)}`. `Trading.sol:577-589` derives the match type per maker. `Trading.sol:400-420` batches one `splitPosition` (mint) and/or one `mergePositions` per match. A single taker order can therefore fill against both kinds of liquidity in one `matchOrders` call (`_settleMakerOrders`, Trading.sol ~395-440).
4. **[prior]** Live observation in 2024-25: summing YES-book asks plus NO-book asks at mirrored prices showed identical sizes level by level, and WS `price_change` events update both asset ids for one order.

### How an incoming BUY YES (limit price p, size n) can fill

It is matched by the operator, off-chain, against:

- **(a) COMPLEMENTARY:** resting SELL YES orders with ask ≤ p. Collateral goes from buyer to seller and YES tokens from seller to buyer.
- **(b) MINT:** resting BUY NO orders with price q where p + q ≥ 1, i.e. q ≥ 1−p.
  - The exchange pulls collateral from both buyers and calls `splitPosition` to mint YES+NO pairs. YES goes to the taker and NO to the maker.
  - Contract crossing check (Trading.sol:660-664): `taker.takerAmt*maker.makerAmt + maker.takerAmt*taker.makerAmt >= taker.takerAmt*maker.takerAmt`, i.e. priceA + priceB ≥ 1.

Symmetrically, an incoming SELL YES fills against BUY YES (COMPLEMENTARY) or SELL NO (MERGE: priceA + priceB ≤ 1, Trading.sol:666-670).

### Implications for the arb engine

1. **Liquidity count.** Available YES-buy liquidity at ≤ p = the YES book's asks ≤ p. These already include the mirrored NO bids ≥ 1−p. **Never add NO-book bids on top**, or you double-count.
2. **Intra-market YES+NO < 1 is impossible.** Buying YES and buying NO for < $1 total would require crossing orders the matching engine already crosses, so it cannot persist. Real opportunities are cross-market: neg-risk sets, logically linked markets, and Protocol-V1 vs V2 duplicates.
3. **Settlement price.** The taker receives the balance delta, which includes price improvement. The contract measures `taking = balanceAfter - balanceBefore` and requires `>= taking computed from its own limit price` (Trading.sol:300-330). [source]

**Live check to settle this (do it before trading):** fetch `/book` for YES and NO of ~20 markets in the same second. Assert `{(1−p, s) for YES bids} == {(p', s') for NO asks}`, and likewise for the other side.

---

## 4. Signed order model (CTF Exchange V2)

### On-chain struct and EIP-712

Source: `ctf-exchange-v2/src/exchange/libraries/Structs.sol:25-75`, py-sdk `_internal/actions/orders/typed_data.py:9-57`, `rs-clob-client-v2/src/clob/types/mod.rs:446-515` [source].

```
Order(uint256 salt,address maker,address signer,uint256 tokenId,uint256 makerAmount,
      uint256 takerAmount,uint8 side,uint8 signatureType,uint256 timestamp,bytes32 metadata,bytes32 builder)
ORDER_TYPEHASH = 0xbb86318a2138f5fa8ae32fbe8e659f8fcf13cc6ae4014a707893055433818589
EIP712Domain(string name,string version,uint256 chainId,address verifyingContract)
  name = "Polymarket CTF Exchange", version = "2" (CTF markets) | "3" (Protocol V2 / Exchange V3)
  chainId = 137
  verifyingContract = Exchange V2 | NegRisk Exchange V2 (if neg_risk) | Exchange V3 (if v2 position id)
```

**Removed vs V1:** `taker`, `nonce`, `feeRateBps` and the signed `expiration` are gone.

**Added:**

- `timestamp`: order creation time in **milliseconds**.
- `metadata` (bytes32, default zero).
- `builder` (bytes32 builder code, zero = none).

`expiration` is still sent in the JSON payload but is **not signed** (mod.rs:487-489), so it is enforced off-chain only.

| Field | Meaning |
|---|---|
| `salt` | Random. Must fit a JSON number ≤ 2^53−1 (ts-sdk caps it at `Number.MAX_SAFE_INTEGER`; rs serializes it as u64) [source]. |
| `maker` | Funder: the address holding funds (proxy, safe or deposit wallet, or the EOA itself). |
| `signer` | The EOA that signs. For POLY_1271 (deposit wallet), signer = the wallet contract (builder.py:64-67) [source]. |
| `tokenId` | Asset bought (BUY) or sold (SELL). |
| `makerAmount` | What you give: USDC base units for BUY, shares for SELL. |
| `takerAmount` | Minimum you receive: shares for BUY, USDC for SELL. |
| `side` | 0 = BUY, 1 = SELL. |
| `signatureType` | 0 EOA, 1 POLY_PROXY (Magic/email proxy), 2 POLY_GNOSIS_SAFE (browser-wallet safe), 3 POLY_1271 (deposit wallet / smart-contract wallet) (Structs.sol:59-68) [source]. |

Implied limit price = makerAmount/takerAmount for BUY, takerAmount/makerAmount for SELL. The contract fills pro-rata: `taking = making * takerAmount / makerAmount`, floor division (CalculatorHelper.sol:5-10) [source].

### POST body (`POST /order`)

Source: `py-clob-client-v2/order_utils/model/order_data_v2.py:51-79`, py-sdk `orders/post.py:57-82` [source].

```json
{"order":{"salt":1234567890123,"maker":"0xFunder","signer":"0xSigner","tokenId":"<decimal>",
  "makerAmount":"5300000","takerAmount":"10000000","side":"BUY","expiration":"0",
  "signatureType":0,"timestamp":"1762128000123","metadata":"0x00…00","builder":"0x00…00",
  "signature":"0x…"},
 "owner":"<API key>","orderType":"GTC","deferExec":false,"postOnly":false}
```

In the JSON body, `side` is the string "BUY"/"SELL" and `salt` is a number. `owner` is the API key, not an address.

### Price/size to amounts (limit orders) [source: py-sdk `orders/limit.py:140-159`, `context.py:18-25`]

The rounding config per tick size is the same in py-sdk, py-clob-client-v2 builder.py:37-44 and rs `TickSize` (mod.rs:400-416).

| tick | price decimals | size decimals | amount decimals |
|---|---|---|---|
| 0.1 | 1 | 2 | 3 |
| 0.01 | 2 | 2 | 4 |
| 0.005 | 3 | 2 | 5 |
| 0.0025 | 4 | 2 | 6 |
| 0.001 | 3 | 2 | 5 |
| 0.0001 | 4 | 2 | 6 |

- Allowed tick sizes are **{0.1, 0.01, 0.005, 0.0025, 0.001, 0.0001}**. 0.005 and 0.0025 are new in V2 (market_data.py:101-110).
- The price must be a multiple of the tick and lie in [tick, 1−tick] (context.py:36-59).

Algorithm, using Decimal:

```
BUY : taker = floor(size, size_dec);  maker = R(taker*price)
SELL: maker = floor(size, size_dec);  taker = R(maker*price)
R(v) = v if decimals(v) <= amt_dec else { v = ceil(v, amt_dec+4); if decimals(v) > amt_dec: v = floor(v, amt_dec) }
base_units = round_half_even(v * 10^6)
```

Example (tick 0.01): BUY 10 @ 0.53 → makerAmount = 5,300,000 (5.30 pUSD) and takerAmount = 10,000,000 (10 shares).

### Market orders [source: py-sdk `orders/market.py:367-389`, `estimate.py:199-226`; V2 builder.py:100-130]

- BUY `amount` = **pUSD to spend**. SELL `amount` / `shares` = **shares to sell**.
- Price = the worst level needed to fill, from walking `reversed(asks)` or `reversed(bids)`. Under FOK an insufficient book raises; under FAK it falls back to `asks[0]` / `bids[0]`.
- V2 rounds the price **down** (`round_down(price, price_dec)`; V1 used round-half).
- BUY: `maker = floor(amount, 2)` and `taker = R'(maker/price)`, where R' always ends in floor. The floor keeps the implied price ≥ the limit so an ask exactly at the limit can still be lifted (market.py:367-389 comment).
- A market order is just a marketable limit order with `orderType` FOK or FAK and expiration 0 [web: docs trading/orders/create].
- The py-sdk "protected" market order lets you pass `max_price` / `min_price` explicitly. **Use this.** Never let the client derive the price from a stale book.

Min order size: from book `min_order_size` or clob-markets `mos` (typically 5 shares [prior]). [prior] There is also a minimum $1 notional for marketable BUYs; error text along the lines of "invalid amount for a marketable BUY order ($x), min size: $1".

Tick size can change mid-life (WS `tick_size_change` event, e.g. 0.01 → 0.001 near the price extremes). The SDK re-fetches market info when price validation fails (limit.py:86-107) [source fixture: rs tests/websocket.rs:186-195; rule = prior].

---

## 5. Order types, posting, cancels, responses

| Type | Semantics |
|---|---|
| **GTC** | Rests until filled or cancelled. |
| **GTD** | Rests until `expiration` (unix seconds). The server applies a 60 s safety margin: for a lifetime of N seconds, set `expiration = now + 60 + N`. Expiration must be ≥ 180 s in the future: py-sdk `_MIN_EXPIRATION_BUFFER_S = 180` (limit.py:26) [source]; docs say "at least 3 minutes" [web: docs trading/orders/create]. |
| **FOK** | Must fill entirely and immediately, or it is killed. Error: "order couldn't be fully filled. FOK orders are fully filled or killed." |
| **FAK** | Fills whatever is available immediately and cancels the rest. Error when nothing matches: "no orders found to match with FAK order. FAK orders are partially filled or killed if no match is found." |
| **postOnly** | Only with GTC or GTD. Rejected if it would cross: "invalid post-only order: order crosses book". |
| **deferExec** | Boolean in the V2 payload; returns without waiting for execution. |

[source: py-sdk `models/clob/order_response.py:13-43`, `orders/post.py:57-82`]

- **Batch:** `POST /orders` with an array of the same objects, **max 15** per request (py-sdk `post.py:14` `_MAX_BATCH = 15`) [source]; the docs schema `maxItems: 15` [web: https://docs.polymarket.com/api-reference/trade/post-multiple-orders.md].
  - Orders in a batch are processed **in parallel and are NOT atomic** [web]. A multi-leg arb is never all-or-nothing at the API level.
- **Response** (per order): `{"success": bool, "errorMsg": "", "orderID": "0x…", "status": "matched"|"live"|"delayed"|"unmatched", "makingAmount": "…", "takingAmount": "…", "tradeIDs": [...], "transactionsHashes": [...]}` (order_response.py:46-54).
  - An order is accepted iff `success && errorMsg == "" && orderID != "" && status in {live, matched, delayed}`.
  - Settlement is asynchronous: `transactionsHashes` may be empty even when matched. Poll `GET /data/trades?id=`.
- **Statuses:**
  - Order statuses: `LIVE, MATCHED, DELAYED, UNMATCHED, CANCELED, CANCELED_MARKET_RESOLVED, CANCELED_NOT_ENOUGH_BALANCE, CANCELED_MARKET_NOT_FOUND, CANCELED_EXPIRED_ORDER, CANCELED_ORDER_TIMED_OUT, INVALID` (user_events.py:38-50).
  - Trade statuses: `MATCHED → MINED → CONFIRMED`, or `RETRYING → FAILED`, plus `MATCHED_NOT_BROADCASTED`. **CONFIRMED and FAILED are terminal.** REST returns them prefixed, e.g. `TRADE_STATUS_CONFIRMED` (account.py:19-41) [source].
  - **A "matched" fill can still FAIL on-chain.** Treat legs as uncertain until CONFIRMED.
- **Taker delay:** some markets (sports: `seconds_delay`, `taker_order_delay_enabled`) hold marketable orders. The response status is `delayed` and becomes `unmatched` (resting) if the delay expires without a fill. The docs mention a 1 s sports delay and a 250 ms hold on some crypto/finance up/down markets [web: https://docs.polymarket.com/concepts/order-lifecycle]. **Exclude delayed markets from arbitrage, or handle them.**
- **Error strings** (order_response.py:35-43, 151): "the market is not yet ready to process new orders", "invalid nonce", "invalid expiration", "post-only mode: only post-only orders and cancels are allowed", "not enough balance / allowance", `order_version_mismatch` (constants.py:31). On version mismatch, re-query `/version` and rebuild the order.
- **Cancels** (L2) [source: py-sdk `orders/cancel.py`, V2 client.py:1011-1042]:
  - `DELETE /order` with body `{"orderID": "0x…"}`.
  - `DELETE /orders` with body `["0x…", ...]`, max 3000.
  - `DELETE /cancel-all`.
  - `DELETE /cancel-market-orders` with body `{"market": "<condition_id>", "asset_id": "<token_id>"}`, at least one field.
  - Response: `{"canceled": [...], "not_canceled": {id: reason}}`.
- **Other L2 endpoints:**
  - `GET /data/order/{id}`
  - `GET /data/orders?id=&market=&asset_id=&next_cursor=` (paginated)
  - `GET /data/pre-migration-orders`
  - `GET /data/trades?id=&maker_address=&market=&asset_id=&before=&after=&next_cursor=`
  - `GET /balance-allowance?asset_type=COLLATERAL|CONDITIONAL|CONDITIONAL-V2&token_id=&signature_type=`
  - `GET /balance-allowance/update` (same params; refreshes the server's cached balance)
  - `GET /notifications`
  - `GET /auth/ban-status/closed-only`
- **No on-chain cancel in V2.** The contract has no `cancelOrder` and no nonces (CTFExchange.sol). Cancellation is off-chain only. The on-chain emergency brake is `pauseUser()` on the exchange, which takes effect after `userPauseBlockInterval` blocks (default 100, about 3-4 min on Polygon) (UserPausable.sol:14, 27-32) [source]. Keep signed orders short-lived.

---

## 6. Fees (V2)

Fees are **not signed** in V2. The operator passes `takerFeeAmount` and `makerFeeAmounts[]` to `matchOrders` (CTFExchange.sol `matchOrders`). The contract only checks `fee <= cashValue * maxFeeRateBps / 10000`:

- `maxFeeRateBps` defaults to 500 (5%) and is admin-settable to < 10000 (Fees.sol:17, 44-51).
- `cashValue` = making amount for BUY, taking amount for SELL (Trading.sol:563-575).

[source]

**Fees are always in collateral (pUSD, asset id 0):**

- **BUY:** the fee is charged **on top**. The exchange pulls `fillAmount + feeAmount` from the buyer (Trading.sol:233, 312).
- **SELL:** the fee is **deducted from proceeds**, and `require(fee <= proceeds)` (Trading.sol:355-370) [source].

**Platform fee formula** [source: py-sdk `orders/market.py:409-421`, ts-sdk `market.ts:427-449`, `py-clob-client-v2/fees.py:22-40`]:

```
fee_per_share(p) = r * (p*(1-p))^e        # r = fd.r, e = fd.e from /clob-markets
fee(C shares)    = C * r * (p*(1-p))^e    # USDC; the docs write it as C × feeRate × p × (1−p), i.e. e = 1
BUY max_spend solve: amount = max_spend / (1 + r*(p(1-p))^e / p + builder_taker_rate)
```

[web: https://docs.polymarket.com/trading/fees confirms `fee = C × feeRate × p × (1 − p)`]

- The fee is highest at p = 0.5 and goes to 0 at the extremes.
- `fd` absent means a fee-free market. `fd.to = true` means takers only.
- The docs say makers are never charged, and makers on fee markets get rebates (a % of taker fees) [web: https://docs.polymarket.com/market-makers/maker-rebates.md].
- Builder taker or maker fees apply only if you set a non-zero `builder` code (`GET /fees/builder-fees/{code}` → `builder_taker_fee_rate_bps`).

**Current schedule [web, conflicting; read `fd` live per market]:**

| Category | Taker rate r | Maker rebate | Exponent |
|---|---|---|---|
| Crypto | 0.07 (was 0.072) | 20% | Docs examples imply e = 1 |
| Sports | 0.05 (raised from 0.03 around July 2026, per a third-party source) | 15% | not stated |
| Finance / Politics / Mentions / Tech | ~0.04 | not stated | not stated |

- Other categories (Economics, Culture, Weather, Other) are fee-enabled with category rates.
- Geopolitics / world events are reported fee-free.
- Some third-party sources claim exponents of 0.5 or 2 for some categories. **Always use `fd.r` and `fd.e` from `/clob-markets/{condition_id}`; never hardcode.**

Sources: https://docs.polymarket.com/trading/fees, https://medium.com/coinmonks/polymarket-just-changed-its-fees-heres-what-bot-traders-need-to-know-c11132e55d5c, https://pineanalytics.substack.com/p/polymarket-fee-rollout

**Worked example** (crypto, r = 0.07, e = 1): taker BUY 100 shares @ 0.30 → fee = 100 × 0.07 × 0.21 = 1.47 pUSD. Total cost = 30 + 1.47 = 31.47.

**Arb guarantee per leg:** cost_i = q·ask_i + q·r_i·(ask_i(1−ask_i))^e_i. For an inexact fill at a better price, re-compute using the actual fill prices.

The operator's fee rounding is unknown (see open questions). Budget +1 base unit per fill.

---

## 7. Authentication

### L1 (wallet key)

EIP-712 domain `{name: "ClobAuthDomain", version: "1", chainId: 137}`. Struct `ClobAuth(address address, string timestamp, uint256 nonce, string message)` with message `"This message attests that I control the given wallet"` [source: py-sdk `_internal/l1_auth.py:8-41`].

Headers: `POLY_ADDRESS`, `POLY_SIGNATURE`, `POLY_TIMESTAMP` (unix seconds), `POLY_NONCE` (default 0).

Endpoints:

- `POST /auth/api-key`: create.
- `GET /auth/derive-api-key`: deterministic per (address, nonce).

Both return `{"apiKey", "secret", "passphrase"}`. The usual pattern is create-or-derive.

### L2 (HMAC)

`sig = urlsafe_b64(HMAC_SHA256(urlsafe_b64decode(secret), str(ts) + METHOD + requestPath + body))`.

- `body` is the **exact serialized JSON string sent**, compact (`separators=(",", ":")`).
- `requestPath` excludes the query string in the clients' GET calls.

Headers: `POLY_ADDRESS` (signer EOA), `POLY_SIGNATURE`, `POLY_TIMESTAMP`, `POLY_API_KEY`, `POLY_PASSPHRASE` [source: `py-clob-client-v2/headers/headers.py:36-69`, `signing/hmac.py`].

Clock skew matters. The clients support `use_server_time`, which calls `GET /time`.

### Wallets / funder

| signatureType | `maker` (funder) | `signer` |
|---|---|---|
| 0 EOA | EOA | EOA |
| 1 POLY_PROXY | Proxy wallet | EOA |
| 2 GNOSIS_SAFE | Safe | EOA |
| 3 DEPOSIT_WALLET (POLY_1271) | Deposit wallet | Deposit wallet; the signature uses a Solady TypedDataSign wrapper |

[source: py-sdk `wallet.py:20, 30-35`; V2 `exchange_order_builder_v2.py:94-239`]

**Simplest for a bot: a dedicated EOA (type 0)**, which needs POL for approval gas.

### Approvals

py-sdk `relayer/approvals.py:246-330` [source] requires max ERC-20 approval of **pUSD** to:

- Exchange V2
- NegRisk Exchange V2
- Collateral adapter
- NegRisk collateral adapter
- Protocol V2 router
- Exchange V3
- (perps deposit; not needed)

It requires `setApprovalForAll` on **CTF** for:

- Exchange V2, NegRisk Exchange V2
- Both collateral adapters
- Auto-redeem operator
- Binary module, NegRisk module

It requires `setApprovalForAll` on **PositionManager** for:

- Router
- Exchange V3
- Auto-redeem operator

To trade you need pUSD: wrap USDC through the CollateralOnramp `wrap()` (`0x93070a847efEf7F70739046A929D47a521F5B8ee` per the ctf-exchange-v2 README) [source/web].

---

## 8. Rate limits, heartbeat, geoblock

### Rate limits [web: https://docs.polymarket.com/api-reference/rate-limits, changelog]

- `POST /order`:
  - Changelog 2026-04-08: burst 5,000 / 10 s and 48,000 / 10 min.
  - Changelog 2026-06-01: sustained 120,000 / 10 min (200/s). The CN page shows 5,000 / 10 s burst.
  - The English page (3,500 / 10 s, 36,000 / 10 min) looks stale.
- Market-data endpoints have their own (lower) per-endpoint limits. Check the live page.
- Throttling is via **delay / queueing (Cloudflare)** rather than immediate rejection. HTTP 429 with `retry-after` is also handled by the SDK.
- Order and cancel responses carry `Poly-RateLimit-Remaining`, `Poly-RateLimit-Reset` (unix seconds), `Poly-RateLimit-Tier` and `Poly-RateLimit-Warning`. Per-signer buckets; warning mode before enforcement [source: py-sdk `rate_limit.py`, `clients/_transport.py:349-405`].

### Heartbeat (dead-man switch)

- Send `POST /v1/heartbeats` (L2) with body `{"heartbeat_id": ""}` first. Then send the returned `heartbeat_id` each time.
- A wrong id returns `{"error_msg": "Invalid Heartbeat ID", "heartbeat_id": "<expected>"}`.
- **Once started, if no valid heartbeat arrives within 10 s, ALL open orders for those API credentials are cancelled.** It only applies after the first heartbeat.

[source: `py-clob-client/client.py` post_heartbeat docstring; py-sdk `order_heartbeats.py`, `models/clob/order_heartbeats.py`; web: https://docs.polymarket.com/trading/manage-orders] The API reference lists `/heartbeats`; the SDKs use `/v1/heartbeats` (all three) [source].

WebSocket keepalive: send `PING` every 10 s on the market and user channels [web].

### Geoblock

- `GET https://polymarket.com/api/geoblock` → `{"blocked": bool, "ip", "country", "region"}`.
- Orders from blocked regions are rejected.
- There are close-only jurisdictions. Lists differ between doc pages (US, UK, FR, DE, AU, IT, BE, ... ; PL, SG, TH, TW close-only, among others). Check at runtime.
- `GET /auth/ban-status/closed-only` reports account-level close-only.

[web: https://docs.polymarket.com/api-reference/geoblock]

---

## 9. Arbitrage-engine checklist derived from the above

1. Market params: tick size (`mts`), min size (`mos`), neg_risk (`nr`), fees (`fd`) and token ids from `/clob-markets/{cid}`. Re-fetch on `tick_size_change`.
2. Liquidity: read **one** book per binary market (YES or NO; they mirror). Best bid/ask = **last** element. Walk depth.
3. Per leg, use limit price = the worst acceptable level and **FOK**, so each leg is atomic. The set of legs is NOT atomic: plan for partial completion (one leg fills, another is killed) and size so any residual is acceptable. Prefer the thinnest leg first.
4. Cost model: Σ q·p_i + Σ q·r_i·(p_i(1−p_i))^{e_i}, plus rounding (≤ 1e-6 per amount) plus pUSD wrap/unwrap costs. Proceeds: payoff 1 per complete set at resolution, or via merge/convert.
5. Treat fills as provisional until trade status CONFIRMED. Handle FAILED.
6. Skip markets with `seconds_delay > 0` / `taker_order_delay_enabled`, `accepting_orders = false`, or near `game_start_time` with `clear_book_on_start`.
7. Never mix V1 and V2: no `feeRateBps`, `nonce` or `taker` in V2 orders. Domain version "2" vs "3" by asset id namespace. Exchange address depends on neg_risk.


## Critical claims

- **[claim 1]** (high) The V1 clients and contracts in refs/ (py-clob-client, clob-client, rs-clob-client, ctf-exchange) are archived and do not work against production. Production runs CLOB V2: py-sdk / ts-sdk / rs-clob-client-v2 (py-clob-client-v2 and clob-client-v2 are deprecated but V2-compatible). Building on V1 code produces orders that are rejected.
- **[claim 2]** (high) The V2 signed order struct is Order(uint256 salt,address maker,address signer,uint256 tokenId,uint256 makerAmount,uint256 takerAmount,uint8 side,uint8 signatureType,uint256 timestamp,bytes32 metadata,bytes32 builder). EIP-712 domain name is 'Polymarket CTF Exchange', version '2' (or '3' for Protocol-V2 positions on Exchange V3), chainId 137. verifyingContract is Exchange V2 0xE111180000d2663C0091e4f400237545B87B996B, or NegRisk Exchange V2 0xe2222d279d744050d28e00520010520000310F59 when neg_risk. There is no taker, nonce or feeRateBps. timestamp is in ms. expiration is sent in the JSON but not signed.
- **[claim 3]** (high) GET /book ordering: bids are sorted ascending (best bid = LAST element) and asks are sorted descending (best ask = LAST element). Using [0] as best price is wrong.
- **[claim 4]** (medium) The YES and NO books of a binary market are mirrored views of one unified book. A resting BUY NO at q appears as a SELL YES (ask) at 1-q in the YES book. An incoming BUY YES at p fills against SELL YES ≤ p (COMPLEMENTARY) and against BUY NO ≥ 1-p (MINT, via splitPosition). Liquidity must not be summed across the two books.
- **[claim 5]** (high) Amount computation (V2): for a BUY limit, takerAmount = floor(size, 2dp) shares and makerAmount = taker*price rounded to the tick's amount decimals. For a SELL, makerAmount = floor(size, 2dp) and takerAmount = maker*price. Both are scaled ×1e6 (6 decimals). Rounding config by tick: 0.1→(price 1, size 2, amount 3); 0.01→(2,2,4); 0.005→(3,2,5); 0.0025→(4,2,6); 0.001→(3,2,5); 0.0001→(4,2,6). The price must be a tick multiple in [tick, 1-tick].
- **[claim 6]** (high) Market orders: for BUY, amount = pUSD to spend; for SELL, amount = shares to sell. They are marketable limit orders sent with orderType FOK or FAK. In V2 the price is rounded DOWN to the tick's price decimals, and a BUY's taker (share) amount is floored so the implied price stays ≥ the limit.
- **[claim 7]** (high) V2 fees are not signed. The operator chooses them at match time, capped on-chain at maxFeeRateBps (default 500 = 5%) of cash value. They are always paid in collateral: a BUY pays the fee ON TOP of its making amount, and a SELL has it deducted from proceeds. The platform taker fee is fee = shares × r × (p(1-p))^e, with r and e from /clob-markets/{condition_id} field fd (absent = no fee; fd.to = taker-only). Makers are not charged and fee markets pay maker rebates.
- **[claim 8]** (medium) Category fee rates change over time and sources conflict (e.g. crypto r≈0.07 with 20% maker rebate, sports 0.05 with 15%; geopolitics reported fee-free). Read fd.r and fd.e per market at runtime rather than hardcoding.
- **[claim 9]** (high) POST /orders accepts at most 15 orders. Batch orders are processed in parallel and are not atomic. A multi-leg arbitrage can therefore end partially executed; each leg should be FOK and the system must tolerate leg risk.
- **[claim 10]** (high) An order response with status 'matched' does not mean settled. Trades go MATCHED→MINED→CONFIRMED, or RETRYING→FAILED (terminal: CONFIRMED, FAILED). transactionsHashes may be empty at response time. Some markets return 'delayed' (taker delay), which can become 'unmatched' and rest on the book.
- **[claim 11]** (high) Collateral is now pUSD (0xC011a7E12a19f7B1f670d46F03B03f3342E82DFB, 6 decimals), not USDC.e. Trading requires max pUSD approvals and CTF/PositionManager setApprovalForAll to the V2 exchanges, adapters, router, Exchange V3 and modules listed in py-sdk.
- **[claim 12]** (medium) Markets created from 2026-11-02 use Protocol V2: positions sit in PositionManager and orders go to Exchange V3 0xe3333700cA9d93003F00f0F71f8515005F6c00Aa with EIP-712 domain version '3' and neg_risk forced false. These asset ids have bits 40..103 equal to zero, the top byte is the module id (1 binary, 2 neg-risk, 3 combinatorial) and the low byte is the outcome index. Balance queries use asset_type CONDITIONAL-V2.
- **[claim 13]** (high) Heartbeat: POST /v1/heartbeats with {"heartbeat_id": ""} first, then the returned id. Once started, missing a valid heartbeat for 10 s cancels ALL open orders for those API credentials. A wrong id returns 'Invalid Heartbeat ID' together with the expected id.
- **[claim 14]** (high) There is no on-chain cancel or nonce in Exchange V2; cancellation is off-chain only. The only on-chain brake is pauseUser(), which takes effect after userPauseBlockInterval blocks (default 100). GTD expiration is enforced off-chain, with a 60 s safety margin and a ≥180 s minimum.
- **[claim 15]** (medium) GET /price?side=BUY returns the best BID and side=SELL returns the best ASK. The side refers to the resting orders, not to the action you would take.

## Independent verification

- [claim 1] **confirmed**
- [claim 2] **confirmed**
- [claim 3] **confirmed**
- [claim 4] **uncertain**: Matching across YES and NO (COMPLEMENTARY, MINT and MERGE inside one matchOrders) is confirmed from contract source. The display mirror in the REST /book output is not confirmed from a primary source. To settle it, fetch GET /book for both token_ids of about 20 markets in the same instant and assert YES.bids[(p,s)] == NO.asks[(1-p,s)]. Until then, treat the two books as views of one liquidity pool and never sum depth across them. This is the safe choice either way.
- [claim 5] **confirmed**
- [claim 6] **confirmed**
- [claim 7] **confirmed**
- [claim 8] **confirmed**
- [claim 9] **confirmed**
- [claim 10] **confirmed**
- [claim 11] **confirmed**
- [claim 12] **uncertain**: Signing and routing details are confirmed, but '(all) markets created from 2026-11-02 use Protocol V2' is unverified. Do not infer protocol from creation date. Read the Gamma market 'version' field per market, and/or test is_v2_position_id on its asset ids. Check newly created Gamma markets live to settle the cutover. The module-id semantics (1/2/3) are inferred from address prefixes, not documented.
- [claim 13] **confirmed**
- [claim 14] **confirmed**
- [claim 15] **confirmed**

### Additional findings from the verifier

1. The on-chain fee cap is weaker than 'capped at 5%'. In Fees.sol:44-51, _validateFeeWithMaxFeeRate returns early, with NO cap, when maxFeeRateBps == 0. An admin can set the cap anywhere below 100% via setMaxFeeRate (CTFExchange.sol:110). The bot should read getMaxFeeRate() on-chain at startup and periodically, and should not assume 500 bps.

2. A BUY order's signed makerAmount does not bound total spend. In Trading.sol:312 (taker) and :459-461 (maker), the BUY side transfers fill + fee, and _updateOrderStatus tracks only making. Wallet balance and allowance must cover makerAmount plus the worst-case fee (shares × r × (p(1-p))^e). For multi-leg arbitrage, profit checks must add the fee for BUY legs and subtract it from proceeds for SELL legs. Note that fd.e is typed u32 in rs-clob-client-v2 (response.rs:763), so it is an integer there. The current docs formula has no exponent, which is equivalent to e=1.

3. Taker price improvement. matchOrders measures what the taker actually receives by balance delta (Trading.sol:117-125, 323-331), and complementary settlement pays each maker at the maker's own price (Trading.sol:214-238). A marketable limit can therefore fill at better than its limit. The fill amounts in the response (makingAmount/takingAmount) and the trade records are the source of truth, not the limit price.

4. Exchange V2 matches one conditionId per matchOrders call (_validateTokenIds, Trading.sol:617-629). Cross-market neg-risk combinations (e.g. all candidates plus a party market) can never execute atomically through the CLOB. Leg risk is structural, which reinforces claim 9.

5. The market-order default in py-sdk is FAK, not FOK (market.py validate_market_order_params, order_type: MarketOrderType = 'FAK'). An arbitrage bot must pass FOK explicitly per leg. Without max_price/min_price, the SDK picks the price by walking the REST book (estimate.py), which can be stale. Always use the protected max_price/min_price path.

6. py-clob-client-v2 routes to Exchange V3 / domain '3' ONLY when position_id= is passed explicitly (order_builder/helpers.py _resolve_order_routing; builder.py:143,186-196). Passing a V2 position id as token_id signs for Exchange V2 domain '2', and the order would be rejected. py-sdk auto-detects with is_v2_position_id. Prefer py-sdk.

7. The collateral-adapter conflict (open question) is partly resolved. The official contracts page (WebSearch docs.polymarket.com/resources/contracts) lists CtfCollateralAdapter at 0xAdA100Db00Ca00073811820692005400218FcE1f, matching py-sdk environments.py:94 and ts-sdk environments.ts:162. The ctf-exchange-v2 README (0xADa100874d…, 0xAdA200001000…) is the outlier; its HEAD is dated 2026-04-13 and may be stale. Still verify on Polygonscan before sending approvals.

8. The order response error codes in py-sdk order_response.py:14-43 include 'fok_not_filled' (message "order couldn't be fully filled. FOK orders are fully filled or killed."), 'fak_not_filled', 'not_enough_balance', 'market_not_ready', 'post_only_would_cross', 'post_only_mode' and 'invalid_expiration'. These are useful for the leg-failure state machine. The order payload also carries 'deferExec': false and 'postOnly' (post.py:57-80), and postOnly is only valid for GTC/GTD.

9. Trade status has a sixth value, MATCHED_NOT_BROADCASTED, which the researcher omitted (account.py:19-31). REST serializes statuses with a 'TRADE_STATUS_' prefix while the WS stream does not.

10. For V2 markets, the docs say to read Gamma 'version' to choose between position id and CTF token id. Resolution should be tracked with Gamma 'resolutionStatus' (inactive/active/resolved) instead of 'umaResolutionStatus'. Source: WebSearch docs.polymarket.com/migrate/polymarket-v2/api-integrations.

11. Signed V2 orders use a 53-bit random salt (orders.py:11,67) and a ms timestamp. Order uniqueness and hash depend on both, and there is no nonce.

Sources: https://docs.polymarket.com/developers/CLOB ; https://docs.polymarket.com/trading/fees.md ; https://docs.polymarket.com/api-reference/trade/post-multiple-orders.md ; https://docs.polymarket.com/concepts/order-lifecycle ; https://docs.polymarket.com/trading/manage-orders ; https://docs.polymarket.com/trading/orders/create.md ; https://docs.polymarket.com/api-reference/market-data/get-market-price.md ; https://github.com/Polymarket/py-clob-client/issues/180 ; https://docs.polymarket.com/migrate/polymarket-v2/api-integrations ; https://crypto.news/polymarket-v2-could-change-how-users-bet-on-events/ ; https://docs.polymarket.com/resources/contracts

## Open questions (need a live check)

- Mirrored books (claim 4): confirm live. Fetch GET /book for the YES and NO token of ~20 markets in the same instant and assert YES bids (p,s) == NO asks (1-p,s) and vice versa. Also check whether hash/timestamp are shared.
- Exact operator fee rounding and computation basis: is the fee computed per maker fill at the maker's price or at the taker limit, and is it rounded up or down to 1e-6? Settle by placing a tiny taker order on a fee market and comparing the trade's fee field / FeeCharged event with C*r*(p(1-p))^e.
- Is fd.e an integer (Rust type u32) or can it be fractional (third parties claim 0.5)? The py types use float. Check /clob-markets across categories.
- POST /books, /prices, /midpoints, /spreads maximum items per request: undocumented. Probe with increasing sizes, or read the live API reference.
- Current per-endpoint rate limits for GET /book and POST /books, and the current POST /order burst after the 2026-06-01 changelog. Read https://docs.polymarket.com/api-reference/rate-limits live and watch the Poly-RateLimit-* headers.
- Protocol V2 (Exchange V3) markets: their source is not public, so the matching, fee and mint/merge semantics for PositionManager positions and the neg-risk/combinatorial modules are unverified. Do V3 books mirror the same way? Is V3 fee logic identical? Check Polymarket docs at https://docs.polymarket.com/protocol-v2-migration and test on one market.
- Did the 2026-11-02 Protocol V2 switchover actually happen on schedule, and are any market types still created on CTF + Exchange V2? Check Gamma for newly created markets and decode their token ids with is_v2_position_id.
- Collateral-adapter address conflict: ctf-exchange-v2 README (0xADa100874d…, 0xAdA200001000…) vs py-sdk (0xAdA100Db00Ca…, 0xadA2005600De…). Verify on Polygonscan which ones the exchanges and relayer currently use.
- The minimum notional for marketable BUY orders (believed $1) and typical min_order_size (believed 5 shares): confirm from live error messages and mos.
- Whether the heartbeat path /v1/heartbeats or /heartbeats is canonical (the SDKs use /v1/heartbeats; the API reference shows /heartbeats).
- Fill-time behaviour of FOK legs in neg-risk markets when the book changes between snapshot and match (latency between the WS book and the matching engine). Measure round-trip time from the bot's region; most Polymarket infra is reported to be in AWS eu-west-2 [prior].
