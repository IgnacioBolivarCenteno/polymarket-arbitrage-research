# Polymarket Gamma API and Data API (research notes, as of 2026-11-02)

Research notes on Polymarket's catalog API (Gamma) and its Data API as of 2026-11-02: endpoints,
pagination, the market and event objects, how to map a market to its YES and NO tokens,
negative-risk and augmented events, and rate limits.

> Compiled 2026-11-02/03 by LLM research agents from Polymarket's open-source code (github.com/Polymarket/*)
> and web search, then checked claim by claim by a second, independent agent (see "Independent
> verification"). First-person statements are the research agent's. docs.polymarket.com and the live APIs
> were not reachable from the research environment, so [web] and [prior] items and the open questions
> are to be confirmed against the live API (`apab diag mirror` and `apab diag fees` cover two of them).
> These notes record what the sources said when they were read; what APAB does is in `src/apab/`.

Evidence tags: **[source]** means I read it in official or vendor source code (path:line given). **[fixture]** means a real API response captured in a vendor test fixture. **[web]** means a web search summary of docs.polymarket.com or another site (URL given). **[prior]** means the research agent's background knowledge, not verified. **[derived]** means its own reasoning from the facts above it.

Abbreviations for the local copies of public code that were read (all read-only; `refs/` holds clones of github.com/Polymarket repositories, `pkgs/` published packages):
- `RS` = `refs/rs-clob-client` (official Rust SDK, HEAD dated 2026-05-11)
- `PA` = `pkgs/polyapis/x/polymarket_apis` (community `polymarket-apis` 2.3.0)
- `TSC` = `pkgs/pmclient016/package/dist` (**official `@polymarket/client` 0.16.0, published to npm 2026-11-02**. This is the newest source; it comes from the `Polymarket/ts-sdk` repo.)
- `TSB` = `pkgs/pmbindings015/package/dist` (official `@polymarket/bindings` 0.15.0, the wire schemas TSC uses)
- `NT` = `pkgs/naut/nautilus-polymarket-0.56.0` (NautilusTrader adapter; its `test_data/*.json` files are captured real Gamma and Data API responses from Mar-Apr 2026)
- `NR` = `refs/neg-risk-ctf-adapter` (official neg-risk contracts)

---

## 0. Things that changed in 2026 and break older code

1. **Polymarket Protocol V2 started on 2026-11-02.** Newly created markets switch to the V2 protocol on that date (pUSD collateral, one ERC-1155 positions contract, ExchangeV3). Gamma now has a market-level `version` field (`"v1"` | `"v2"`) and a `positionIds` array. **For v2 markets the trading IDs are in `positionIds`, not `clobTokenIds`.** [web] https://docs.polymarket.com/migrate/polymarket-v2/api-integrations ; [source] TSB `gamma/index.d.ts:105-108` (`enum ProtocolVersion {V1="v1",V2="v2"}`), `:141-152` (`MarketOutcome {label, tokenId, positionId, price}`). Older SDKs, including RS (May 2026) and PA 2.3.0, do **not** model `version` or `positionIds`.
2. **Data API v1 (`/positions`, `/trades`, `/activity`, `/holders`, ... with no prefix) was retired on 2026-10-24.** Use `/v2/*`. The v2 API uses snake_case response fields, a `{data, pagination}` envelope, and cursor-only pagination. [web] https://docs.polymarket.com/migrate/data-api-v1-to-v2 ; [source] TSC `chunk-XXQYUNFJ.js` (every Data call goes to `/v2/...`). Both PA's data client and RS's `src/data/client.rs:68-129` still target v1 and are obsolete.
3. **The offset-paginated Gamma `GET /markets` and `GET /events` were announced as deprecated on 2026-05-01**, in favour of `GET /markets/keyset` and `GET /events/keyset`. [web] https://x.com/PolymarketDevs/status/2047094733063999811 and https://docs.polymarket.com/changelog. I could not confirm whether the old endpoints still respond. The official TS client uses only the keyset routes [source] TSC `chunk-XXQYUNFJ.js` (`e.gamma.get("/events/keyset"...)`, `e.gamma.get("/markets/keyset"...)`).

---

## 1. Base URLs

| Service | Base URL | Evidence |
|---|---|---|
| Gamma (catalog) | `https://gamma-api.polymarket.com` | [source] RS `src/gamma/client.rs:85-88`; TSC `index.js` env table |
| Data API | `https://data-api.polymarket.com` (v2 under `/v2/...`) | [source] RS `src/data/client.rs:29`; TSC `index.js` |
| CLOB REST | `https://clob.polymarket.com` | [source] TSC `index.js` |
| CLOB WS | `wss://ws-subscriptions-clob.polymarket.com/ws/market` and `/ws/user` | [source] TSC `index.js` |

All Gamma and Data read endpoints are public. No auth is needed. [source] RS gamma client sends only `User-Agent`, `Accept`, `Content-Type` (`client.rs:101-115`).

---

## 2. Gamma endpoints

Paths are verified in [source] RS `src/gamma/client.rs:143-500` and TSC `chunk-XXQYUNFJ.js`, unless marked otherwise.

| Method/path | Purpose | Notes |
|---|---|---|
| `GET /markets/keyset` | List markets, cursor-paginated | **Preferred.** Response is `{"markets":[...], "next_cursor": "..."?}` [source] TSB `chunk-APE2KT36.js` (`mn=z.object({markets:..., next_cursor:...})`) |
| `GET /events/keyset` | List events, cursor-paginated, with nested `markets` | Response is `{"events":[...], "next_cursor": "..."?}` [source] TSB `chunk-APE2KT36.js` (`Tn=z.object({events:..., next_cursor:...})`) |
| `GET /markets` | Legacy offset list (plain JSON array) | Deprecation announced (§0.3). [source] RS `client.rs:364` |
| `GET /events` | Legacy offset list (plain JSON array) | Same as above. [source] RS `client.rs:313` |
| `GET /markets/{id}` | One market by numeric Gamma id | Query: `include_tag`, `locale`. [source] RS `client.rs:376`; TSC `nP()` |
| `GET /markets/slug/{slug}` | One market by slug | [source] RS `client.rs:388` |
| `GET /markets/{id}/tags` | Tags of a market | [source] RS `client.rs:401` |
| `GET /events/{id}` | One event | Query: `include_chat`, `include_template`, `include_best_lines`, `locale`. [source] TSC `ZO()`/`fy()` |
| `GET /events/slug/{slug}` | One event by slug | [source] RS `client.rs:337` |
| `GET /events/{id}/tags` | Tags of an event | [source] RS `client.rs:350` |
| `GET /tags` | List tags | Query: `limit, offset, order, ascending, include_template, is_carousel`. [source] RS `request.rs:36-43` |
| `GET /tags/{id}`, `GET /tags/slug/{slug}` | One tag | [source] RS `client.rs:222,234` |
| `GET /tags/{id}/related-tags`, `/tags/slug/{slug}/related-tags` | Tag relations `{id, tagID, relatedTagID, rank}` | Query: `omit_empty`, `status=active|closed|all`. [source] RS `client.rs:248-267`, `request.rs:68-85`, `response.rs:113-123` |
| `GET /tags/{id}/related-tags/tags`, `/tags/slug/{slug}/related-tags/tags` | Tag objects related to a tag | [source] RS `client.rs:279-299` |
| `GET /series`, `GET /series/{id}` | Recurring-market series | Query: `limit, offset, order, ascending, slug[], categories_ids[], categories_labels[], closed, include_chat, recurrence`. [source] RS `request.rs:239-256` |
| `GET /public-search` | Text search over events, tags and profiles | §4. [source] RS `client.rs:495`; PA `gamma_client.py:43-102` |
| `GET /market-clarifications` | **Official clarification/bulletin-board notes**, including placeholder naming and rule updates | Query: `market_id, event_id, question_id, state, show_in_frontend, tx_hash, order, ascending, limit, offset`. Page size ≤100. [source] TSC `WA()`; schema TSB `gamma/index.d.ts:6199-6223` |
| `GET /teams`, `GET /sports`, `GET /sports/market-types` | Sports metadata | [source] RS `client.rs:173-200` |
| `GET /comments`, `/comments/{id}`, `/comments/user_address/{addr}` | Comments | [source] RS `client.rs:439-470` |
| `GET /public-profile?address=` | Profile | [source] RS `client.rs:483` |
| `GET /status` | Health check | [source] RS `client.rs:143-146` |

### 2.1 Query-string encoding (important)
- Parameter names are **snake_case** (`tag_id`, `liquidity_num_min`, `end_date_min`, `clob_token_ids`, `condition_ids`, ...). [source] RS request structs have no `rename_all`, so field names serialize as-is (`request.rs:89-206`). TSC passes params through `I()` = `{format:"snake_case"}` and converts camelCase to snake_case (`Dn()`).
- **Gamma array params are repeated keys**, e.g. `?id=1&id=2&clob_token_ids=A&clob_token_ids=B`. [source] RS uses `serde_html_form` (`src/lib.rs:204-233`); RS test `tests/gamma.rs:562-563`; TSC `C()`/`Ou()` appends each element separately.
- **Data API v2 arrays are comma-joined**, e.g. `condition=0xA,0xB`. [source] TSC `z()` joins arrays with `","`.
- Booleans are sent as `true`/`false`.
- **Dates:** official clients send ISO-8601 date-times (`IsoDateTimeStringSchema` in TSC; `DateTime<Utc>` in RS `request.rs:122-125`). PA sends Unix-seconds integers (`gamma_client.py:164-171`). Use ISO-8601, because that is what both official SDKs send.

---

## 3. Pagination

### 3.1 Keyset (current)
- Request: `limit=<n>` and, on later pages, `after_cursor=<next_cursor from previous response>`. **`offset` is rejected.** [web] https://docs.polymarket.com/api-reference/markets/list-markets-keyset-pagination ; [source] TSC `sP()` maps `cursor→"after_cursor"`, `pageSize→"limit"`, `ids→"id"`; `my()` (events) also maps `excludeTagIds→exclude_tag_id`, `gameIds→game_id`, `seriesIds→series_id`, `tagIds→tag_id`.
- Response: `next_cursor` is present only when the page is full (count == effective limit). It is omitted on the last page. [web] same URL.
- **Max `limit` on `/markets/keyset` = 100** [web] https://docs.polymarket.com/changelog. For `/events/keyset` the max is unconfirmed (a third party says 500).
- **Re-send every filter on every page.** The TS client re-encodes the filters into each request (`py(c,i)`, `Xr(nextCursor,i)` in TSC `VO()`).
- Known issue: a GitHub report (Polymarket/agents#227, Apr 2026) says the cursor is "ignored" and page 2 repeats page 1. That report used `cursor=` rather than `after_cursor=`. **Add a guard:** stop and alert if a cursor repeats or a page's ids are all already seen. [web] https://github.com/Polymarket/agents/issues/227 ; the TSC iterator itself throws `UnexpectedResponseError` if a cursor repeats (TSC `types-K_Nq0TOo.d.ts:564-596`).

### 3.2 Legacy offset (deprecated)
- `limit` + `offset`. The max limit is 500 per RS (`client.rs:56 const MAX_LIMIT: i32 = 500`). Stop when a page returns fewer than `limit` items (`client.rs:571-588`). Ordering can change between pages while you paginate, so rows can be skipped or duplicated. [derived]

### 3.3 Filters (keyset). Names are wire names; the source is the TSC schemas `types-K_Nq0TOo.d.ts:9023-9071` (events) and `:9562-9601` (markets).

**`/markets/keyset`:** `closed` (true | false | `any`; **`any` is only allowed together with an identifier filter** such as `id`, `slug`, `clob_token_ids`, `position_ids`, `condition_ids` or `question_ids` [source] TSC `.refine(... "closed: 'any' requires at least one identifier filter")`), `clob_token_ids[]`, `condition_ids[]`, `position_ids[]`, `question_ids[]`, `request_ids[]` (≤100), `onchain_event_ids[]` (≤100), `id[]`, `slug[]`, `tag_id`, `related_tags`, `tag_match=any|all`, `include_tag`, `liquidity_num_min/max`, `volume_num_min/max`, `start_date_min/max`, `end_date_min/max`, `uma_resolution_status`, `resolution_status=inactive|active|resolved`, `version=v1|v2`, `rfq_enabled`, `rewards_min_size`, `sports_market_types[]`, `game_id`, `cyom`, `decimalized`, `order` (comma-separated field names, e.g. `volume_num,liquidity_num`), `ascending` (only applies when `order` is set), `locale`, `limit`, `after_cursor`.
- **The docs say `closed` defaults to `false` on market listing**, so an unfiltered call returns only unclosed markets. [web] https://docs.polymarket.com/api-reference/markets/list-markets.md

**`/events/keyset`:** `closed` (**the TS client defaults it to `false`**: `ny=z.object({... closed:tt.default(false) ...})`), `tag_id[]`, `tag_slug`, `tag_match`, `exclude_tag_id[]`, `related_tags`, `id[]`, `slug[]`, `series_id[]`, `game_id[]`, `parent_event_id`, `include_children`, `live`, `ended`, `featured`, `featured_order`, `cyom`, `recurrence=daily|weekly|monthly`, `liquidity_min/max`, `volume_min/max` (note: **not** `_num_` for events), `start_date_min/max`, `end_date_min/max`, `start_time_min/max`, `event_date`, `event_week`, `title_search`, `include_best_lines`, `include_chat`, `include_template`, `partner_slug`, `version`, `order`, `ascending`, `locale`, `limit`, `after_cursor`.
- `archived` is a legacy filter on `/events` and `/markets` [source] RS `request.rs:111`; PA `gamma_client.py:144-149`. It does not appear in the TSC keyset schemas.

**Recommended discovery query for the arbitrage bot** [derived]: `GET /events/keyset?closed=false&limit=<max>` paged to completion, about once per day plus incrementally (e.g. `order=start_date` or `start_date_min=<last run>`). Keep events where any market has `enableOrderBook && acceptingOrders`. Re-fetch single events (`/events/{id}`) before activating a correlation.

---

## 4. `/public-search`

Query: `q` (required), `cache`, `events_status` (`active`|`resolved`), `limit_per_type` (max 50 per PA comment), `page`, `events_tag[]`, `keep_closed_markets`, `sort` (`volume`, `volume_24hr`, `liquidity`, `start_date`, `end_date`, `competitive`), `ascending`, `search_tags`, `search_profiles`, `recurrence`, `exclude_tag_id[]`, `optimized`. [source] RS `request.rs:314-334`; PA `gamma_client.py:43-102`.
Response: `{events:[Event...], tags:[{id,label,slug,event_count}], profiles:[...], pagination:{hasMore,totalResults}}`. [source] RS `response.rs:695-746`; PA `gamma_types.py:683-694`. Search matches titles; per a third party it does not search descriptions. Rate limit is 350 req/10s (§9).

---

## 5. Market object (Gamma)

The wire format is camelCase JSON. **Several fields are JSON-encoded strings and must be parsed a second time.** Sources: [source] TSB `gamma/index.d.ts:247-475` (GammaMarketSchema, authoritative list); RS `src/gamma/types/response.rs:344-518`; PA `types/gamma_types.py:51-227`; [fixture] NT `test_data/gamma_market.json`, `gamma_event.json`, `gamma_market_sports_market_money_line.json`.

### 5.1 Identity
| Field | Type on wire | Meaning |
|---|---|---|
| `id` | string (numeric) | Gamma market id, e.g. `"559657"`. Not on-chain. |
| `conditionId` | hex string; can be `""` for un-deployed markets | CTF condition id (bytes32). Key for the CLOB `GET /markets/{conditionId}` and the Data API `condition`. RS treats `""` as None (`response.rs:347-349`); PA allows `""` only when inactive (`gamma_types.py:229-248`). |
| `questionID` | hex string (note the capital **ID**) | For **neg-risk** markets: NegRiskAdapter questionId = `negRiskMarketID + questionIndex` (low byte). For standard markets: UMA adapter questionID. [fixture] market `559657` has `negRiskMarketID=0x2c3d…4700` and `questionID=0x2c3d…4705` (index 5). [source] NR `src/libraries/NegRiskIdLib.sol:6-8,33-36` |
| `negRiskRequestID` | hex string or `""` | For neg-risk markets: the **oracle (UMA) request id** passed to `NegRiskOperator.prepareQuestion(_marketId,_data,_requestId)`. `""` on non-neg-risk markets [fixture]. [source] NR `src/NegRiskOperator.sol:110-128` |
| `negRiskMarketID` | hex string | Neg-risk "market" id shared by every market in the neg-risk event (also on the event). Low byte is `00`. [source] NR `NegRiskIdLib.sol:18-20` |
| `slug`, `question`, `groupItemTitle` | strings | `groupItemTitle` is the short outcome label inside an event (candidate name, e.g. `"Gretchen Whitmer"`; for sports e.g. `"Match Winner"`). |
| `groupItemThreshold` | string (decimal) | Display ordering inside the group. In the fixture it equalled the neg-risk question index (`"5"`↔`…05`, `"7"`↔`…07`), but **do not rely on that**; derive the index from `questionID`. [fixture] |
| `version` | `"v1"`/`"v2"` or absent | Protocol version (§0.1). [source] TSB `:249` |
| `positionIds` | JSON-string or array of decimal strings | V2 trading ids, in the same order as `outcomes`. [source] TSB `:337`; TSC normalize `Ce()` |
| `onchainEventId`, `requestId`, `resolutionStatus` | V2 resolution fields | `onchainEventId` = "parent v2 on-chain event ID, shared by markets in a neg-risk event". `requestId` = oracle request id. `resolutionStatus` ∈ `inactive|active|resolved`. [source] TSB `gamma/index.d.ts:117-121,187-198` |

### 5.2 Outcomes, prices, tokens
| Field | Wire type | Meaning |
|---|---|---|
| `outcomes` | **JSON string**, e.g. `"[\"Yes\", \"No\"]"` or `"[\"FaZe\", \"illwill\"]"` | Outcome labels. [fixture]; [source] RS `response.rs:369-370` (`JsonString`) |
| `outcomePrices` | **JSON string of decimal strings**, e.g. `"[\"0.505\", \"0.495\"]"` | Display prices (roughly mid/last). **Not executable.** Resolved markets show `["1","0"]`. [fixture]; [web] https://oddspapi.io/blog/?p=2833 |
| `clobTokenIds` | **JSON string of decimal uint256 strings** | v1 CLOB token ids, index-aligned with `outcomes`. [source] RS `response.rs:421-422`; agents `agents/polymarket/gamma.py:30-37` ("returned as stringified lists") |
| `shortOutcomes` | string | Short labels (sports). |
| `bestBid`, `bestAsk`, `spread`, `lastTradePrice` | number | **Cached** top-of-book for the **first outcome (index 0)** [prior: index-0 attribution; values match index-0 in fixture]. Never use these for execution decisions; use the CLOB book or WS. |
| `oneHourPriceChange` … `oneYearPriceChange` | number | Price deltas. |

### 5.3 State and trading parameters
| Field | Meaning / caveat |
|---|---|
| `active` | **Not a tradability flag.** The resolved, `closed:true` sports market in the fixture still has `active:true`. [fixture] Third-party reports say placeholder legs of augmented events are `active:false` [web] https://github.com/tejaspandya9598/prediction-markets |
| `closed` | Market closed to trading / resolved. |
| `archived` | Archived (hidden). |
| `enableOrderBook` | Market is on the CLOB. |
| `acceptingOrders` | CLOB currently accepts orders. `false` in the closed fixture. |
| `acceptingOrdersTimestamp`, `closedTime` | Timestamps. **Formats vary**: market `closedTime` was `"2026-04-05 19:37:33+00"` (not ISO "T"), while event `closedTime` was ISO. [fixture] Parse leniently. |
| `orderPriceMinTickSize` | number ∈ {0.1, 0.01, 0.005, 0.0025, 0.001, 0.0001} (TSB literal union at `:303`). It **can change** while a market is live (the CLOB WS sends `tick_size_change`), so re-read it from the CLOB before quoting. |
| `orderMinSize` | Minimum order size in shares (e.g. 5). [fixture] |
| `secondsDelay` (deprecated) / `takerDelayMs` | Taker matching delay (sports often 3 s). [source] TSB `gamma/index.d.ts:176-186`; [fixture] `secondsDelay:3` |
| `negRisk` | Market belongs to a neg-risk (mutually exclusive) set and trades on the NegRisk exchange. |
| `negRiskOther` | **This market is the catch-all "Other" outcome of an augmented neg-risk event.** [source] RS `response.rs:483`; [web] third-party observation that each augmented event has exactly one `negRiskOther` market |
| `startDate`, `endDate`, `endDateIso`, `startDateIso`, `eventStartTime`, `gameStartTime`, `umaEndDate` | `endDate` is the *expected* end, **not** a guaranteed resolution time. |
| `rfqEnabled`, `comboStatus` | RFQ / combo eligibility. |
| `restricted` | Geo-restricted market flag (`true` on most markets in the fixtures). |

### 5.4 Resolution
| Field | Meaning |
|---|---|
| `description` | **Full resolution rules text.** The legally relevant text for the logic-verification step. Rules can be updated later (§8.4). |
| `resolutionSource` | URL/name of the source (can be `""`; sometimes differs between market and event: market `hltv.org` vs event `kick.com/rlgcs` in the fixture). |
| `umaResolutionStatus` | One of `requested, proposed, disputed, resolved, settled` (or null). [source] TSB `gamma/index.d.ts:109-116` |
| `umaResolutionStatuses` | **JSON string** history array, e.g. `"[]"` or `"[\"proposed\"]"`. It can lag `umaResolutionStatus` (fixture: status `resolved`, history `["proposed"]`). |
| `resolvedBy` | Resolver/adapter address. |
| `umaBond`, `umaReward`, `customLiveness` | UMA parameters (strings/ints). |
| `automaticallyResolved` | Resolved by automation (e.g. sports feeds). |

### 5.5 Fees
| Field | Meaning |
|---|---|
| `feesEnabled` | bool. `false` on the 2028 nomination markets, `true` on crypto and sports markets. [fixture] |
| `feeType` | e.g. `"crypto_fees"`, `"sports_fees_v2"`. [fixture] |
| `feeSchedule` | `{exponent:int, rate:decimal, takerOnly:bool, rebateRate:decimal}`, e.g. `{"exponent":1,"rate":0.03,"rebateRate":0.25,"takerOnly":true}`. [fixture]; [source] TSB `gamma/index.d.ts:20-25` |
| `makerBaseFee`, `takerBaseFee` | Legacy ints (seen as `1000` on fee-enabled markets and `null` on others). **Do not compute fees from these.** [fixture] PA types them as `Literal[0,1000]` (`gamma_types.py:149-150`). |
| `makerRebatesFeeShareBps` | e.g. `10000`. [fixture] |
| `fee` | Legacy AMM fee string. |

Fee formula used by a community SDK (not official): `fee_per_share = rate * (p*(1-p))^exponent`, charged to the taker when `takerOnly`. [source] PA `utilities/order_builder/helpers.py:44-47`. CLOB `getClobMarketInfo` exposes the same values as `fd.r`, `fd.e`, `fd.to` (PA `types/clob_types.py:265-270`). **The CLOB market info is the authority at execution time. The Gamma fee fields are for screening only.** [web] https://docs.polymarket.com/market-data/market-details

### 5.6 Volume and liquidity
`volume` (string), `volumeNum` (number), `liquidity` (**string**), `liquidityNum` (number), `liquidityClob`, `volumeClob`, `volume24hr|1wk|1mo|1yr` (+`Clob`/`Amm` variants), `competitive`, `rewardsMinSize`, `rewardsMaxSpread`, `clobRewards[]`, `holdingRewardsEnabled`. [fixture] `"liquidity":"20328.3747"` vs `"liquidityNum":20328.3747`. These are aggregates and are not depth at a price.

### 5.7 Sports fields
Market: `sportsMarketType` (`moneyline`, `map_handicap`, ...), `line` (e.g. -1.5), `gameId`, `gameStartTime`, `teamAID`, `teamBID`. Event: `gameId`, `score` (`"000-000|2-0|Bo3"`), `period`, `elapsed`, `live`, `ended`, `finishedTimestamp`, `eventDate`, `eventWeek`, `startTime`, `seriesSlug`, `homeTeamName`, `awayTeamName`, `spreadsMainLine`, `totalsMainLine`, `bestLines`, `teams`, `eventMetadata` (free-form dict). [fixture]; [source] TSB `gamma/index.d.ts:2107-2126`. Sports `/sports/market-types` lists valid `sportsMarketType` values. **Sports binary markets can resolve 50-50** (cancelled, tie, or more than 7 days late), per the market text: "will resolve to 50-50". [fixture] `gamma_market_sports_market_money_line.json` description. A single sports event contains several **non-exclusive** binary markets (moneyline, handicap, totals). Never treat a sports event as a neg-risk set unless `negRisk` is true.

---

## 6. Event object (Gamma)

Source: [source] TSB `gamma/index.d.ts:2200-2957` (GammaEventSchema), normalized view `:2040-2199`; RS `response.rs:229-337`; PA `gamma_types.py:512-622`; [fixture] NT `gamma_event.json`.

Raw field names: `id, version, ticker, slug, title, subtitle, description, resolutionSource, startDate, creationDate, endDate, image, icon, active, closed, archived, new, featured, restricted, liquidity, volume, openInterest, sortBy, category, subcategory, isTemplate, templateVariables, published_at, createdBy, updatedBy, createdAt, updatedAt, commentsEnabled, competitive, featuredImage, disqusThread, parentEventId, enableOrderBook, liquidityClob, negRisk, negRiskMarketID, negRiskFeeBips, commentCount, subEvents, markets[], series[], categories, collections, tags[], tag_labels, tag_slugs, cyom, closedTime, showAllOutcomes, showMarketImages, automaticallyResolved, enableNegRisk, automaticallyActive, eventDate, startTime, eventWeek, seriesSlug, score, elapsed, period, live, ended, finishedTimestamp, gmpChartMode, eventCreators, negRiskAugmented, countryName, electionType, color, tweetCount, chats, featuredOrder, estimateValue, cantEstimate, estimatedValue, cumulativeMarkets, templates, spreadsMainLine, totalsMainLine, carouselMap, pendingDeployment, deploying, deployingTimestamp, scheduledDeploymentTimestamp, gameStatus, internalUsers, gameId, rescheduledFromGameId, sportsradarMatchId, bestLines, homeTeamName, awayTeamName, turnProviderId, lastHighlight*, eventMetadata, teams, sport, externalPartners`.

Key event-level flags:
- `negRisk` (bool), `enableNegRisk` (bool), `negRiskAugmented` (bool), `negRiskMarketID`, `negRiskFeeBips` (fee on NO→YES conversion, out of 10,000; [source] NR `NegRiskIdLib.sol:13-20`).
- `showAllOutcomes` (UI display flag). It is `true` even on non-neg-risk events [fixture], so it is **not** an exhaustiveness signal.
- `cumulativeMarkets` (bool): markets are cumulative/threshold-style ("by date X", "above X"), so they are **not** mutually exclusive [prior: semantics inferred from name].
- `sortBy` (e.g. `"price"`), `electionType`, `countryName`.
- `markets[]`: the event's markets, as full market objects (same schema as §5).

Fixture example ("Democratic Presidential Nominee 2028", id 30829): `negRisk:true, enableNegRisk:true, negRiskAugmented:true, negRiskMarketID:0x2c3d…4700, showAllOutcomes:true, resolutionSource:""`. [fixture]

---

## 7. Mapping a market to its YES and NO token ids (do this exactly)

1. Parse `outcomes` = `json.loads(m["outcomes"])` if it is a string. Do the same for `clobTokenIds`, `positionIds` and `outcomePrices`. TSB does `typeof e=="string"?JSON.parse(e):e` (`chunk-APE2KT36.js` fn `C`). Be prepared for either form.
2. Require `len(outcomes) == 2` and `len(ids) == 2`; otherwise skip the market. The official normalizer rejects non-binary markets (`f(e)` → `outcomes.length===2`; the keyset list silently drops them).
3. **Choose the id array by `version`:** `"v2"` → `positionIds`; `"v1"` (or legacy absent) → `clobTokenIds`. Reject a missing or unsupported version. Third parties report v1 markets that already carry `positionIds` that are not their trading ids. [web] https://docs.polymarket.com/migrate/polymarket-v2/api-integrations ; https://github.com/cxrey/qdx-r7m/pull/12
4. **Index alignment:** `ids[i]` is the token for `outcomes[i]`. The official SDK maps `yes = {label: outcomes[0], tokenId: clobTokenIds[0], positionId: positionIds[0], price: outcomePrices[0]}` and `no = index 1`. [source] TSB `chunk-APE2KT36.js` function `Ce()`. "yes" here only means index 0. For Yes/No markets index 0 is `"Yes"`, but **match by label, not position**: find `i` where `outcomes[i].lower()=="yes"`, and fail closed if no label matches (TSC docs also say to reject unmatched outcomes). For sports markets (`["FaZe","illwill"]`) there is no Yes/No.
5. **Cross-check before trading (strongly recommended):** CLOB `GET https://clob.polymarket.com/markets/{conditionId}` returns `tokens:[{token_id, outcome, price, winner}]`, which ties each id to its label explicitly. [source] RS `src/clob/types/response.rs:237-243`, `src/clob/client.rs:1021-1030`. Abort if Gamma and CLOB disagree.
6. **Optional on-chain proof for v1 neg-risk markets:** `conditionId == keccak256(abi.encodePacked(NegRiskAdapter, questionID, uint256(2)))` (oracle = adapter) and YES/NO position ids = `NegRiskAdapter.getPositionId(questionID, true/false)`, with index set 1 = YES and 2 = NO, collateral = WrappedCollateral. [source] NR `src/NegRiskAdapter.sol:82-102`. Polygon addresses: NegRiskAdapter `0xd91E80cF2E7be2e162c6513ceD06f1dD0dA35296`, WrappedCollateral `0x3A3BD7bb9528E159577F7C2e685CC81A765002E2` (NR `addresses.json`, v1 contracts only).

---

## 8. Negative-risk and augmented negative-risk events

### 8.1 Mechanics (v1 contracts)
- A neg-risk "market" (`negRiskMarketID`) is a set of binary questions where **exactly one** should resolve YES. NO on question *i* can be converted, for a fee of `negRiskFeeBips`, into YES on all the others plus collateral. [source] NR `README.md:1-12`
- Question ids are `marketId + index`, with index ∈ [0,255] (`uint8`), so there are at most 256 outcomes. [source] NR `NegRiskIdLib.sol:33-36`, `MarketDataManager.sol:74-84`
- **New questions can be appended to an existing neg-risk market at any time** (`_prepareQuestion` just increments `questionCount`). [source] NR `src/modules/MarketDataManager.sol:74-84`. The on-chain count is readable via `NegRiskAdapter.getQuestionCount(negRiskMarketID)` (`MarketDataManager.sol:34`) or the subgraph `NegRiskEvent.questionCount` (`refs/polymarket-subgraph/oi-subgraph/schema.graphql:7-13`).
- The contract enforces **at most one** YES: a second YES reverts (`MarketAlreadyDetermined`, `MarketDataManager.sol:103-106`). It **does not** enforce that at least one question resolves YES. The README only says it "should not be the case that all questions … resolve to No" (NR `README.md:27`). It rejects `[1,1]` (50-50) payouts: `NegRiskOperator.reportPayouts` requires `payout0+payout1==1` (`src/NegRiskOperator.sol:142-151`). Standard (non-neg-risk) binary markets **can** pay 50-50.

### 8.2 Augmented neg risk (official docs)
- Purpose: outcomes can appear after launch (e.g., a new candidate). An augmented event contains **named outcomes** (known), **placeholder outcomes** (reserved slots such as "Person A" that get clarified later via the bulletin board), and an **explicit "Other"** that covers anything not named. [web] https://docs.polymarket.com/developers/neg-risk/overview ; https://docs.polymarket.com/advanced/neg-risk
- **Identification:** the event has `enableNegRisk == true AND negRiskAugmented == true`. Augmentation is configured on the **event**, while `negRisk` is a market-level flag, so fetch the parent event. [web] https://docs.polymarket.com/market-data/market-details
- **"Other" market:** has `negRiskOther == true` [source] RS `response.rs:483`, TSB `:897`. Its definition **shrinks** each time a placeholder is named. The docs advise not trading "Other" directly. If the true outcome is never named, the market resolves to "Other". [web] same URLs
- **Placeholders:** the docs say to ignore them until named or resolved, and the UI does not display unnamed outcomes. A third party reports they appear in Gamma as `active:false` with zero volume/liquidity and a default 0.5 price, with titles like "Team A/B/C". [web] https://github.com/tejaspandya9598/prediction-markets ; https://github.com/Team-Win-and-Make-Monney/polymarket-arb-scanner/pull/170 (third-party; unverified)
- **Renames come through `GET /market-clarifications`**: rows have `{id, marketId, eventId, questionId, content, state: pending|queued|success|failed|cancelled, clearBook, showInFrontend, negRiskRequestId, adapterAddress, txHash, createdAt, queuedAt, scheduledFor, txTimestamp}`. A clarification can also **clear the book** (`clearBook`) and update the rules. [source] TSB `gamma/index.d.ts:6199-6223`; TSC `WA()`.
- Augmented neg risk also exists in V2 markets ("Atomic" vs "Incremental" neg-risk market types). The exact mapping is undocumented. [web] https://docs.polymarket.com/developers/neg-risk/overview ; https://www.kucoin.com/blog/polymarket-launches-protocol-v2-with-new-markets-moving-over-on-november-2

### 8.3 Why a YES-basket "sum < 1" is NOT an arbitrage on augmented events [derived]
- The guaranteed payoff of buying 1 YES on every leg requires that the legs you hold are **exhaustive**. In an augmented event the tradable legs (named + Other) are not: if placeholder "Person A" is later named X and X wins, X's own market resolves YES, so every named leg and "Other" resolve NO and the basket pays **$0**.
- New placeholders/questions can be appended on-chain at any time (§8.1), so even a basket that covers all current markets can become non-exhaustive.
- Placeholders usually have no order book or are inactive, so you cannot complete the basket.
- "Other" changes meaning under you, and clarifications can clear books and change rules.
- **Safe variant:** a **NO-basket** on k legs only needs mutual exclusivity (at most one YES, which the contract enforces). Its payoff is ≥ k−1 in every state, and k if nothing named wins. So `Σ NO_ask_i + fees < k−1` is riskless with respect to exhaustiveness (it still carries resolution/oracle risk). Combined with the "Other" leg it is still safe. Prefer NO-baskets, or conversions via the NegRiskAdapter, on augmented events.

### 8.4 How to decide whether a neg-risk outcome list is exhaustive (checklist) [derived unless noted]
Require **all** of:
1. Every market has `negRisk == true` and the same `negRiskMarketID` as the event.
2. Event `negRiskAugmented != true`. If it is true, treat the set as **non-exhaustive** for YES-baskets, full stop.
3. No market in the event has `negRiskOther == true` (if one does, the event is augmented-style).
4. Count of Gamma markets with this `negRiskMarketID`, **including closed/inactive ones** (query `/markets/keyset?question_ids=...` or `/events/{id}`), equals on-chain `getQuestionCount(negRiskMarketID)`. Question indices from `questionID` low byte cover `0..n-1` with no gaps.
5. Every market has `enableOrderBook && acceptingOrders && !closed`, and for YES-baskets every leg has asks.
6. Rule text (`description` of the event and of each market) states that exactly one outcome resolves YES and covers ties, cancellation and "none of the above". An LLM/human check is mandatory: e.g., "no nominee by date X" may make all legs NO.
7. Re-check `/market-clarifications?event_id=` and `/v2/resolutions?event_id=` (`question_rules_updated`) right before trading.
8. Re-run checks 1-7 whenever the event's `updatedAt` changes (poll), because markets can be added.

### 8.5 Cross-event correlations (e.g. "Will a Republican win?" vs a candidate event)
These are **separate conditions with separate resolution sources and timing**. Gamma provides no machine link between them; your LLM step must establish the logic from `description` text. Check for divergent edge cases: different `resolutionSource`, different `endDate`, "party affiliation at time of …" clauses, 50-50 fallbacks on non-neg-risk markets, and early-resolution clauses. [derived]

---

## 9. Rate limits (Cloudflare; sliding windows; excess traffic is **throttled/queued rather than immediately rejected**)
From [web] https://docs.polymarket.com/api-reference/rate-limits (a cached copy of the page, about 150 days old at the time of research; it already listed Data v2):

| API | Endpoint | Limit |
|---|---|---|
| Gamma | general | 4,000 req / 10 s |
| Gamma | `/events` | 500 / 10 s |
| Gamma | `/markets` | 300 / 10 s (some copies omit this row) |
| Gamma | `/public-search` | 350 / 10 s |
| Gamma | `/tags` | 200 / 10 s |
| Gamma | `/comments` | 200 / 10 s |
| Data v1 (retired) | general 1,000; `/trades` 200; `/positions` 150; `/closed-positions` 150 | per 10 s |
| Data v2 | general 800; `/v2/trades` 300; `/v2/positions` 200; `/v2/activity` 200 | per 10 s |

Limits for `/markets/keyset` and `/events/keyset` were not listed. Assume they share the `/markets` and `/events` buckets [derived]. Because limiting is by throttling, **latency rather than HTTP 429 is the symptom**, so build client-side token buckets well under these numbers, and never use Gamma for the per-second price loop (Gamma prices are cached; use the CLOB WS/REST). [derived]

---

## 10. Data API v2 (`https://data-api.polymarket.com/v2/...`)

General rules [source] TSB `data/index.d.ts`, TSC `chunk-XXQYUNFJ.js`; [web] https://docs.polymarket.com/migrate/data-api-v1-to-v2:
- Response envelope: `{"data":[...], "pagination":{"limit":n,"offset":n,"has_more":bool,"next_cursor":string|null}}` (TSB `data/index.d.ts:1361,1480-1485`). Follow `next_cursor` via `cursor=` until it is null. **No `offset` param**: sending `offset` or v1-only params (`market`, `redeemable`) returns HTTP 400 [web]. `limit` only applies to the first page; after that the cursor's page size wins [web].
- **Re-send the same `user`/`condition` filters on every page.** Contradicting them returns 400 [web].
- Field names are **snake_case**. **`timestamp` is epoch milliseconds** in v2 (`TradeSchema.timestamp: EpochMilliseconds`, TSB `data/index.d.ts:2837-2845`); v1 used seconds (RS `response.rs` `Trade.timestamp: i64`, fixture `1710000000`).
- Market selector param is `condition` (aliases `condition_id`, `conditionId`), comma-joined, **max 20 ids**. Event selector is `event_id` [web] / TSC.

| Endpoint | Params (wire) | Notes |
|---|---|---|
| `GET /v2/positions` | `user`, `condition_id` (≤20), `event_id` (requires `user`), `status` ∈ `OPEN, REDEEMABLE, REDEEMABLE_LOST, MERGEABLE, CLOSED`, `title` (≤200 chars), `filter_type`, `filter_amount`, `include_archived` (not with CLOSED), `sort_by`, `sort_direction`, `start`, `end`, `limit` (≤1000, default 100), `cursor` | Requires `user` or exactly one `condition_id`. Row: `proxy_wallet, token_id, condition_id, current_size, avg_price, entry_cost_usdc, entry_fees_usdc, total_cost_usdc, current_price, current_value, total_size, realized_pnl, unrealized_pnl, total_pnl, percent_pnl, percent_realized_pnl, status (OPEN/REDEEMABLE/CLOSED), redeemable, mergeable, negative_risk, archived, title, slug, icon, event_id, event_slug, outcome, outcome_index, opposite_outcome, opposite_token_id, end_date, last_event_at, first_entry_at, name, profile_image, verified`. [source] TSC `WT`/`DM()`; TSB `data/index.d.ts:59-80,187-240`. Old `/closed-positions` maps to `status=CLOSED` [web]. A row reports only OPEN/REDEEMABLE/CLOSED; REDEEMABLE_LOST and MERGEABLE exist only as filters. |
| `GET /v2/trades` | `user`, `condition_id` (≤20) or `event_id`, `taker_only` (server default true), `filter_type` (CASH/TOKENS), `filter_amount`, `side`, `start`, `end`, `limit` (≤1000), `cursor` | Row: `proxy_wallet, side, token_id, condition_id, size, price, timestamp (ms), title, slug, icon, event_slug, outcome, outcome_index, name, pseudonym, bio, profile_image(_optimized), transaction_hash`. [source] TSC `pl`/`Xb()`; TSB `data/index.d.ts:2837-2899` |
| `GET /v2/activity` | `user` (required), `condition_id`/`event_id`, `type` (comma list: `TRADE, SPLIT, MERGE, REDEEM, REWARD, CONVERSION, MIGRATION, MAKER_REBATE, REFERRAL_REWARD, YIELD, DEPOSIT, WITHDRAWAL, TAKER_REBATE, TIP`), `side`, `sort_direction`, `start`, `end`, `exclude_deposits_withdrawals`, `limit`, `cursor` | [source] TSC `cl`/`rI()` (sends `exclude_deposits_withdrawals=false`); TSB `data/index.d.ts:6-22` |
| `GET /v2/holders` | `condition` (≤20, comma), `limit` (≤1000; ≤100 with `include_pnl`), `cursor`, `include_pnl` (requires exactly 1 condition), `min_balance` | `data: [{token_id, holders:[{proxy_wallet, token_id, amount, outcome_index, display_username_public, verified, name, pseudonym, bio, profile_image, avg_price?, entry_cost_usdc?, current_price?, current_value?, realized_pnl?, unrealized_pnl?, total_pnl?}]}]`. [source] TSC `Yy`/`dk()`; TSB `data/index.d.ts:3413-3450` |
| `GET /v2/resolutions` | exactly one of `question_id`, `condition` (≤20), `event_id` (≤20) | **Resolution lifecycle**: `status` ∈ `initialized, posed, proposed, challenged, reproposed, disputed, active, arbitration, resolved`; `extended_review`, `expected_settlement_time`, `was_disputed`, **`new_version_q` (= question rules updated)**, `proposed_price`, `reproposed_price`, `price`, `payouts:[p0,p1]`, `resolved_at`, `transaction_hash`, ... [source] TSC `uy`/`eA()`; TSB `data/index.d.ts:4479-4610`. Useful as a pre-trade guard and for exits. |
| `GET /v2/oi` | `condition` (≤20) | Open interest. [source] TSC `fk()` |
| `GET /v2/live-volume` | `event_id[]` | [source] TSC `tA()` |
| `GET /v2/value`, `/v2/user-stats`, `/v2/user-pnl`, `/v2/user-volume`, `/v2/leaderboard`, `/v2/biggest-winners`, `/v2/prices-history`, `/v2/tokens`, `/v2/positions/combos`, `/v2/activity/combos`, `/v2/approvals`, `/v2/builders/*` | see TSC | `prices-history`: `token_id`, `interval` or `start`/`end` (span ≤15 days), `bucket_seconds` 60-86400, `limit` ≤10,000. [source] TSC `lk()` |

The v1 shapes (camelCase, offset ≤10,000; for reference only) are in RS `src/data/types/request.rs` and `response.rs`, and in PA `clients/data_client.py`.

---

## 11. Practical recipes [derived]

**Daily catalog sync**
```
cursor=None
loop:
  GET /events/keyset?closed=false&limit=100[&after_cursor=cursor]
  for ev in resp["events"]: upsert(ev); for m in ev["markets"]: upsert(m)
  cursor = resp.get("next_cursor"); if not cursor or cursor in seen: break
```
Store `version`, `conditionId`, `questionID`, `negRiskMarketID`, `negRiskRequestID`, the parsed `outcomes`/`clobTokenIds`/`positionIds`, `negRisk`, `negRiskOther`, the event's `enableNegRisk`/`negRiskAugmented`/`cumulativeMarkets`, `description`, `resolutionSource`, `endDate`, `orderPriceMinTickSize`, `orderMinSize`, `feesEnabled`/`feeSchedule`, `acceptingOrders`, `enableOrderBook`, `closed`, `umaResolutionStatus`, `updatedAt`.

**Tradability gate per leg:** `closed==false && enableOrderBook && acceptingOrders && umaResolutionStatus in (None,) && (resolutionStatus in (None,"active"))`, version supported, ids parsed, and CLOB token/label cross-check passed. **Do not use `active`.**

**Before execution:** refresh from the CLOB (book, tick size, fee info), not Gamma.

---

## 12. Gotchas summary
- `clobTokenIds`, `outcomes`, `outcomePrices`, `umaResolutionStatuses` (and `positionIds` sometimes) are **JSON strings**.
- `liquidity`/`volume` are strings; the `*Num` variants are numbers.
- `questionID` and `negRiskMarketID`/`negRiskRequestID` use capital "ID"; `conditionId` uses "Id".
- `conditionId`/`negRiskRequestID` can be `""`.
- `active:true` can coexist with `closed:true`.
- Gamma `bestBid/bestAsk/outcomePrices` are cached and index-0-centric.
- Gamma arrays use repeated query keys; Data v2 arrays use commas.
- Data v2 timestamps are milliseconds.
- `/markets/keyset` max limit is 100; `closed` defaults to false; `closed=any` needs an id filter.
- Sports and other non-neg-risk binaries may pay 50-50.
- Augmented events are non-exhaustive for YES-baskets.


## Critical claims

- **[claim 1]** (high) For Protocol V2 markets (Gamma market field version == "v2"), the tradable outcome ids are in `positionIds`, not `clobTokenIds`. Newly created markets move to V2 starting 2026-11-02. Code that blindly reads clobTokenIds will trade the wrong instrument or none at all. Missing or unsupported versions must be rejected.
- **[claim 2]** (high) `outcomes`, `outcomePrices` and `clobTokenIds` arrive as JSON-encoded strings (e.g. "[\"Yes\", \"No\"]") and must be json-decoded. Element i of the id array is the token for outcomes[i]. The official SDK treats index 0 as 'yes' and index 1 as 'no'. Implementers should match by label ('Yes'/'No') and fail closed, then cross-check against CLOB GET /markets/{conditionId} tokens[{token_id,outcome}].
- **[claim 3]** (high) An augmented neg-risk event is identified by event-level enableNegRisk == true AND negRiskAugmented == true. It contains named outcomes, placeholder outcomes (named later via clarifications) and an explicit 'Other' market (market flag negRiskOther == true) whose coverage shrinks as placeholders are named. A YES-basket across its tradable legs is NOT exhaustive and can pay $0 if a placeholder is later named and wins.
- **[claim 4]** (high) Neg-risk contracts allow new questions (outcomes) to be appended to an existing negRiskMarketID at any time (up to 256 total). They enforce at most one YES but do NOT enforce that at least one question resolves YES. So exhaustiveness can never be assumed from contracts alone. A NO-basket (payoff >= k-1 for k legs) only needs mutual exclusivity and is the robust structure.
- **[claim 5]** (high) The Gamma `active` flag is not a tradability signal. A closed, resolved market still reported active:true. Gate trading on closed==false && enableOrderBook && acceptingOrders (plus unresolved UMA/V2 resolution status) and refresh from the CLOB before executing.
- **[claim 6]** (high) Gamma listing should use keyset endpoints: GET /markets/keyset returns {markets:[...], next_cursor?} and GET /events/keyset returns {events:[...], next_cursor?}. Pass next_cursor back as `after_cursor`; `offset` is rejected; max limit for /markets/keyset is 100. The offset-based /markets and /events were announced deprecated as of 2026-05-01.
- **[claim 7]** (medium) Listing defaults hide closed items: `closed` defaults to false on market listing per the docs, and the official TS client defaults events `closed=false`. `closed=any` on /markets/keyset is only valid together with an identifier filter (id, slug, clob_token_ids, position_ids, condition_ids, question_ids). Exhaustiveness checks that must see all legs, including closed or inactive ones, need explicit filters.
- **[claim 8]** (high) Data API v1 (unprefixed /positions, /trades, /activity, /holders...) was retired 2026-10-24. Use /v2/* with snake_case fields, a {data, pagination{limit,offset,has_more,next_cursor}} envelope, cursor pagination (`cursor=`; offset/market params return 400), market selector `condition` (or condition_id) with at most 20 comma-joined ids, and timestamps in epoch milliseconds.
- **[claim 9]** (high) In neg-risk markets, questionID = negRiskMarketID + questionIndex (the last byte is the index), and negRiskRequestID is the oracle (UMA) request id. conditionId = keccak(NegRiskAdapter, questionID, 2), and YES/NO positions use index sets 1/2 over WrappedCollateral. This allows on-chain verification of Gamma metadata and of the outcome count via getQuestionCount(negRiskMarketID).
- **[claim 10]** (medium) Gamma price fields (outcomePrices, bestBid, bestAsk, spread, lastTradePrice) are cached display values (index-0 centric) and must not drive execution. Fee screening should use feesEnabled plus feeSchedule {exponent, rate, takerOnly, rebateRate}, not makerBaseFee/takerBaseFee (legacy 1000). Final fee values must come from CLOB market info.
- **[claim 11]** (high) Standard (non-neg-risk) binary markets, notably sports, can resolve 50-50 (each token pays 0.50), while the neg-risk adapter rejects [1,1] payouts. Correlation logic must model a 50-50 state for every non-neg-risk leg. A sports 'event' contains multiple non-exclusive markets (moneyline, handicap) and is not a neg-risk set.
- **[claim 12]** (high) Market rules and outcome definitions change after listing. Placeholder naming and rule clarifications are published at GET gamma /market-clarifications (state pending|queued|success|failed|cancelled, clearBook flag, content). Data API /v2/resolutions exposes new_version_q (question rules updated), status (proposed/disputed/...), and payouts. Both should be checked before activating or executing a correlation.
- **[claim 13]** (medium) Gamma query params are snake_case and array filters are repeated keys (id=1&id=2, clob_token_ids=A&clob_token_ids=B). Data v2 array params are comma-joined. Rate limits are Cloudflare sliding windows that throttle (delay) rather than reject: Gamma general 4000/10s, /events 500/10s, /markets 300/10s, /public-search 350/10s, /tags 200/10s; Data v2 general 800/10s, /v2/trades 300, /v2/positions 200, /v2/activity 200.

## Independent verification

- [claim 1] **confirmed**
- [claim 2] **confirmed**
- [claim 3] **confirmed**
- [claim 4] **refuted**: V1 (legacy NegRiskAdapter, negRiskMarketID): questions can be appended at any time, even after determination, up to 255 in total (uint8 count; the 256th prepare reverts on checked overflow). At most one YES is enforced; at least one YES is not. V2 (version 'v2', onchainEventId): arity is fixed and encoded in the event/position ID, nothing can be appended, and a synthetic Other condition (index = arity) becomes YES when all real conditions resolve NO. That makes the full set {real conditions + synthetic Other} exhaustive on-chain, but a YES-basket over the real conditions alone is not. The NO-basket conclusion (payoff >= k-1 given mutual exclusivity) holds for both versions.
- [claim 5] **confirmed**
- [claim 6] **confirmed**
- [claim 7] **confirmed**
- [claim 8] **refuted**: Data API v2 trade/activity 'timestamp' values are epoch SECONDS on the wire. The TS SDK converts them to ms and the Python SDK parses them as seconds. Treating them as ms would put every trade in 1970. The v2 envelope, cursor, snake_case and the condition/condition_id (<=20, comma-joined) parts are confirmed. The exact v1 retirement date of 2026-10-24 is unverified. Settle it with GET https://data-api.polymarket.com/trades?limit=1 (expect 404/410 if retired) and by reading the live docs changelog.
- [claim 9] **confirmed**
- [claim 10] **confirmed**
- [claim 11] **confirmed**
- [claim 12] **confirmed**
- [claim 13] **uncertain**: The parameter-encoding part is correct. The Gamma figures are confirmed, and there is also a combined 900/10s limit across /markets and /events listing. The Data API figures are unverified: the docs I could find say general 1000/10s, /trades 200, /positions 150, /closed-positions 150, not 800/300/200/200 for /v2. Clients must also handle HTTP 429 with Retry-After. Settle this by reading the live docs.polymarket.com/api-reference/rate-limits page and by observing response headers under load.

### Additional findings from the verifier

1. V2 neg-risk is structurally different from V1. This matters a lot now that new markets are V2 (refs/polymarket-v2-external docs/modules.md:28-54, docs/position-ids.md:8-25, docs/oracle.md:79-88,166,184-188):
- A V2 position ID is a packed uint256: [moduleId(8) | baseHash(128) | arity(16) | reserved(64) | resolutionChain(16) | conditionIndex(16) | outcomeIndex(8)]. moduleId 1 = Binary, 2 = NegRisk, 3 = Combinatorial.
- The eventId is the conditionId with conditionIndex = 0. The arity (number of real outcomes) can be decoded straight from any leg's positionId, so the outcome count can be checked without trusting Gamma.
- A synthetic 'Other' sits at index arity and becomes YES when all real conditions resolve NO. horizontalSplit/horizontalMerge cover the real conditions plus the synthetic Other. convert() turns 1 NO(i) into YES for all j != i, including Other.
- Two oracle types exist. Incremental NegRisk: each condition has its own request, requestId == conditionId. Atomic NegRisk: one event-level request, requestId == eventId, result = winning index. That matches Gamma's market.requestId ('a condition ID or the parent event ID') and onchainEventId (py-sdk models/gamma/market.py:288-296). It answers the researcher's open question about the V2 equivalents of negRiskMarketID/questionID: onchainEventId and requestId. Whether the synthetic Other has a CLOB book, and how Gamma represents it, is still unknown.
- A V2 asset ID can be told apart from a V1 CTF token ID without the version field: the 64 reserved bits (bits 40..103) are zero (py-sdk _internal/protocol.py:11,23-28 is_v2_position_id). Use this as a cross-check against Gamma 'version'. Fixtures show version:null and positionIds:null on legacy markets, so 'reject missing version' may reject every legacy v1 market unless Gamma has since backfilled version. Check this live.

2. V2 binary markets can resolve to any fractional payout up to RESULT_DENOMINATOR (1e6), not just 0/0.5/1 (oracle.md:184). Payoff models for V2 binary legs need a continuous payout range or rule-based bounds, not only {1, 0, 0.5}. Data /v2/resolutions returns payouts in 1e6 units (py-sdk resolutions.py:101-112 divides by 1_000_000).

3. Outcome labels are often not Yes/No, e.g. ['FaZe','illwill'] in sports money lines and ['Up','Down'] in crypto. A matcher that only accepts 'Yes'/'No' labels will fail closed on these. For neg-risk Yes/No legs, map by index but verify the label and the CLOB tokens[].outcome.

4. The official py-sdk normalized Market model does not include market-level negRiskOther or negRiskMarketID (grep finds them only on Event: event.py:149 negRiskMarketId, :152 negRiskAugmented, :153 cumulativeMarkets). Code built on that SDK's typed Market objects cannot detect the 'Other' leg, so raw Gamma JSON must be kept for exhaustiveness logic.

5. Settled fee formula (official py-sdk): fee_usdc = shares * r * (p*(1-p))^e. r and e come from CLOB GET /clob-markets/{conditionId} field fd {r, e}; when fd is absent, the fee is 0 (orders/market.py:417-418, market_data.py:206-222). This answers the open question: the exponent applies to p*(1-p). The same endpoint returns nr (neg risk), t (tokens) and mts (min tick size).

6. Pagination details:
- py-sdk treats next_cursor 'LTE=' as the end sentinel for CLOB-style cursors (_internal/actions/_cursor.py:4-31). Gamma keyset signals the end by omitting next_cursor or sending it as null.
- /market-clarifications and /series still use offset pagination (TS client, and py-sdk max_page_size=50 for /series).
- The TS client puts no client-side cap on /markets/keyset or /events/keyset limit. The 500 max for /events/keyset comes only from a third party (nautilus docs) and is unconfirmed.

7. The researcher cited the wrong fixture for 'feesEnabled false on nomination markets'. That data is in gamma_event.json; gamma_market.json is an Up/Down market with feesEnabled:true and feeSchedule:null. A null feeSchedule with feesEnabled:true is possible, so do not treat a null schedule as fee-free.

8. V1 neg-risk: questions can be prepared even after the market is determined (no check in _prepareQuestion). NegRiskOperator also has admin emergencyResolveQuestion and flagQuestion (NegRiskOperator.sol:200-230), which can override or delay UMA results.

Sources: https://docs.polymarket.com/migrate/polymarket-v2/overview ; https://docs.polymarket.com/api-reference/markets/list-markets-keyset-pagination ; https://docs.polymarket.com/changelog ; https://github.com/Polymarket/agents/issues/227 ; https://docs.polymarket.com/migrate/data-api-v1-to-v2 ; https://docs.polymarket.com/api-reference/rate-limits ; https://docs.polymarket.com/advanced/neg-risk ; https://cryptobriefing.com/polymarket-protocol-v2-mainnet-switchover/ ; https://www.kucoin.com/blog/ae-polymarket-launches-protocol-v2-with-new-markets-moving-over-on-november-2

## Open questions (need a live check)

- Do the legacy offset endpoints GET /markets and GET /events still respond after the announced 2026-05-01 deprecation? Settle with: curl 'https://gamma-api.polymarket.com/markets?limit=1' and check the status code and body.
- What is the max `limit` for /events/keyset (third party says 500, unconfirmed)? Is the 'cursor ignored' bug (Polymarket/agents#227) real when using `after_cursor`? Settle with: page /events/keyset?closed=false&limit=500 twice via after_cursor and compare ids.
- Exact Gamma representation of augmented-event placeholders: are they active:false, enableOrderBook:false, acceptingOrders:false? Do they use groupItemTitle like 'Person A'/'Team A'? Are they returned by /events/{id} by default or only with closed=any/explicit ids? Settle with: GET /events/30829 (Dem nominee 2028) and list markets with negRiskOther / active / acceptingOrders / groupItemTitle, then compare the count to NegRiskAdapter.getQuestionCount(0x2c3d7e0e...4700) on Polygon.
- Is `positionIds` returned as a JSON string or a real array? Is `version` always present on markets now (or null for legacy v1)? Settle with: GET /markets/keyset?version=v2&limit=5 and ?version=v1&limit=5.
- For V2 neg-risk ('Atomic' vs 'Incremental' neg-risk), which Gamma flags map to each? Is negRiskAugmented still used for V2 incremental events? What are the V2 equivalents of negRiskMarketID/questionID (onchainEventId, requestId)? Settle with: fetch a v2 neg-risk event and read docs.polymarket.com/migrate/polymarket-v2/overview.
- Are Gamma bestBid/bestAsk/spread/lastTradePrice definitively for outcome index 0, and how stale are they (cache TTL)? Settle with: compare against CLOB /book for both tokens on several markets over time.
- What exactly does event `cumulativeMarkets` mean (threshold/'by date' ladders that are not mutually exclusive)? Settle with: inspect events where it is true.
- Rate limits for /markets/keyset, /events/keyset, /market-clarifications and Data /v2/holders, /v2/resolutions are not documented in what I found. Settle with: the live docs.polymarket.com/api-reference/rate-limits page, or empirical latency under load.
- Exact Data v2 /v2/positions param name: does the server accept `condition_id` (sent by the TS client) as well as `condition`? Is `user` required for trades? Settle with: GET https://data-api.polymarket.com/v2/openapi.json (not reachable from the research environment).
- Authoritative fee formula and whether feeSchedule.exponent applies to p*(1-p) or (1-p) only (third-party sources conflict). Settle with: the CLOB fee docs plus a fee-rate endpoint on a fee-enabled market, compared to a paper fill.
