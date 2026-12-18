# Polymarket CLOB WebSocket feed (research notes, 2026-11-02)

Research notes on Polymarket's CLOB WebSocket as of 2026-11-02: the market channel (subscribing,
keepalive, every message type and its fields, a local order-book algorithm), the integrity hash,
and the authenticated user channel.

> Compiled 2026-11-02/03 by LLM research agents from Polymarket's open-source code (github.com/Polymarket/*)
> and web search, then checked claim by claim by a second, independent agent (see "Independent
> verification"). First-person statements are the research agent's. docs.polymarket.com and the live APIs
> were not reachable from the research environment, so [web] and [prior] items and the open questions
> are to be confirmed against the live API (`apab diag mirror` and `apab diag fees` cover two of them).
> These notes record what the sources said when they were read; what APAB does is in `src/apab/`.

Research date: 2026-11-02. Evidence tags: **[source]** means I read it in official Polymarket source code, **[community-source]** means third-party code I read locally, **[web]** means a web-search summary of a page (URL given), and **[prior]** means the research agent's background knowledge, not checked.

Path prefix used below: `$S` = the research environment's working directory, which held local copies of public code:

- Legacy clients: `$S/refs/...`
- Newer official clients, which I shallow-cloned during this research: `$S/refs2/...`
  - `py-sdk`, HEAD 2026-11-02
  - `ts-sdk`, HEAD 2026-11-02
  - `rs-clob-client-v2`, HEAD 2026-10-28
  - `clob-client-v2`, `py-clob-client-v2`
- Community code: `$S/community/...` and `$S/pkgs/naut/nautilus-polymarket-0.56.0`, a crate from static.crates.io.

---

## 0. Ecosystem status. Read this first.

- **The legacy SDKs are archived.**
  - `py-clob-client`, `clob-client` (TS) and `rs-clob-client` are archived. Their READMEs say: "The client is no longer functional and should not be used". See `$S/refs/rs-clob-client/README.md:1-7` [source].
  - The CLOB "V2" cutover happened on 2026-04-28. V2 runs on `https://clob.polymarket.com`, and V1 order signing is no longer accepted. [web: https://docs.polymarket.com/changelog/predictions]
  - The `*-v2` clients are themselves deprecated in favour of the unified SDKs `Polymarket/py-sdk` and `Polymarket/ts-sdk`. [source: `$S/refs2/clob-client-v2/README.md:1-3`]
- **The WebSocket market/user protocol did not change with V2.**
  - URL, subscription JSON and message schemas are byte-for-byte identical between the archived `rs-clob-client` and the current `rs-clob-client-v2`. `diff` of `src/clob/ws/types/request.rs` and `response.rs` printed nothing. [source]
  - The newest unified SDKs, `py-sdk` and `ts-sdk`, use the same wire format with a few extra optional fields (§4). [source]
  - The changelog says "websocket fills are unaffected" by V2. [web: https://docs.polymarket.com/changelog/predictions]
- **Recommendation:** treat `py-sdk` and `ts-sdk` as the canonical, most recent wire-format reference:
  - `$S/refs2/py-sdk/src/polymarket/_internal/streams/clob/*.py`
  - `$S/refs2/py-sdk/src/polymarket/models/clob/market_events.py`
  - `$S/refs2/ts-sdk/packages/client/src/websockets/clob/protocol.ts`
  - `$S/refs2/ts-sdk/packages/bindings/src/subscriptions/clob.ts`

## 1. Endpoints

| Purpose | URL | Auth |
|---|---|---|
| Market channel (public books) | `wss://ws-subscriptions-clob.polymarket.com/ws/market` | none |
| User channel (own orders/trades) | `wss://ws-subscriptions-clob.polymarket.com/ws/user` | API key creds inside the subscribe JSON |
| RTDS (legacy real-time data) | `wss://ws-live-data.polymarket.com` | none, or clob_auth |
| "Live data" / realtime v2 (prices) | `wss://ws-live-v2.polymarket.com/ws` | not stated |
| Sports | `wss://sports-api.polymarket.com/ws` | not stated |

Sources:
- `$S/refs2/py-sdk/src/polymarket/environments.py:102-103` (clob market/user), `:108` (rtds), `:53` (realtime v2). [source]
- `$S/refs/rs-clob-client/src/clob/ws/client.rs:62`: the base URL is `wss://ws-subscriptions-clob.polymarket.com`, and `/ws/market` or `/ws/user` is appended. [source]

## 2. Subscribing on the market channel

### 2.1 Initial frame (first message after the socket opens)

```json
{"type":"market","assets_ids":["<tokenId1>","<tokenId2>"],"custom_feature_enabled":false}
```

- **The key is `assets_ids`, with a double "s". It is NOT `asset_ids`.**
  - `$S/refs/rs-clob-client/src/clob/ws/types/request.rs:39` has `#[serde(rename = "assets_ids")]`. [source]
  - `$S/refs2/py-sdk/src/polymarket/_internal/streams/clob/market_protocol.py:42-47` (`build_initial_frame`). [source]
  - `$S/refs2/ts-sdk/packages/client/src/websockets/clob/protocol.ts:128-135`. [source]
- **`type` is lowercase `"market"`.** An older docs page/spec showed `MARKET`/`Market`. Use lowercase, as every current SDK does. [source]; [web: https://docs.polymarket.com/developers/open-api/connect-wss.json, which is outdated]
- **Asset IDs are decimal token-ID strings** (ERC-1155 position IDs), sent as JSON strings and not numbers.
- **`initial_dump`** (optional bool) controls whether a `book` snapshot is sent on subscribe. It defaults to `true`.
  - `rs-clob-client` sends `initial_dump: true` explicitly (`request.rs:44,61`). [source]
  - `py-sdk` and `ts-sdk` omit it. [source]
  - Docs: "initial_dump controls whether to send an initial orderbook snapshot on subscribe ... Defaults to true". [web: https://docs.polymarket.com/api-reference/wss/market.md]
- **`custom_feature_enabled`** (optional bool) turns on the extra events `best_bid_ask`, `new_market` and `market_resolved` (§4.5-4.7). Without it you get only `book`, `price_change`, `last_trade_price` and `tick_size_change`. [source: `request.rs:45-47`; `ts-sdk bindings/src/subscriptions/clob.ts` `StandardMarketEventSchema` vs `CustomMarketEventSchema`]
- **`markets`** (array of condition IDs) is used only by the user channel. The rs client sends `"markets": []` on market subscribes, which is harmless. [source]

### 2.2 Changing subscriptions on an open connection

Subscribing and unsubscribing are supported on an open connection with no reconnect. The update frames have **no `type` key**:

```json
{"operation":"subscribe","assets_ids":["<newTokenId>"],"custom_feature_enabled":false}
{"operation":"unsubscribe","assets_ids":["<tokenId>"]}
```

- Source: `$S/refs2/py-sdk/src/polymarket/_internal/streams/clob/market_protocol.py:50-64`, and `ts-sdk .../protocol.ts:137-153`. [source]
- The rs client sends `type` together with `operation`, and that also works. [source: `request.rs:51-64`]
- Docs: "modify subscriptions without reconnecting". [web: https://docs.polymarket.com/market-data/websocket/overview]

**Server behaviour reported in the official SDK source comments:**

- Subscribing to assets that are already subscribed is rejected with the text frame **`NO NEW ASSETS`**. [source: `ts-sdk .../protocol.ts:51-52`; `py-sdk .../market_protocol.py:78-79`]
- `custom_feature_enabled` is a **connection-level** flag. It is applied before that duplicate check, so re-subscribing an asset you already have toggles the flag in place. [source: same lines]
- Nautilus also treats the plain text `NO NEW ASSETS` as a benign heartbeat/ack, and says it is seen periodically when the new-markets feature is on. [community-source: `$S/pkgs/naut/nautilus-polymarket-0.56.0/src/websocket/handler.rs:251-253`]

**Your parser must accept non-JSON text frames:** `PONG`, `NO NEW ASSETS`, and possibly other plain-text errors.

### 2.3 Forcing a fresh snapshot for an asset

Because a duplicate subscribe is rejected, you cannot re-send `subscribe` to get a new `book`. To resync one asset, use one of these:

- (a) Fetch REST `GET https://clob.polymarket.com/book?token_id=...`, or `POST /books` for several assets.
- (b) Send `unsubscribe` and then `subscribe` for that asset. I expect this to trigger a new `book`, but I have not verified it (see open questions).
- (c) Reconnect the whole socket.

The official SDKs re-send the complete initial frame after every reconnect. [source: `py-sdk .../market.py` `_reconnect`; rs `subscription.rs` `resubscribe_all`]

## 3. Keepalive, framing, reconnect

- **Heartbeat.** Send the **text frame `PING`** (not a WS-protocol ping) and the server answers with text `PONG`.

| Client | Interval | Stale / timeout | Source |
|---|---|---|---|
| `py-sdk` | 10 s | 30 s | `.../streams/clob/heartbeat.py:8-9` [source] |
| `ts-sdk` | 10 s | 30 s | `client/src/websockets/heartbeat.ts:4-5` [source] |
| `rs-clob-client` | 5 s | reconnect if no PONG within 15 s | `src/ws/config.rs:10-11`, `src/ws/connection.rs:251,304` [source] |
| Old TS example | 50 s | not stated | `$S/refs/clob-client/examples/socketConnection.ts`, probably too slow |

  Docs: "Send the text frame PING every 10 seconds; the server replies with PONG". [web: https://docs.polymarket.com/market-data/websocket/overview]
  **Recommendation:** send PING every 5-10 s. Declare the socket dead if there is no PONG or data for 15-30 s.
- **Frames may be a single JSON object OR a JSON array of objects.** Always do `events = data if isinstance(data, list) else [data]`.
  - `$S/refs/rs-clob-client/src/clob/ws/types/response.rs:497-531` (`parse_if_interested` handles `Value::Object` and `Value::Array`). [source]
  - `ts-sdk .../websockets/clob/market.ts:144`. [source]
  - In practice the initial snapshots for several assets usually arrive as one array of `book` objects. [prior]
- **Every event has an `event_type` discriminator.** Unknown `event_type` values should be skipped, not treated as fatal. The rs client added tolerant batch parsing for this (CHANGELOG #200). [source]
- **Reconnect backoff:**

| Client | Initial | Multiplier | Cap |
|---|---|---|---|
| rs | 1 s | ×2 | 60 s (`config.rs:12-14`) [source] |
| ts-sdk | 250 ms | exponential | 30 s (`client/src/websockets/lifecycle.ts:19-20`) [source] |

  On reconnect, re-send the full subscribe frame with the same `custom_feature_enabled`, discard the local books, and wait for new `book` snapshots.

## 4. Market channel message types, with exact fields

General rules:

- All numeric values are **strings**: prices, sizes, timestamps.
- `timestamp` is **epoch milliseconds as a string**, such as `"1757908892351"`.
- `market` is the condition ID (`0x` + 64 hex characters).
- `asset_id` is the token ID as a decimal string.

Parse prices and sizes with `Decimal`, never float. Normalise price keys, because the server may emit `".48"` rather than `"0.48"` (rs test fixture `$S/refs2/rs-clob-client-v2/tests/websocket.rs:150-158`). [source]

### 4.1 `book`: full snapshot for ONE asset

The docs say it is sent **when you first subscribe** and **whenever a trade affects the book**. [web: https://docs.polymarket.com/trading/orderbook ; https://docs.polymarket.com/market-data/websocket/market-channel]

```json
{
  "event_type": "book",
  "market": "0x5f65177b394277fd294cd75650044e32ba009a95022d88a0c1d565897d72f8f1",
  "asset_id": "71321045679252212594626385532706912750332728571942532289631379312455583992563",
  "timestamp": "1757908892351",
  "hash": "0x...",
  "bids": [{"price":"0.48","size":"30"},{"price":"0.49","size":"20"},{"price":"0.50","size":"15"}],
  "asks": [{"price":"0.54","size":"10"},{"price":"0.53","size":"60"},{"price":"0.52","size":"25"}],
  "min_order_size": "5",
  "tick_size": "0.01",
  "neg_risk": false,
  "last_trade_price": "0.51"
}
```

- Required fields: `event_type`, `market`, `asset_id`, `bids`, `asks`.
- Optional fields: `hash`, `timestamp`, `min_order_size`, `tick_size`, `neg_risk`, `last_trade_price`.
- `py-sdk` and `ts-sdk` model all four extra fields, so they are present at least sometimes. Sources: `$S/refs2/py-sdk/src/polymarket/models/clob/market_events.py:69-95`; `$S/refs2/ts-sdk/packages/bindings/src/subscriptions/clob.ts:78-92`. [source]
- **Semantics: REPLACE the entire book for that asset.** Levels missing from the snapshot are gone. A community V2 port fixed a bug where it upserted instead of replacing. [web: https://docs.rs/crate/polyfill2/latest/source/CHANGELOG.md]
- **Array order is unreliable. Sort the levels yourself.**
  - The official "prices & order books" page says bids ascend and asks descend, so the best price is the LAST element of each array.
  - Other official pages and the OpenAPI spec say bids are "highest first". [web: https://docs.polymarket.com/market-data/prices-order-books.md vs https://docs.polymarket.com/trading/orderbook]
  - The community library `poly-websockets` notes "book events are currently sorted ... bids ascending, asks descending". [community-source: `$S/community/poly-websockets/src/modules/OrderBookCache.ts:58-61`]
- Zero-size levels may appear. Drop them. [community-source: `$S/community/polymarket-websocket-orderbook-starter/book.py:16-21`]

### 4.2 `price_change`: incremental level updates (schema in force since 2025-09-15)

Sent when an order is placed or cancelled. Can a trade also produce it? Unclear; the docs say a trade produces `book`.

**Current schema.** The old root-level `asset_id` / `changes[]` / `hash` were replaced on 2025-09-15 at 23:00 UTC with no backward compatibility. [web: https://docs.polymarket.com/developers/CLOB/websocket/market-channel-migration-guide]

```json
{
  "event_type": "price_change",
  "market": "0x5f65177b394277fd294cd75650044e32ba009a95022d88a0c1d565897d72f8f1",
  "timestamp": "1757908892351",
  "price_changes": [
    {
      "asset_id": "71321045679252212594626385532706912750332728571942532289631379312455583992563",
      "price": "0.5",
      "size": "200",
      "side": "BUY",
      "hash": "56621a121a47ed9333273e21c83b660cff37ae50",
      "best_bid": "0.5",
      "best_ask": "1"
    },
    {
      "asset_id": "52114319501245915516055106046884209969926127482827954674443846427813813222426",
      "price": "0.5",
      "size": "0",
      "side": "SELL",
      "hash": "…",
      "best_bid": "0.49",
      "best_ask": "0.51"
    }
  ]
}
```

Sources for this example: `$S/refs2/rs-clob-client-v2/tests/websocket.rs:166-183`, and `$S/community/poly-websockets/src/types/PolymarketWebSocket.ts:94-112`. [source / community-source]

Per-entry fields:

| Field | Meaning |
|---|---|
| `asset_id` | Token ID. One message can carry entries for **both** tokens of the market, or several assets, so route each entry by its own `asset_id`. |
| `price` | The price level. |
| `size` | The **new total resting size at that level**, not a delta. Details below. |
| `side` | `"BUY"` updates the bid side; `"SELL"` updates the ask side. Uppercase it defensively; both SDKs do (`clob.ts` NormalizedOrderSideSchema). [source] |
| `hash` | Per-entry hash (40-hex SHA-1 string). See §6. |
| `best_bid` / `best_ask` | Server top of book for that asset. Details below. |

- **`size` is the new aggregate size: replace, do not add.** `"0"` means the level was removed.
  - Docs: "a size of '0' means that price level has been removed". [web: https://docs.polymarket.com/market-data/websocket/market-channel]
  - Every implementation I read applies `book[side][price] = size`, deleting the level when size is 0:
    - Nautilus: `$S/pkgs/naut/nautilus-polymarket-0.56.0/src/websocket/parse.rs:158-162` (`BookAction::Update` with absolute size, `Delete` on 0)
    - `$S/community/poly-websockets/src/modules/OrderBookCache.ts:83-118`
    - `$S/community/polymarket-websocket-orderbook-starter/book.py:25-37`. Its author ran it live on 2026-10-25 and checked the local book against the server's `best_bid`/`best_ask` and REST `/book`.
  - The AsyncAPI calls the event a "delta update to price levels", which is ambiguous.
  - Confidence that `size` is an absolute replacement: **high**, but it is not stated in one unambiguous official sentence. Verify it live (§9).
- **`size` may be missing.** The legacy rs types keep `size` optional, and test fixtures omit it (`response.rs:121-123,629-633`). The newest `py-sdk` and `ts-sdk` declare `size` REQUIRED (`market_events.py:34-38`; `clob.ts PriceChangeSchema`). [source]
  - If `size` is missing, do NOT apply the entry. Mark the asset dirty and resync.
- **`best_bid` / `best_ask`:**
  - An absent value is serialised as `""`. [source: `$S/refs2/ts-sdk/packages/bindings/src/subscriptions/clob.ts:25-28`]
  - An empty side has been observed as `best_bid: "0"` / `best_ask: "1"`. [community-source: starter README "Safety notes"; `book.py:90`]
  - Use these as an **integrity check**: after applying ALL entries of a message for an asset, compare your local top of book with the last entry's `best_bid`/`best_ask` for that asset. The community starter compares per (asset, timestamp) batch, not per entry, and tolerates transiently crossed books (`book.py:62-98`).
- `timestamp` sits at message level; there are no per-entry timestamps.

### 4.3 `tick_size_change`

```json
{"event_type":"tick_size_change","asset_id":"…","market":"0x…","old_tick_size":"0.01","new_tick_size":"0.001","timestamp":"1757908892351"}
```

- The tick size changes when the book's price goes above 0.96 or below 0.04. Orders using the old tick are **rejected**. [web: https://docs.polymarket.com/market-data/websocket/market-channel]
- `old_tick_size` is optional in `py-sdk` and `ts-sdk`. [source: `market_events.py` MarketTickSizeChangePayload]
- Update your per-asset tick before you build any order.

### 4.4 `last_trade_price`

```json
{"event_type":"last_trade_price","asset_id":"…","market":"0x…","price":"0.456","side":"BUY","size":"219.217767","fee_rate_bps":"0","timestamp":"1750428146322","transaction_hash":"0x…"}
```

- Required fields: `price`, `asset_id`, `market`.
- `size`, `fee_rate_bps`, `side` and `transaction_hash` may be missing or `""`. [source: `$S/refs/rs-clob-client/src/clob/ws/types/response.rs:153-173`; `ts-sdk clob.ts MarketLastTradePriceEventSchema`; `py-sdk market_events.py:117-127`]
- It is emitted when a maker and a taker match.
- Use it only as an informational signal. It does not change the book; the matching `book` message does.

### 4.5 `best_bid_ask` (requires `custom_feature_enabled: true`)

```json
{"event_type":"best_bid_ask","market":"0x0005c0d3…f442","asset_id":"8535495606…4430","best_bid":"0.73","best_ask":"0.77","spread":"0.04","timestamp":"1766789469958"}
```

[source: `$S/refs/rs-clob-client/src/clob/ws/types/response.rs:752-761`]

This is a cheap top-of-book stream, but it carries no depth. Do not size an arbitrage from it.

### 4.6 `new_market` (requires `custom_feature_enabled`)

The connection receives it for ALL new markets, not only the subscribed assets: the SDK matcher returns `custom` with no asset filter (`market_protocol.py:94-95`). [source]

```json
{"event_type":"new_market","id":"1031769","question":"Will NVIDIA (NVDA) close above $240 end of January?","market":"0x311d…b0c1","slug":"nvda-above-240-on-january-30-2026","description":"…","assets_ids":["7604…6425","3169…2770"],"outcomes":["Yes","No"],"event_message":{"id":"125819","ticker":"nvda-above-in-january-2026","slug":"nvda-above-in-january-2026","title":"…","description":"…"},"timestamp":"1766790415550"}
```

- Note the key is `assets_ids` again. Accept `asset_ids` / `token_ids` as aliases (py-sdk does).
- Newer optional fields: `condition_id`, `tags`, `active`, `clob_token_ids`, `sports_market_type`, `line`, `game_start_time`, `order_price_min_tick_size`, `group_item_title`, `taker_base_fee`, `fees_enabled`, `fee_schedule`. [source: `$S/refs2/py-sdk/src/polymarket/models/clob/market_events.py` NewMarketPayload]
- This is useful for the discovery pipeline: it is a push notification that new markets exist, so an LLM agent can analyse them.

### 4.7 `market_resolved` (requires `custom_feature_enabled`)

```json
{"event_type":"market_resolved","id":"1031769","market":"0x311d…b0c1","assets_ids":["7604…6425","3169…2770"],"outcomes":["Yes","No"],"winning_asset_id":"7604…6425","winning_outcome":"Yes","question":"…","slug":"…","description":"…","event_message":{…},"timestamp":"1766790415550","tags":[…]}
```

Source: `$S/refs/rs-clob-client/src/clob/ws/types/response.rs:813-836`. [source]

In `py-sdk`, `winning_asset_id` and `winning_outcome` are optional. Use this event to stop trading a market and to trigger redemption.

### 4.8 Ignore safely

- Text `PONG`.
- Text `NO NEW ASSETS`.
- Any unknown `event_type`.

## 5. Recommended local order-book algorithm

1. Connect and send the initial frame. Start PING every 10 s or less.
2. For each asset, set `state = NOT_READY` and ignore `price_change` entries until its first `book` arrives. Count the drops; they show whether snapshots arrive late.
3. On `book`: replace both sides from the snapshot, drop zero sizes, sort, store `hash` and `timestamp`, then set `READY`.
4. On `price_change`: group entries by `asset_id`. For each entry:
   - pick the side: `BUY` updates bids, `SELL` updates asks;
   - if `size == 0`, delete the level; otherwise set `level = size`.
   After the whole message, compare local best bid/ask with the server's `best_bid`/`best_ask`:
   - treat `""`, `"0"` (bid) and `"1"` (ask) as "side empty";
   - on a mismatch, mark the asset `DIRTY` and resync after N consecutive mismatches. The community code uses N=3; for trading, be stricter: N=1, then pause trading on that asset.
5. On `tick_size_change`: update the tick.
6. Resync paths:
   - REST `GET /book?token_id=` or `POST /books`, then apply it like a `book` message;
   - `unsubscribe` followed by `subscribe`;
   - or a full reconnect.
   After a reconnect, every asset becomes `NOT_READY` until its new `book` arrives.
7. **Before executing, re-validate.** Make sure every leg's book is READY, not DIRTY, and recently updated. Use the depth you would actually consume at your limit price, not top-of-book alone. Prefer FOK/FAK orders so legs cannot rest. That is order-placement territory, outside this topic, but it is the reason this channel matters.
8. **Shard connections.** No official per-connection asset cap is documented for the CLOB market channel.
   - Nautilus defaults to and caps at **200 assets per connection** (`$S/pkgs/naut/nautilus-polymarket-0.56.0/src/common/consts.rs:52-53`). Its docs say high counts "have been observed to silently stall a connection". [community-source; web: https://nautilustrader.io/docs/rust-api-latest/nautilus_polymarket/common/consts/constant.WS_DEFAULT_SUBSCRIPTIONS.html]
   - Another Rust client caps at 500. [web: https://docs.rs/crate/polyoxide-clob/0.21.0/source/src/ws/client.rs]
   - Use ≤200 assets per socket and add a staleness watchdog for each asset.
9. **Complement liquidity** [prior, medium confidence]. The CLOB matches BUY-YES against BUY-NO (mint) and SELL-YES against SELL-NO (merge). The effective best ask for YES may therefore be `min(ask_YES, 1 - bid_NO)`, and the per-token WS books show only orders resting on that token. Model both tokens of every binary market.

## 6. Integrity hash

- The REST `/book` summary hash is **SHA-1 (hex) of compact JSON** (separators `,` and `:`). The keys are in exactly this Go struct order, with `hash` set to `""`:
  `market, asset_id, timestamp, hash, bids[{price,size}], asks[{price,size}], min_order_size, tick_size, neg_risk, last_trade_price`
  - `$S/refs2/py-clob-client-v2/py_clob_client_v2/utilities.py:26-48` [source]
  - `$S/refs/py-clob-client/py_clob_client/utilities.py:32-58` [source]
  - TS version: `$S/refs2/clob-client-v2/src/utilities.ts:42-58` [source]
- The WS `book.hash` and the per-entry `price_change.hash` are presumably the same function over the post-change book. **This is not verified.** Reproducing it locally needs:
  - the exact server string formatting of every level, in server order;
  - `tick_size`, `min_order_size`, `neg_risk` and `last_trade_price`;
  - the message timestamp.
  Treat the hash as an opaque version tag. Use the `best_bid`/`best_ask` cross-check and periodic REST audits instead, unless a live test (§9) shows it can be reproduced.

## 7. User channel (authenticated)

**URL:** `wss://ws-subscriptions-clob.polymarket.com/ws/user`

**Initial frame.** The credentials are the L2 API creds from `create_or_derive_api_key`.

```json
{"type":"user","auth":{"apiKey":"<key>","secret":"<secret>","passphrase":"<passphrase>"},"markets":["0x<conditionId>", "..."]}
```

- `markets` holds **condition IDs**, not token IDs.
- **Omit `markets`, or send an empty list, to receive events for ALL markets** of this API key. [source: `$S/refs2/py-sdk/src/polymarket/_internal/streams/clob/user_protocol.py` build_initial_frame; `ts-sdk .../protocol.ts:155-176`; `$S/refs/rs-clob-client/src/ws/traits.rs:36-50` adds `auth{apiKey,secret,passphrase}`]
- Dynamic updates: `{"operation":"subscribe","markets":[…]}` and `{"operation":"unsubscribe","markets":[…]}`. Same PING/PONG heartbeat.
- Security: the raw secret travels inside the frame, so use only `wss://`. The frame is never logged by the SDKs.

**`order` event** (`event_type:"order"`):

- Fields:
  - identity: `id` (order hash), `owner` (API key), `order_owner`, `market`, `asset_id`, `side`, `outcome`;
  - sizes and price: `original_size`, `size_matched`, `price`;
  - `associate_trades` (list | null);
  - `type` ∈ {`PLACEMENT`, `UPDATE`, `CANCELLATION`};
  - `status` ∈ {`LIVE`, `MATCHED`, `DELAYED`, `UNMATCHED`, `CANCELED`, `INVALID`, `CANCELED_<reason>`};
  - `created_at` (epoch **seconds** string), `expiration` (`"0"` = none), `order_type` (GTC/FOK/FAK/GTD), `maker_address`, `timestamp` (ms).
- Source: `$S/refs2/ts-sdk/packages/bindings/src/subscriptions/clob.ts:37-52,516-540`. [source]

**`trade` event** (`event_type:"trade"`, `type:"TRADE"`):

- Fields:
  - identity: `id`, `taker_order_id`, `market`, `asset_id`, `side`, `outcome`;
  - amounts: `size`, `price`, `fee_rate_bps`;
  - `status` ∈ {`MATCHED`, `MINED`, `CONFIRMED`, `RETRYING`, `FAILED`};
  - `match_time` / `matchtime` and `last_update` (epoch seconds strings);
  - owners: `owner`, `trade_owner`, `maker_address`;
  - `transaction_hash`, `bucket_index`, `trader_side` ∈ {`TAKER`, `MAKER`};
  - `maker_orders[]` with `{order_id, owner, maker_address, matched_amount, price, fee_rate_bps, asset_id, outcome, outcome_index, side}`;
  - `timestamp` (ms).
- Sources: `clob.ts:650-760`; `$S/refs/rs-clob-client/src/clob/ws/types/response.rs:268-353`. [source]
- **A trade is only final at `CONFIRMED`.** `MATCHED` means matched off-chain. `RETRYING` / `FAILED` mean the on-chain settlement had trouble. An arbitrage engine must treat legs as unsettled until `CONFIRMED`, and must handle `FAILED` legs. [source: the status enums; semantics are prior]
- Example (order PLACEMENT):

```json
{"event_type":"order","id":"0x…","owner":"<api-key-uuid>","order_owner":"<api-key-uuid>","market":"0xdd22…0917","asset_id":"7132…2563","side":"BUY","outcome":"Yes","price":"0.5","original_size":"100.0","size_matched":"0.0","associate_trades":null,"type":"PLACEMENT","status":"LIVE","order_type":"GTC","created_at":"1703875200","expiration":"0","maker_address":"0x…","timestamp":"1703875200001"}
```

  This is adapted from the synthetic fixture `$S/pkgs/naut/nautilus-polymarket-0.56.0/test_data/ws_user_order_placement.json`. Note that the fixture writes `created_at` in ms, while ts-sdk parses seconds. Accept both.

## 8. RTDS and other sockets: do they help?

- **RTDS** (`wss://ws-live-data.polymarket.com`; `real-time-data-client` is now deprecated).
  - Topics:
    - `activity` (`trades`, `orders_matched`), filterable by `event_slug`/`market_slug`;
    - `comments`;
    - `crypto_prices` and `crypto_prices_chainlink`;
    - `equity_prices`;
    - `clob_user` (with `clob_auth`).
  - Subscribe and unsubscribe work on one connection via `{subscriptions:[{topic,type,filters}]}`.
  - Source: `$S/refs/real-time-data-client/README.md`. [source]
  - **No order-book depth.** It is not useful for arbitrage pricing. At most, the `activity/trades` feed is a cheap global "something traded in market X" signal for picking which books to resync.
- **Realtime v2** (`wss://ws-live-v2.polymarket.com/ws`): price topics only (`prices.crypto`, `prices.equity`, plus twap variants), per `$S/refs2/py-sdk/src/polymarket/_internal/streams/realtime/protocol.py:35`. [source]
  - Limits: 64 subscriptions per connection, 20 sub/unsub frames per second. [web: https://docs.polymarket.com/api-reference/websockets/live-data-channel]
  - Not relevant to books.
- **Conclusion:** the CLOB market channel plus REST `/book(s)` is the only source of depth.

## 9. Live checks to run before trusting real money (read-only, no keys needed)

1. Subscribe to about 10 active low-liquidity tokens. Log raw frames for 30 minutes and run a REST `/books` audit every 30 s. Assert that the replace-semantics local book equals REST, allowing for in-flight updates.
2. Send a duplicate subscribe and record the exact reply text. Then `unsubscribe` and `subscribe` again, and check whether a new `book` arrives.
3. Measure how long the server tolerates no PING, and find the per-connection asset count at which updates stall.
4. Try to recompute the `book.hash` and the per-entry `price_change.hash` locally (§6).
5. Record the actual bids/asks array ordering in `book` frames.

## Sources (web)

- https://docs.polymarket.com/market-data/websocket/market-channel
- https://docs.polymarket.com/api-reference/wss/market.md
- https://docs.polymarket.com/asyncapi.json
- https://docs.polymarket.com/developers/CLOB/websocket/market-channel-migration-guide
- https://docs.polymarket.com/market-data/websocket/overview
- https://docs.polymarket.com/trading/orderbook
- https://docs.polymarket.com/market-data/prices-order-books.md
- https://docs.polymarket.com/changelog/predictions
- https://docs.polymarket.com/api-reference/websockets/live-data-channel
- https://docs.polymarket.com/asyncapi-user.json
- https://docs.rs/crate/polyfill2/latest/source/CHANGELOG.md
- https://docs.rs/crate/polyoxide-clob/0.21.0/source/src/ws/client.rs
- https://nautilustrader.io/docs/rust-api-latest/nautilus_polymarket/common/consts/constant.WS_DEFAULT_SUBSCRIPTIONS.html
- https://github.com/nevuamarkets/poly-websockets
- https://github.com/lazyclaw137-ship-it/polymarket-websocket-orderbook-starter

Note: docs.polymarket.com and nautilustrader.io could not be fetched from the research environment. The web material above comes from search-result summaries only.


## Critical claims

- **[claim 1]** (high) The market channel URL is wss://ws-subscriptions-clob.polymarket.com/ws/market and the user channel is .../ws/user. The URLs and the WS wire format did not change with the April 2026 CLOB V2 cutover.
- **[claim 2]** (high) The initial market subscribe frame is {"type":"market","assets_ids":[...token id strings...],"custom_feature_enabled":bool}. The key is spelled assets_ids, not asset_ids, and type is lowercase. initial_dump is optional and defaults to true.
- **[claim 3]** (high) You can subscribe and unsubscribe on an open connection, with no reconnect, using {"operation":"subscribe"|"unsubscribe","assets_ids":[...]} (the subscribe form may also carry custom_feature_enabled). Re-subscribing assets you already have is rejected with the text frame "NO NEW ASSETS", so a duplicate subscribe cannot refresh a snapshot.
- **[claim 4]** (high) In price_change, each price_changes[] entry's size is the NEW TOTAL resting size at that price level. Replace the level, do not add a delta. size "0" removes the level. side BUY updates bids and SELL updates asks.
- **[claim 5]** (high) The current price_change schema (since 2025-09-15) is {event_type:'price_change', market, timestamp(ms string), price_changes:[{asset_id, price, size, side, hash, best_bid, best_ask}]}. A single message can contain entries for several assets, usually both tokens of a market, so route each entry by its own asset_id. The old root-level asset_id/changes/hash format is gone.
- **[claim 6]** (high) A 'book' message is a full snapshot for one asset. It is sent on subscribe (initial dump) and again whenever a trade affects that book, and it must REPLACE the whole local book; levels it does not list are gone. It may also carry min_order_size, tick_size, neg_risk and last_trade_price.
- **[claim 7]** (medium) Do not rely on the array order of bids/asks in book snapshots. Official docs contradict each other, and the observed order is bids ascending and asks descending, which puts the best price LAST. Sort the levels yourself and key them by normalised Decimal price, because the server may send '.48' rather than '0.48'.
- **[claim 8]** (high) A frame may be a single JSON object or a JSON array of event objects. The server also sends plain non-JSON text frames: 'PONG' and 'NO NEW ASSETS'. The parser must handle all of these and skip unknown event_type values.
- **[claim 9]** (high) Keepalive: the client sends the TEXT frame 'PING' (not a WS-protocol ping) about every 10 s and the server replies with text 'PONG'. The official SDKs treat the socket as stale after 30 s without a PONG (rs: 5 s interval, 15 s timeout).
- **[claim 10]** (high) custom_feature_enabled:true is required to receive best_bid_ask, new_market and market_resolved. It is a connection-level flag. new_market is delivered for all new markets, not only the subscribed assets.
- **[claim 11]** (medium) best_bid/best_ask in price_change entries can be used to check the local book. An absent value is serialised as '' and an empty side has been observed as best_bid '0' / best_ask '1'. Compare only after applying all entries of a message for that asset.
- **[claim 12]** (medium) No official per-connection asset limit is documented for the CLOB market channel. Nautilus caps at 200 assets per connection, citing silent stalls at higher counts. Shard at 200 or fewer assets per socket and add a staleness watchdog for each asset.
- **[claim 13]** (high) User channel: send {type:'user', auth:{apiKey, secret, passphrase}, markets:[conditionIds]}; omitting markets subscribes to all markets. It emits 'order' events (type PLACEMENT/UPDATE/CANCELLATION; status LIVE/MATCHED/DELAYED/UNMATCHED/CANCELED/INVALID/CANCELED_*) and 'trade' events (status MATCHED -> MINED -> CONFIRMED, or RETRYING/FAILED). A fill is final only at CONFIRMED.
- **[claim 14]** (medium) The REST book hash is the SHA-1 hex of compact JSON with keys in the order market, asset_id, timestamp, hash(''), bids, asks, min_order_size, tick_size, neg_risk, last_trade_price. Whether the WS book/price_change hashes can be reproduced locally is unverified, so treat them as opaque.
- **[claim 15]** (high) All the Polymarket client SDKs in the refs folder (py-clob-client, clob-client, rs-clob-client, and the -v2 variants) are archived or deprecated. New code should follow Polymarket/py-sdk or ts-sdk. Order signing for CLOB V2 (live since 2026-04-28) differs from V1, so do not reuse V1 order-signing code.

## Independent verification

- [claim 1] **confirmed**
- [claim 2] **confirmed**
- [claim 3] **confirmed**
- [claim 4] **confirmed**
- [claim 5] **confirmed**
- [claim 6] **confirmed**
- [claim 7] **confirmed**
- [claim 8] **confirmed**
- [claim 9] **confirmed**
- [claim 10] **confirmed**
- [claim 11] **confirmed**
- [claim 12] **confirmed**
- [claim 13] **confirmed**
- [claim 14] **confirmed**
- [claim 15] **refuted**: Not all -v2 variants are deprecated. py-clob-client, clob-client and rs-clob-client are archived. clob-client-v2 and py-clob-client-v2 are deprecated in favour of the unified py-sdk and ts-sdk. rs-clob-client-v2 (crate polymarket_client_sdk_v2) is still the active official Rust client, with no deprecation notice and a commit on 2026-10-28. Recommendation: py-sdk or ts-sdk for Python/TS, rs-clob-client-v2 for Rust. Do not reuse V1 order-signing code.

### Additional findings from the verifier

1. Trade status string forms on the user channel: the ts-sdk TradeStatus enum uses 'TRADE_STATUS_MATCHED', 'TRADE_STATUS_MATCHED_NOT_BROADCASTED', 'TRADE_STATUS_MINED', 'TRADE_STATUS_CONFIRMED', 'TRADE_STATUS_RETRYING' and 'TRADE_STATUS_FAILED'. TradeStatusSchema accepts both the bare form (e.g. 'MATCHED') and the prefixed form by normalising (refs2/ts-sdk/packages/bindings/src/shared.ts:34-41, 524-534). rs accepts lowercase and uppercase and has an Unknown(String) fallback (refs/rs-clob-client/src/clob/ws/types/response.rs:313-325). The bot's fill state machine should strip an optional 'TRADE_STATUS_' prefix, upper-case the value, and treat unknown statuses (including MATCHED_NOT_BROADCASTED) as non-final, never as success.

2. User-event timestamps (partly answers the researcher's open question): both official SDKs parse order created_at and trade match_time/matchtime/last_update as epoch SECONDS (ts clob.ts:534 and 671-673 use EpochSecondsStringToIsoDateTimeStringSchema; py-sdk user_events.py:117-120 uses _parse_epoch_seconds_timestamp). The trade 'timestamp' field is epoch MILLISECONDS in ts (EpochMillisecondsStringSchema). py-sdk accepts seconds-or-ms for order 'timestamp' (user_events.py:114-115). Market-channel timestamps are ms strings (py _parse_epoch_ms_timestamp; rs DisplayFromStr i64 ms). The trade event also has both 'match_time' and 'matchtime' spellings.

3. The trade event fields in the ts-sdk schema (clob.ts:658-683) include event_type 'trade', type 'TRADE', id, taker_order_id, market, asset_id, side, size, fee_rate_bps (may be ''), price, status, maker_orders[], trader_side 'TAKER'|'MAKER', transaction_hash and bucket_index. maker_orders matters for reconciling multi-leg fills when you are the taker.

4. Inside price_change entries, size, hash, best_bid and best_ask are all optional in rs (Option, #[serde(default)]), and the rs-v2 fixture has an entry with only asset_id/price/side. A robust book should not crash on, and must not treat as 0, an entry with a missing size. Mark the book dirty and resnapshot instead.

5. Initial-frame variants: rs sends type+operation+markets:[]+assets_ids+initial_dump:true in one frame (request.rs:55-64), and rs unsubscribe frames also include type:'market'. py and ts send operation frames without 'type'. Both shapes are evidently accepted.

6. Snapshot refresh: there is no official way to force a book re-dump on an open connection. The safe pattern after any detected mismatch is to fetch REST GET /book for that token, or to unsubscribe, subscribe and wait for a 'book' event. Do not trade on that asset until a snapshot newer than the mismatch arrives.

7. Nautilus says 'NO NEW ASSETS' can arrive periodically as a plain-text heartbeat/ack when the new-market feature is on (handler.rs:250-252). Treat it as benign noise, not as an error or a reply tied to a particular request.

8. Heartbeat staleness: py and ts mark the socket stale 30 s after the last PONG. For an arbitrage bot that trades on the local book, use a much tighter data-staleness gate: no trading on an asset whose book has not been confirmed live (PONG within a few seconds plus a recent message or REST audit), separate from the reconnect timeout.

9. Market-resolution guard: market_resolved arrives only with custom_feature_enabled. Enable it so the monitor can immediately disable correlations whose markets have resolved. The py-sdk filters market_resolved by token_ids in the payload (market_protocol.py:93-96).

10. Book ordering: the rs official doc comment ('bids price descending') contradicts the poly-websockets observation ('bids ascending'), which adds to the doc conflict the researcher found. Always sort locally.

## Open questions (need a live check)

- Is price_change.size definitely an absolute level size in every case, including levels touched by trades? Live check: run a local book with replace semantics on 10 tokens for 30 minutes and diff it against REST GET /book every 30 s; with delta semantics the diffs would grow quickly.
- Does a trade produce only a 'book' snapshot, or also price_change entries for the levels it consumed? Live check: log the raw frames around last_trade_price events.
- Does 'unsubscribe' followed by 'subscribe' for the same asset on an open connection produce a fresh 'book' snapshot? Is 'NO NEW ASSETS' the only reply to a duplicate subscribe, and what text replies come for invalid token IDs or malformed JSON? Live check: send each frame and record the replies.
- What is the real per-connection asset limit, and how many connections per IP are allowed? None is documented; Nautilus reports silent stalls at high counts. Live check: ramp the subscription size, watch per-asset update rates, and compare them with REST.
- How long does the server tolerate a connection with no 'PING' before closing it, and with which close code? Live check: stop pinging and time the disconnect.
- Can the WS book.hash and the per-entry price_change.hash be recomputed locally with the REST SHA-1 algorithm (key order and server number formatting)? Live check: compute the hash from a received book frame and compare.
- What array ordering does the WS 'book' message actually use (bids ascending with best last, or descending)? The official docs disagree. Live check: inspect raw frames. Sorting locally makes this irrelevant.
- Are per-entry best_bid/best_ask values computed after that single entry or after the whole batch? Live check: find multi-entry messages for the same asset and compare.
- Do the WS books show only orders resting on that token, or mirrored complement liquidity (1 - opposite-token bid)? This matters for computing executable prices in YES/NO complement arbitrage. Live check: compare the WS book for YES with the REST book for NO and the order placement behaviour.
- How do the user-channel created_at/match_time units differ in practice? ts-sdk parses them as epoch seconds while some fixtures use ms. Live check: one authenticated session, which needs user-provided API creds.
- docs.polymarket.com and nautilustrader.io could not be fetched from the research environment; the web claims come from search summaries. The market-channel page and asyncapi.json should be read word for word.
