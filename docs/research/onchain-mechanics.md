# Polymarket on-chain mechanics for arbitrage (research notes, as of 2026-11-03)

Research notes on Polymarket's contracts on Polygon (chainId 137) as of 2026-11-03: the contract
generations and their addresses, split, merge, convert and redeem, the negRisk adapter, Protocol V2,
how markets resolve, and which transactions and approvals a trader needs.

> Compiled 2026-11-02/03 by LLM research agents from Polymarket's open-source code (github.com/Polymarket/*)
> and web search, then checked claim by claim by a second, independent agent (see "Independent
> verification"). First-person statements are the research agent's. docs.polymarket.com and the live APIs
> were not reachable from the research environment, so [web] and [prior] items and the open questions
> are to be confirmed against the live API (`apab diag mirror` and `apab diag fees` cover two of them).
> These notes record what the sources said when they were read; what APAB does is in `src/apab/`.

**Path prefix.** `REFS` = the research environment's directory of local clones of public github.com/Polymarket repositories. Every `REFS/...:line` below is a path under that directory. I added three repos to REFS during this research, all `--depth 1` clones of current HEAD: `ctf-exchange-v2` (HEAD 2026-04-13), `polymarket-v2-external` (HEAD 2026-09-24) and `py-sdk` (HEAD 2026-11-02, the official "unified SDK"). I also cloned `conditional-tokens-contracts` (Polymarket's fork of the Gnosis CTF).

**Evidence tags.** [source] = I read it in source code. [web] = it came from a WebSearch summary (URL given). [prior] = the research agent's background knowledge, not verified.

---
## 0. Read this first: the platform changed twice in 2026

There are now three generations. A bot must handle both on-chain systems that are still live.

| Generation | When | Positions live in | Collateral users see | Trading contract(s) | Split/merge/convert entry |
|---|---|---|---|---|---|
| CLOB v1 (legacy) | until 2026-04-28 | Gnosis **ConditionalTokens** (CTF) ERC1155 | USDC.e | CTF Exchange `0x4bFb41d5…` / NegRisk CTF Exchange `0xC5d563A3…`. **Retired** | CTF / NegRiskAdapter directly |
| **CLOB v2** ("exchange v2", pUSD) | 2026-04-28 11:00 UTC [web] | **same CTF**, same token IDs (still collateralized by USDC.e or by NegRisk WCOL) | **pUSD** | CTF Exchange V2 `0xE1111800…`, NegRisk CTF Exchange V2 `0xe2222d27…` | CtfCollateralAdapter / NegRiskCtfCollateralAdapter (pUSD in/out), or CTF / NegRiskAdapter directly (USDC.e in/out) |
| **Protocol V2** ("v2" markets) | new markets "tentatively from 2026-11-02" [web] | **PositionManager** ERC1155 (new structured IDs) | pUSD (the only collateral) | **ExchangeV3** `0xe3333700…` (EIP-712 domain version "3") | **Router** `0x12121212…` (split/merge/redeem/horizontalSplit/horizontalMerge/convert) |

- Gamma returns a market `version`: `"v1"` means CTF and `tokenId`; `"v2"` means PositionManager and `positionId`. [web: https://docs.polymarket.com/resources/onchain-position-data] [source: REFS/py-sdk/src/polymarket/_internal/actions/relayer/positions.py:96-132]
- Existing CTF positions are **not** auto-converted. V1 markets keep running on the CTF until they resolve. Users can migrate positions themselves via the module `migratePositions` (REFS/polymarket-v2-external/docs/migration.md). [source][web: https://docs.polymarket.com/migrate/polymarket-v2/contract-integrations]
- `py-clob-client` README: "archived ... no longer functional"; migrate to `py-sdk`. The builder-relayer clients are deprecated. [source: REFS/py-clob-client/README.md:1-7, REFS/builder-relayer-client/README.md:1-3]
- The addresses in `py-clob-client/config.py` (exchange `0x4bFb…`, collateral USDC.e) are **stale** for trading. [source: REFS/py-clob-client/py_clob_client/config.py:9-33 vs REFS/ctf-exchange/README.md:1-5]
- I could not confirm that Protocol V2 actually went live on 2026-11-02. Treat this as an open question.

All amounts on every system use **6 decimals**. 1 share = 1e6 base units, and a full set redeems for 1e6 units of collateral.

---
## 1. Contract addresses (Polygon mainnet)

### 1a. Legacy CTF layer (still holds every "v1" market)
| Contract | Address | Evidence |
|---|---|---|
| ConditionalTokens (CTF, Gnosis; no admin, not upgradeable) | `0x4D97DCd97eC945f40cF65F87097ACe5EA0476045` | [source] REFS/neg-risk-ctf-adapter/addresses.json:14; REFS/py-sdk/src/polymarket/environments.py:92 |
| USDC.e (bridged; collateral of **binary** CTF positions) | `0x2791Bca1f2de4661ED88A30C99A7a9449Aa84174` | [source] addresses.json:22; config.py:12 |
| NegRiskAdapter | `0xd91E80cF2E7be2e162c6513ceD06f1dD0dA35296` | [source] addresses.json:15; environments.py:93 |
| NegRisk WrappedCollateral (WCOL; collateral of **neg-risk** CTF positions) | `0x3A3BD7bb9528E159577F7C2e685CC81A765002E2` | [source] addresses.json:21 |
| NegRiskOperator (the oracle of Polymarket neg-risk markets) | `0x71523d0f655B41E805Cec45b17163f528B59B820` | [source] addresses.json:18 |
| NegRisk UmaCtfAdapter (oracle of the operator) | `0x2F5e3684cb1F318ec51b00Edba38d79Ac2c0aA9d` | [source] addresses.json:20 (may be outdated) |
| NegRisk Vault (receives convert fees) | `0x7f67327E88c258932D7d8f72950bE0d46975E11D` | [source] addresses.json:19 |
| UMA Adapter (binary markets, per docs) | `0x6A9D222616C90FcA5754cd1333cFD9b7fb6a4F74` | [web] https://docs.polymarket.com/resources/contract-addresses |
| "UMA Optimistic Oracle" as labelled by docs | `0xCB1822859cEF82Cd2Eb4E6276C7916e692995130` | [web] same page. [prior] I believe this is actually the older UmaCtfAdapter v1, so verify on Polygonscan |
| Retired v1 CTF Exchange / NegRisk CTF Exchange / NegRiskFeeModule | `0x4bFb41d5B3570DeFd03C39a9A4D8dE6Bd8B8982E` / `0xC5d563A36AE78145C45a50134d48A1215220f80a` / `0x78769D50Be1763ed1CA0D5E878D93f05aabff29e` | [source] REFS/ctf-exchange/README.md:40, addresses.json:16-17 |

Multiple UMA adapter versions have existed over time. The oracle address is hashed into each binary market's conditionId, so derive or verify it per market and never hard-code a single one.

### 1b. pUSD and CLOB-v2 layer (trading v1/CTF markets since 2026-04-28)
| Contract | Address | Evidence |
|---|---|---|
| **pUSD** CollateralToken (UUPS proxy; name "Polymarket USD", 6 dp) | `0xC011a7E12a19f7B1f670d46F03B03f3342E82DFB` | [source] REFS/ctf-exchange-v2/README.md (table); environments.py:91; REFS/ctf-exchange-v2/src/collateral/CollateralToken.sol:111-125 |
| CollateralOnramp (USDC/USDC.e → pUSD, permissionless, pausable per asset) | `0x93070a847efEf7F70739046A929D47a521F5B8ee` | [source] ctf-exchange-v2 README |
| CollateralOfframp (pUSD → USDC/USDC.e) | `0x2957922Eb93258b93368531d39fAcCA3B4dC5854` | [source] same |
| PermissionedRamp (witness-cosigned) | `0xebC2459Ec962869ca4c0bd1E06368272732BCb08` | [source] same |
| CTF Exchange V2 (standard) | `0xE111180000d2663C0091e4f400237545B87B996B` | [source] README; environments.py:96 |
| NegRisk CTF Exchange V2 | `0xe2222d279d744050d28e00520010520000310F59` | [source] README; environments.py:97 |
| **CtfCollateralAdapter (current)** | `0xAdA100Db00Ca00073811820692005400218FcE1f` | [source] environments.py:94 (SDK, 2026-11-02); [web] docs |
| **NegRiskCtfCollateralAdapter (current)** | `0xadA2005600Dec949baf300f4C6120000bDB6eAab` | [source] environments.py:95 |
| (older adapter deployments listed in the Apr-2026 README) | `0xADa100874d00e3331D00F2007a9c336a65009718`, `0xAdA200001000ef00D07553cEE7006808F895c6F1` | [source] ctf-exchange-v2 README. **Superseded**: the SDK uses the addresses above |
| AutoRedeemer (operator) | `0xa1200000d0002264C9a1698e001292D00E1b00af` | [source] environments.py:98 |
| Native USDC (also wrappable into pUSD) | [prior] `0x3c499c542cEF5E3811e1192ce70d8cC03d5c3359`. Read `CollateralToken.USDC()` to confirm | [prior] |

### 1c. Protocol V2 ("v2" markets) (REFS/polymarket-v2-external/README.md, Polygon table; also REFS/py-sdk/src/polymarket/environments.py:41-46)
| Contract | Proxy address |
|---|---|
| PositionManager (ERC1155 holding all v2 balances) | `0x006F54F7f9A22e0000CC2AB60031000000ae9fEF` |
| Exchange ("ExchangeV3") | `0xe3333700cA9d93003F00f0F71f8515005F6c00Aa` |
| Router | `0x12121212006e4CD160D18e3f00711DA5c3372600` |
| BinaryModule (moduleId 1) | `0x1000008dD9001B968442c1000017eaE6E0dA00Ba` |
| NegRiskModule (moduleId 2) | `0x200000900045e3B6259600682756002200028933` |
| CombinatorialModule (moduleId 3) | `0x30000034706C7d8e12009DAB006Be20000c031A8` |
| OracleAggregator | `0x0A0a0A0A8B00C51b7D810501b03F230028C04a87` |
| OOReporterModule (UMA bridge) | `0x000012e0009c84078c4924fba808A41b9f67527f` |
| ChainlinkReporterModule / EOAReporterModule | `0xc12EC12E0000326890Ca5560dEf5EB5C22b16814` / `0x8Ef9D6d668798b1f363b305D916F30739d2b0419` |
| AutoRedeemer | `0xa1200000d0002264C9a1698e001292D00E1b00af` |

All Protocol V2 contracts are UUPS-upgradeable by an owner. [source: REFS/polymarket-v2-external/docs/position-manager.md "Upgradeability"; NegRiskModule.sol:470-480]

### 1d. Wallet infrastructure
Proxy factory `0xaB45c5A4B0c941a2F231C04C3f49182e1A254052`. Safe factory `0xaacFeEa03eb1561C4e67d661e40682Bd20E3541b`. RelayHub `0xD216153c06E857cD7f72665E0aF1d7D82172F494`. Safe multisend `0xA238CBeb142c10Ef7Ad8442C6D1f9E89e07e7761`. DepositWallet factory `0x00000000000Fb5C9ADea0298D729A0CB3823Cc07`, implementation `0x58CA52ebe0DadfdF531Cde7062e76746de4Db1eB`, beacon `0x7A18EDfe055488A3128f01F563e5B479D92ffc3a`. Relayer URL `https://relayer-v2.polymarket.com`. [source: REFS/py-sdk/src/polymarket/environments.py:83-104; REFS/builder-relayer-client/src/config/index.ts:38-51]

---
## 2. Gnosis Conditional Tokens (v1 markets)

Source: REFS/conditional-tokens-contracts/contracts/ConditionalTokens.sol (Polymarket fork; HEAD 2022). The deployed contract has no owner or admin and no pause. [source]

### 2a. IDs [source: REFS/neg-risk-ctf-adapter/src/libraries/CTHelpers.sol:17, 402-447]
- `conditionId = keccak256(abi.encodePacked(oracle, questionId, uint256 outcomeSlotCount=2))`
- `collectionId = CTHelpers.getCollectionId(bytes32(0), conditionId, indexSet)`. This uses alt_bn128 point arithmetic, not a plain hash, so call `ctf.getCollectionId` (view) or port CTHelpers exactly. indexSet is `1` (0b01) for YES and `2` (0b10) for NO.
- `positionId (ERC1155 tokenId) = uint256(keccak256(abi.encodePacked(collateralToken, collectionId)))`
- **Binary markets:** `collateralToken = USDC.e`, `oracle = UMA adapter`. **Neg-risk markets:** `collateralToken = WCOL 0x3A3B…`, `oracle = NegRiskAdapter`, `questionId = marketId + index`. [source: NegRiskAdapter.sol:82-103]
- The pUSD migration did **not** change token IDs. The CtfCollateralAdapter still computes position IDs with `USDCE`, and the NegRisk variant uses `WRAPPED_COLLATERAL`. [source: REFS/ctf-exchange-v2/src/adapters/CtfCollateralAdapter.sol:162-164; NegRiskCtfCollateralAdapter.sol:340-342]

### 2b. splitPosition / mergePositions / redeemPositions (binary partition `[1,2]`, parent `0x0`)
- `splitPosition(collateral, 0x0, conditionId, [1,2], amt)`: pulls `amt` collateral and mints `amt` YES and `amt` NO. It only requires that the condition is prepared, so it also works **after** resolution. [source: ConditionalTokens.sol:105-160]
- `mergePositions(collateral, 0x0, conditionId, [1,2], amt)`: burns `amt` YES and `amt` NO and transfers `amt` collateral. **It has no resolution check, no pause and no admin**, so 1 YES + 1 NO always merge into 1 collateral unit, before or after resolution. [source: ConditionalTokens.sol:165-215]
- `redeemPositions(collateral, 0x0, conditionId, [1,2])`: requires `payoutDenominator>0`. It burns the caller's **entire** balance of each listed index set and pays `stake * numerator / den`, rounding down. [source: ConditionalTokens.sol:218-255]
  - YES result: numerators [1,0], den 1. NO result: [0,1]. **50/50 result: [1,1], den 2, so each token pays floor(stake/2)**.
- `reportPayouts` can be called only once per condition (`payout denominator already set`), and only by the oracle encoded in the conditionId. [source: ConditionalTokens.sol:78-96]

### 2c. Since April 2026: pUSD-facing adapters (CtfCollateralAdapter / NegRiskCtfCollateralAdapter)
- `splitPosition(_, _, conditionId, _, amt)`: pulls **pUSD**, unwraps it to USDC.e, splits on the CTF and sends YES+NO to the caller. [source: CtfCollateralAdapter.sol:61-83]
- `mergePositions(...)`: pulls YES+NO, merges, wraps the USDC.e into **pUSD** for the caller. [source: :89-112]
- `redeemPositions(...)`: redeems the caller's **full** YES and NO balances. The `amounts` parameter is ignored. Pays pUSD. [source: :117-139]
- NegRisk variant `convertPositions(marketId, indexSet, amount)`: pulls the NO tokens, calls `NegRiskAdapter.convertPositions`, returns YES tokens of `amount - fee` and wraps any USDC.e into pUSD. [source: NegRiskCtfCollateralAdapter.sol:263-299]
- **All adapter functions carry `onlyUnpaused(USDCE)`**, an admin-pausable switch. [source: CtfCollateralAdapter.sol:63,91,117; REFS/ctf-exchange-v2/src/collateral/abstract/Pausable.sol:44-69] **Fallback:** call the CTF or NegRiskAdapter directly. Those paths are not pausable and pay **USDC.e**, which you can later wrap to pUSD through the Onramp, which itself is pausable.
- pUSD trust model: a UUPS upgradeable proxy whose owner can grant MINTER_ROLE (mint/burn) and WRAPPER_ROLE. Backing invariant: `usdc.balanceOf(vault)+usdce.balanceOf(vault) >= totalSupply`. [source: REFS/ctf-exchange-v2/src/collateral/CollateralToken.sol:131-230; REFS/polymarket-v2-external/docs/collateral.md]

---
## 3. NegRiskAdapter (v1 multi-outcome markets)

Source: REFS/neg-risk-ctf-adapter/src/NegRiskAdapter.sol (HEAD 2026-01-08). It is not upgradeable [prior: it is deployed as a plain contract].

### 3a. Structure
- **WrappedCollateral (WCOL)** wraps USDC.e 1:1 and collateralizes every neg-risk CTF condition, so the adapter can release USDC.e during conversions. [source: WrappedCollateral.sol:56-94; README]
- **marketId** = `keccak256(abi.encode(oracle=msg.sender, feeBips, metadata))` with the low byte zeroed. **questionId** = `marketId + index` (uint8, so at most 256 questions). [source: REFS/neg-risk-ctf-adapter/src/libraries/NegRiskIdLib.sol:19,33-37]
- `prepareMarket(feeBips, metadata)` and `prepareQuestion(marketId, metadata)` have **no admin gate**. Whoever calls `prepareMarket` becomes that market's oracle, and only that oracle can add questions or report outcomes. [source: MarketDataManager.sol:59-65 (oracle = msg.sender), NegRiskAdapter.sol:369-397]
  - **Safety check:** a market is a genuine Polymarket market only if `nrAdapter.getOracle(marketId) == NegRiskOperator 0x71523d0f…`. A market created by anyone else is resolved by that person. (Gamma only lists real markets, but an LLM agent or bot reading arbitrary on-chain IDs must check this.)
- `feeBips` is fixed per market at creation, capped at 10_000 (`FeeBipsOutOfBounds`). Read it with `getFeeBips(marketId)`. [source: MarketDataManager.sol:65]
- **Questions can be added after the market is created.** `questionCount` increments with each `prepareQuestion` and has no fixed arity. This is how "placeholder" and "Other" questions in augmented neg-risk markets work: they are ordinary questions whose names are clarified later. [source: MarketDataManager.sol `_prepareQuestion`; web: https://docs.polymarket.com/concepts/negative-risk]

### 3b. split / merge / redeem through the adapter
- `splitPosition(conditionId, amt)`, or the CTF-compatible 5-argument overload: USDC.e → wrap → CTF split → sends YES+NO. [source: :114-133]
- `mergePositions(conditionId, amt)`: pulls YES+NO, CTF merge, unwrap → **USDC.e** to the caller. Not pausable. [source: :144-167]
- `redeemPositions(conditionId, uint256[2] amounts=[yesAmt,noAmt])`: pulls exactly those amounts, CTF redeem, unwrap → USDC.e. [source: :218-231]
- Approvals required: USDC.e `approve(NegRiskAdapter)` for split, and CTF `setApprovalForAll(NegRiskAdapter, true)` for merge, redeem and convert.

### 3c. convertPositions(marketId, indexSet, amount): exact semantics [source: NegRiskAdapter.sol:244-359]
Let n = `questionCount` at call time and S = the set bits of `indexSet` (bit i = question i), m = |S|.
- Requires a prepared market (`MarketNotPrepared`), `n > 1` (`NoConvertiblePositions`), `indexSet != 0` and `indexSet >> n == 0` (`InvalidIndexSet`). `amount == 0` returns early. It does **not** check whether the market is determined or resolved.
- **Burned:** `amount` of the caller's NO token for each question in S. They are transferred to `NO_TOKEN_BURN_ADDRESS = address(bytes20(keccak256("NO_TOKEN_BURN_ADDRESS")))` (:54, :318-320).
- **Internally:** the adapter mints `(n-m)*amount` WCOL and splits each question not in S. The NO halves of those splits also go to the burn address (:277, :286-327).
- **Fee:** `feeAmount = amount * feeBips / 10_000` (integer division) and `amountOut = amount - feeAmount` (:330-331).
- **Returned to the caller:** `(m-1) * amountOut` **USDC.e** (only if m > 1), plus `amountOut` YES of every question **not** in S. **Fees to the Vault:** `(m-1)*feeAmount` USDC.e and `feeAmount` of each of those YES tokens (:333-356).
- Payoff identity: m NO tokens ≡ (m-1) collateral + YES on every other question, provided exactly one question in the **current** set resolves YES.
  - If the winner is a question added **after** your conversion, or no question resolves YES, the converted position is worth **less** than the NOs you burned. [source: docs/NegRiskAdapter.md "convertPositions"]
- **Special case, m = n (all NOs):** you receive `(n-1)*amountOut` USDC.e and no YES tokens. This is an instant, resolution-free cash-out of a full NO basket.
- Fee magnitude: I could not find the `feeBips` value that Polymarket's live markets use. [prior] It is believed to be 0. **Read `getFeeBips(marketId)` on-chain before every conversion.**
- Gas grows linearly at about 140k gas per question: 705,032 gas for 5 questions, 4.55M for 32, 19.1M for 128, 29.4M for 196. [source: REFS/neg-risk-ctf-adapter/snapshots/NegRiskAdapterSnapshots.json] Very large markets approach the Polygon block gas limit [prior: ~30-45M].

### 3d. What guarantees "exactly one YES" (v1)? Only partly
- `NegRiskAdapter.reportOutcome(questionId, true)` reverts with `MarketAlreadyDetermined` if another question in the market already resolved true, so **at most one YES** is enforced. [source: MarketDataManager.sol:92-104]
- **Nothing enforces "at least one YES".** All questions can be reported false, and then every NO pays 1. The README calls this "expected" not to happen, but it is not prevented. [source: REFS/neg-risk-ctf-adapter/README.md "Questions"]
- **Nothing auto-resolves the siblings.** After one question resolves YES, every other question still needs its own NO report before its NO tokens can be redeemed through the CTF (each condition is separate). The V2 migration docs say the operator must report each question explicitly. [source: REFS/polymarket-v2-external/docs/migration.md "Operational requirement"]
- **NegRiskOperator** (REFS/neg-risk-ctf-adapter/src/NegRiskOperator.sol):
  - `reportPayouts(requestId, payouts)` (`onlyOracle` = the UMA adapter) accepts only length-2 arrays with `payout0+payout1 == 1`, i.e. [1,0] or [0,1]. **[1,1] (UMA 50/50) reverts with `InvalidPayouts`**, so a 50/50 UMA answer on a neg-risk question makes `UmaCtfAdapter.resolve()` revert and the question stays stuck until an admin acts. It records `results[qid]` and `reportedAt` and allows only one report per question (:142-170).
  - `resolveQuestion(qid)` is permissionless. It is blocked if the question is flagged and requires `block.timestamp >= reportedAt + DELAY_PERIOD`. It then calls `nrAdapter.reportOutcome` (:180-192).
  - `DELAY_PERIOD = 0` at repo HEAD (commit "Remove Delay Period", 2026-01-08) (:51). The docs still say 1 hour (docs/NegRiskOperator.md). **The deployed operator `0x7152…` may still have the 1-hour constant.** Read `DELAY_PERIOD()` on-chain.
  - **Admin powers:** `flagQuestion` blocks normal resolution. `emergencyResolveQuestion(qid, bool)` lets an admin set **any** boolean result for a flagged question after DELAY_PERIOD, bypassing UMA. Admins also have `unflagQuestion` (:200-228).
- The README warns that markets must be designed so a tie or an undeterminable outcome cannot happen. [source: README]

### 3e. "Other" and placeholders (v1 augmented neg-risk)
- Gamma flags: `enableNegRisk` (the `negRisk` boolean) and `negRiskAugmented`. Augmented events contain named outcomes, placeholder questions and an explicit "Other" question. If the true winner is not named at resolution, the market resolves to "Other".
- The docs advise trading **only named outcomes**, because the definition of "Other" (and of each placeholder) changes as placeholders get named. [web: https://docs.polymarket.com/concepts/negative-risk, https://docs.polymarket.com/advanced/neg-risk]
- On-chain, "Other" and the placeholders are ordinary NegRiskAdapter questions. Nothing on-chain encodes what they mean.

---
## 4. Protocol V2 mechanics (Gamma `version == "v2"` markets)

Sources: REFS/polymarket-v2-external/src/**, docs/modules.md, docs/router.md, docs/position-ids.md.

- **IDs:** `positionId = [moduleId 8 | baseHash 128 | arity 16 | reserved 64 | resolutionChain 16 | conditionIndex 16 | outcomeIndex 8]`.
  - conditionId = positionId with outcomeIndex = 0 (a `bytes31`). eventId = conditionId with conditionIndex = 0 (a `bytes29`). At bytes32 boundaries these are right-padded.
  - outcomeIndex is 0 for YES and 1 for NO. **Arity (the number of real conditions) is baked into the ID**, so a v2 neg-risk event has a fixed set of real outcomes. [source: docs/position-ids.md]
- **Binary results** are `[yes, no]` and sum to `RESULT_DENOMINATOR = 1_000_000`. Any split is allowed: through the OracleAggregator any value up to 1e6, through UMA only 0, 500_000 or 1e6. Payout = `amount * result[outcome] / 1e6`, rounded down. [source: BaseModule.sol:101,166-177; src/oracle/modules/README.md "Price Translation"]
- **NegRiskModule** [source: REFS/polymarket-v2-external/src/modules/NegRiskModule.sol]
  - Real conditions occupy indices `0..arity-1`, and a **synthetic "Other"** sits at index `arity`. Results must be fully binary (`InvalidResults` otherwise, :457-462), so **no 50/50 on neg-risk**.
  - A second YES reverts (:406-409). Once one condition is YES, every unresolved sibling **derives NO automatically** in `getResult` (:289-294).
  - If every real condition resolves NO, Other derives YES (:296-301). The module rejects an all-NO final state (:398-402, :439).
  - So in v2, exactly one of {real conditions, Other} wins, and this is enforced on-chain.
  - `horizontalSplit(eventId, amt)`: 1 pUSD → 1 YES of every real condition **plus** Other (:184-192). `horizontalMerge` is the reverse and **pays 1 pUSD for a full YES set including Other** (:199-207).
  - `convert(eventId, i, amt)`: burns NO(i) and mints YES(j) for every j ≠ i, **including Other**. It returns **no collateral and charges no fee**. Index i may be in `[0, arity]` (:216-234). This differs from the v1 convert.
- **Router** (users approve only the Router: pUSD `approve(Router)` and PositionManager `setApprovalForAll(Router)`):
  - `split(conditionId, amt)`, `merge(conditionId, amt)`, `redeem(conditionId, outcomeIndex, amt)`
  - `horizontalSplit(eventId, amt)`, `horizontalMerge(eventId, amt)`, `convert(eventId, uint16 conditionIndex, amt)`
  - None of these check resolution or pause state. They are gated only by module and proxy logic. [source: REFS/polymarket-v2-external/src/routers/Router.sol:146-255; docs/router.md]
- **Gas** [source: REFS/polymarket-v2-external/snapshots/RouterSnapshots_Test*.json]: split ~100-108k, merge ~108-112k, redeem ~78-83k, convert with 256 conditions ~6.76M (about 26k per condition), horizontalSplit/horizontalMerge with 256 conditions ~6.1-6.6M.

### Basket payoffs (for the payoff engine)
| Basket (per unit) | v1 NegRiskAdapter | v2 NegRiskModule |
|---|---|---|
| YES + NO, same condition | merge → 1 now (no resolution risk) | Router.merge → 1 now |
| NO on all n listed conditions | `convertPositions(indexSet = 2^n-1)` → (n-1)·(1-fee) USDC.e **now** | convert NO_0 → YES_1..n-1 + YES_Other; merge each (YES_j, NO_j) → (n-1) pUSD now **plus YES_Other** |
| NO on a subset S (m) | (m-1)(1-fee) now + YES on the complement (hold) | chain converts and merges similarly |
| YES on all n listed conditions | **no on-chain merge exists**. Hold to resolution: pays 1 if a listed question wins, **0 if the winner was added later or all resolve NO** | pays 1 at resolution unless Other wins (pays 0). Add YES_Other and you can `horizontalMerge` → 1 now |
| Cross-event logical link (e.g. "R wins" market vs candidates event) | **no on-chain link**. Hold to resolution; separate UMA requests can resolve inconsistently | same |

---
## 5. Resolution

### 5a. UmaCtfAdapter (v1 binary markets, and the oracle of NegRiskOperator)
Source: REFS/uma-ctf-adapter/src/UmaCtfAdapter.sol (package v3.0.0; HEAD 2025-09-03 "adapter-v4").
- `initialize(ancillaryData, rewardToken, reward, proposalBond, liveness)`:
  - `questionID = keccak256(ancillaryData ++ appended creator)`. It calls `ctf.prepareCondition(adapter, questionID, 2)` and requests a price on OOv2 with identifier `YES_OR_NO_QUERY`.
  - The request is event-based, with a dispute callback only. A custom bond or liveness applies if nonzero; otherwise the OO default liveness of 2h applies. [source: :88-116, :341-386]
- **Proposals:** UMA proposers submit within liveness. Since Aug 2025 (UMIP-189, MOOV2) only **whitelisted** proposers can propose on Polymarket requests, while anyone can dispute. [web: https://www.theblock.co/post/366507/polymarket-uma-oracle-update, https://blog.uma.xyz/articles/managed-proposers]
  - Typical bond is $750 USDC.e and liveness 2h [web, third-party: https://startpolymarket.com/learn/how-to-propose-resolutions/].
- **First dispute:** the `priceDisputed` callback **resets** the question with a new OO request (new requestTimestamp), so an obviously wrong dispute only costs one more liveness period. [source: :163-183, :390-411]
- **Second dispute:** escalates to the UMA **DVM** token-holder vote, which takes about 48-72h [source: README; web: ~48h]. If a dispute arrives after a reset, the adapter sets `refund=true` and waits for the DVM. [source: :175-178]
- **Resolve:** `resolve(questionID)` is permissionless once `hasPrice`. It calls `settleAndGetPrice` (:129-139, :416-439). Price mapping [source: :461-482]:
  - `0` → [0,1] NO
  - `1e18` → [1,0] YES
  - `0.5e18` → **[1,1], so each token pays 0.5** (invalid for neg-risk, see §3d)
  - `type(int256).min` ("ignore" or too early) → reset and re-request
  - anything else reverts
- **Admin powers:**
  - `flag(qid)` pauses the question and sets `manualResolutionTimestamp = now + SAFETY_PERIOD (1 hour)`.
  - `resolveManually(qid, payouts)` sets any of [0,1], [1,0] or [1,1] after the safety period, **overriding UMA**.
  - `unflag` is allowed only within the safety period. `pause`/`unpause` freeze resolution. `reset` sends a new request. [source: :209-293; PayoutHelperLib.sol:6-20]
- **BulletinBoard** `postUpdate(questionID, update)`: the question creator posts on-chain ancillary-data updates ("clarifications") that proposers and voters consider. A clarification can change what a market means after you trade. [source: REFS/uma-ctf-adapter/src/mixins/BulletinBoard.sol:16]

### 5b. Protocol V2 resolution (OracleAggregator)
Sources: REFS/polymarket-v2-external/docs/oracle.md, src/oracle/modules/README.md.
- Reporter modules vote: EOA, Chainlink Data Streams, and UMA through the OOReporterModule (MOOV2). A threshold of matching votes creates a proposal, followed by a Polymarket liveness window of 0 to 7 days.
  - Disputer modules can escalate to an arbitrator.
  - **An admin can call `resolveResult()` at any non-resolved stage and force any valid result**, even on a paused market.
  - The operator role can swap reporters and arbitrators and change liveness for unresolved requests ("fully trusted role").
  - Module admins can `pauseResolution(eventId)`.
- Request shapes: Binary; Incremental NegRisk (one 0/1e6 report per condition); Atomic NegRisk (a single winner index; siblings derive NO).
- UMA P3 (0.5) is valid for binary (it becomes 500_000) but **rejected for neg-risk**.

### 5c. Real resolution incidents that matter for cross-market arbitrage
- **Ukraine-US minerals deal (Mar 2025), ~$7M market:** resolved YES although no deal existed. A UMA whale reportedly cast ~5M UMA (~25% of votes) across 3 accounts. Polymarket called it "unprecedented" and **issued no refunds**. [web: https://www.theblock.co/post/348171/polymarket-says-governance-attack-by-uma-whale-to-hijack-a-bets-resolution-is-unprecedented, https://coinmarketcap.com/academy/article/polymarket-reports-unprecedented-governance-attack-by-uma-whale-on-bet-resolution]
- **Zelensky "suit" market (Jul 2025), $160-200M:** disputed initial YES and a DVM controversy. [web: https://www.coindesk.com/markets/2025/07/07/polymarket-embroiled-in-usd160m-controversy-over-whether-zelensky-wore-a-suit-at-nato]
- **Venezuela 2024 presidential election:** a González market resolved YES under "consensus of credible reporting", while differently worded sibling markets referenced the official CNE declaration (Maduro). This is the canonical example of **logically linked markets with different rule texts resolving inconsistently**. [web: https://news.bitcoin.com/polymarkets-integrity-questioned-over-venezuelan-presidential-election-bet-outcome/, https://frankmuci.substack.com/p/polymarket-settles-bet-against-its]
- **Venezuela invasion market (2026):** reportedly settled "No" amid controversy, with ~$10.5M withheld while unsettled. [web: https://defirate.com/?p=3283] (details unverified)
- **2026 trend:** a reported WSJ analysis found at least 60% of active UMA voters linked to Polymarket accounts and about 1 in 5 disputes involving a voter with a stake. More than 1,150 disputes were reported in 2026. Polymarket sometimes overrides UMA or issues clarifications. [web: https://cryptobriefing.com/polymarket-dispute-resolution-scrutiny/, https://polyscope.pro/8-polymarket-resolution-disputes-that-rocked-trader-trust-in-.../] (secondary sources)
- **50/50 resolutions do occur** (cancelled or forfeited events, e.g. an esports market on 2026-06-27). [web: https://docs.polymarket.com/concepts/resolution, polyguana.com archive]
  - A "YES_A + NO_B" cross-market hedge can lose if one leg resolves 50/50 and the other does not.

**Implications:** within-condition merges (YES+NO), v1 all-NO conversions and v2 horizontalMerge are the **only** truly resolution-free payoffs. Every cross-market or hold-to-resolution arbitrage carries oracle risk: inconsistent rule texts, 50/50 outcomes, admin overrides, clarifications, and unlisted winners.

---
## 6. Transactions, approvals, gasless relayer, costs

- **No on-chain transaction from the trader** is needed for CLOB trades. Orders are signed off-chain (EIP-712) and the operator submits `matchOrders` and pays gas. [source: REFS/ctf-exchange-v2/README.md "Order Lifecycle"]
- The following **do** need an on-chain transaction from the wallet:
  - token approvals
  - pUSD wrap/unwrap
  - split, merge, convert (v1 adapter or v2 Router), horizontalSplit/Merge
  - redeem (unless the AutoRedeemer, an operator acting with your approval, does it for you)
  - migration
- **Required approvals for full functionality** (the SDK's canonical list) [source: REFS/py-sdk/src/polymarket/_internal/actions/relayer/approvals.py:246-330]
  - **pUSD `approve(MAX)` to:** CTF Exchange V2, NegRisk CTF Exchange V2, CtfCollateralAdapter, NegRiskCtfCollateralAdapter, Router, ExchangeV3 (plus the perps deposit contract).
  - **CTF `setApprovalForAll` to:** both V2 exchanges, both collateral adapters, AutoRedeemer, BinaryModule, NegRiskModule.
  - **PositionManager `setApprovalForAll` to:** Router, ExchangeV3, AutoRedeemer.
  - For a **direct** NegRiskAdapter convert or merge you also need CTF `setApprovalForAll(NegRiskAdapter)`. This is not in the SDK list.
- **The SDK has no convert helper.** Build the calldata yourself:
  - v1: `NegRiskCtfCollateralAdapter.convertPositions(bytes32 marketId, uint256 indexSet, uint256 amount)` returns pUSD; `NegRiskAdapter.convertPositions(...)` returns USDC.e.
  - v2: `Router.convert(bytes29 eventId, uint16 conditionIndex, uint256 amount)`.
- **Gasless relayer** (`https://relayer-v2.polymarket.com`; endpoints `/submit`, `/nonce`, `/relay-payload`, `/transaction`, `/transactions`, `/deployed`):
  - Polymarket pays gas for transactions from **Proxy, Safe or Deposit wallets**. [source: REFS/builder-relayer-client/src/endpoints.ts; web: https://docs.polymarket.com/trading/gasless]
  - Auth headers are either `RELAYER_API_KEY` + `RELAYER_API_KEY_ADDRESS` (a Relayer API key created at polymarket.com Settings → API Keys) or builder HMAC headers `POLY_BUILDER_API_KEY / _PASSPHRASE / _SIGNATURE / _TIMESTAMP`. [source: REFS/py-sdk/src/polymarket/_internal/actions/relayer/auth.py:17-84]
  - Unverified builder tier: **100 relay transactions per day** [web: https://docs.polymarket.com/builders/tiers].
  - The SDK polls every 2s for up to 100 polls. [source: environments.py:56-57]
  - Deposit wallets are recommended for new API users (all new accounts since about 2026-05-04 [web]). Safe needs `deploy()`; Proxy deploys itself on first use. [source: builder-relayer-client README]
  - A plain **EOA** pays its own POL gas and does not use the relayer.
- **Gas costs** [source gas units; prices are prior]:
  - CTF split ~114k; NegRiskAdapter split ~170k, merge ~145k; v1 convert ~140k per question; v2 Router split/merge ~100-112k; matchOrders 135k-1.1M (paid by the operator).
  - At about 30-100 gwei and POL ≈ $0.2-0.5 [prior], a merge or redeem costs about $0.001-0.01. A 30-question v1 convert (~4.5M gas) costs about $0.03-0.25. This is negligible unless the market is very large or the gas spike is extreme.
- **Atomicity:** CLOB legs settle one by one through the operator. A merge or convert is a separate transaction that can run only **after** the fills have settled on-chain. There is no atomic "buy basket + merge" primitive for users. Plan for leg risk and settlement latency. [prior; CLOB details belong to another topic]


## Critical claims

- **[claim 1]** (high) There are two live on-chain systems. Gamma `version` 'v1' markets keep positions in the Gnosis CTF (0x4D97…6045), trade on CTF Exchange V2 0xE111…996B or NegRisk CTF Exchange V2 0xe222…0F59, and use pUSD. 'v2' markets (new markets from ~2026-11-02) keep positions in PositionManager 0x006F…9fEF, trade on ExchangeV3 0xe333…00Aa (EIP-712 domain version '3'), and do split/merge/convert through Router 0x1212…2600. Existing CTF positions are not auto-converted. The bot must branch on market version.
- **[claim 2]** (high) The wallet-facing collateral is pUSD (0xC011a7E12a19f7B1f670d46F03B03f3342E82DFB, 6 dp, UUPS-upgradeable, backed 1:1 by USDC or USDC.e in a vault). Legacy CTF positions are still collateralized by USDC.e (binary) or NegRisk WCOL 0x3A3B…02E2 (neg-risk), so CTF token IDs did not change with the pUSD migration. The old addresses in py-clob-client config.py (exchange 0x4bFb…, collateral USDC.e) are stale.
- **[claim 3]** (high) On the legacy CTF, 1 YES + 1 NO of the same condition can always be merged into 1 unit of collateral. mergePositions has no resolution check, no pause and no admin. The pUSD adapters add an admin pause (onlyUnpaused(USDCE)), but calling CTF.mergePositions or NegRiskAdapter.mergePositions directly bypasses it and pays USDC.e.
- **[claim 4]** (high) v1 NegRiskAdapter.convertPositions(marketId, indexSet, amount) burns `amount` of the caller's NO for every question whose bit is set (m of n). It returns (m-1)*(amount - fee) USDC.e plus (amount - fee) YES of every question NOT in the set, where fee = amount*feeBips/10000 (integer division). The fee portions go to the Vault. With every bit set it returns (n-1)*(amount-fee) USDC.e immediately and no YES. It requires n>1 and a non-zero in-range indexSet and does not check resolution state.
- **[claim 5]** (high) In v1 neg-risk, at most one YES is enforced on-chain (MarketAlreadyDetermined), but at least one YES is NOT enforced: all questions can resolve NO. Questions can also be added to a market at any time, so questionCount is not fixed. A full YES basket over currently listed outcomes is therefore not riskless in v1: it pays 0 if the winner is added later or all resolve NO, and v1 has no 'merge all YES' function.
- **[claim 6]** (high) v2 NegRiskModule events have a fixed arity encoded in the ID plus a synthetic 'Other' condition at index arity. Exactly one of {real conditions, Other} resolves YES (all-NO is rejected and siblings derive NO automatically). horizontalMerge of one YES of every real condition plus Other pays 1 pUSD immediately. convert(eventId,i,amt) burns NO(i) and mints YES for every other index including Other, with no collateral out and no fee. Neg-risk results must be exactly 0 or 1e6 (no 50/50).
- **[claim 7]** (high) UMA price to payout mapping in UmaCtfAdapter: 0 → [0,1] NO; 1e18 → [1,0] YES; 0.5e18 → [1,1], so each token redeems for floor(stake/2); int256.min → reset and re-request. First dispute auto-resets the request; second dispute goes to the DVM (~48-72h). On v1 neg-risk questions a 50/50 answer reverts in NegRiskOperator.reportPayouts (payout0+payout1 must equal 1), which leaves the question stuck until admin emergency resolution.
- **[claim 8]** (high) Polymarket admins can override UMA. UmaCtfAdapter: flag() then, after a 1-hour SAFETY_PERIOD, resolveManually() with [0,1], [1,0] or [1,1]. NegRiskOperator: flagQuestion() then emergencyResolveQuestion(qid, bool) after DELAY_PERIOD. v2 OracleAggregator: an admin can resolveResult() with any valid result at any unresolved stage, and modules can pauseResolution(eventId).
- **[claim 9]** (high) NegRiskAdapter.prepareMarket and prepareQuestion are permissionless, and the caller becomes the market's oracle (marketId = keccak256(oracle, feeBips, metadata) with the low byte masked). A neg-risk marketId is genuine only if getOracle(marketId) == NegRiskOperator 0x71523d0f655B41E805Cec45b17163f528B59B820. Likewise a binary conditionId embeds its oracle. Validate both before trusting any ID found by an agent.
- **[claim 10]** (medium) The current pUSD collateral adapters (per the official SDK released 2026-11-02) are CtfCollateralAdapter 0xAdA100Db00Ca00073811820692005400218FcE1f and NegRiskCtfCollateralAdapter 0xadA2005600Dec949baf300f4C6120000bDB6eAab. These are NOT the 0xADa10087…/0xAdA20000… addresses in the April 2026 ctf-exchange-v2 README. NegRiskAdapter remains 0xd91E80cF2E7be2e162c6513ceD06f1dD0dA35296.
- **[claim 11]** (high) Needed approvals: pUSD approve to both V2 exchanges, both collateral adapters, Router and ExchangeV3. CTF setApprovalForAll to both V2 exchanges, both adapters, AutoRedeemer, BinaryModule and NegRiskModule. PositionManager setApprovalForAll to Router, ExchangeV3 and AutoRedeemer. A direct NegRiskAdapter convert or merge additionally needs CTF setApprovalForAll(NegRiskAdapter). The SDK has no convertPositions helper, so the calldata must be built manually.
- **[claim 12]** (medium) Gasless relayer: https://relayer-v2.polymarket.com executes transactions for Proxy, Safe or Deposit wallets with Polymarket paying gas. Auth is either headers RELAYER_API_KEY + RELAYER_API_KEY_ADDRESS (a Relayer API key from polymarket.com settings) or builder HMAC headers POLY_BUILDER_*. The unverified builder tier is limited to about 100 relayed transactions per day. A plain EOA must pay its own POL gas, which is cheap (~100-200k gas per merge or redeem; ~140k gas per question for a v1 convert).
- **[claim 13]** (high) Cross-market logical arbitrage (e.g. candidate-YES basket vs a separate 'Will a Republican win?' market) has no on-chain linkage. Payoff depends on independent UMA requests with different rule texts, which can resolve inconsistently (Venezuela 2024), be manipulated (Ukraine minerals 2025, no refunds), resolve 50/50, or be admin-overridden. The only resolution-free payoffs are same-condition merges, v1 all-NO conversions and v2 horizontalMerge.

## Independent verification

- [claim 1] **confirmed**
- [claim 2] **confirmed**
- [claim 3] **confirmed**
- [claim 4] **confirmed**
- [claim 5] **confirmed**
- [claim 6] **confirmed**
- [claim 7] **confirmed**
- [claim 8] **confirmed**
- [claim 9] **refuted**: prepareMarket is permissionless and its caller becomes that market's oracle. prepareQuestion can only be called by the market's own oracle, so nobody else can add questions to a genuine Polymarket market. The validation advice still stands: require NegRiskAdapter.getOracle(marketId) == NegRiskOperator 0x71523d0f… (or another operator Polymarket officially lists; whether newer operators exist is unverified). For neg-risk questions, the CTF conditionId = keccak256(NegRiskAdapter 0xd91E…, questionId, 2), because the adapter calls ctf.prepareCondition(address(this), …) (NegRiskAdapter.sol:390-392). The NegRiskOperator address is NOT in that hash. For binary markets, conditionId = keccak256(UMA adapter, questionID, 2). Recompute conditionId from these values instead of trusting agent-supplied IDs.
- [claim 10] **confirmed**
- [claim 11] **confirmed**
- [claim 12] **confirmed**
- [claim 13] **confirmed**

### Additional findings from the verifier

1. The pUSD-native v1 neg-risk convert already exists, which the researcher missed (affects claim 11). NegRiskCtfCollateralAdapter.convertPositions(bytes32 marketId, uint256 indexSet, uint256 amount) is at REFS/ctf-exchange-v2/src/adapters/NegRiskCtfCollateralAdapter.sol:63-99.
   - It pulls the caller's NO tokens for the set bits and calls NegRiskAdapter.convertPositions.
   - It returns YES of amountOut = amount - amount*feeBips/10000 for the unset bits, and wraps all USDC.e proceeds into pUSD for the caller.
   - It needs only the approvals the SDK already sets: CTF setApprovalForAll(neg_risk_collateral_adapter). Calldata is still built by hand, because py-sdk has no helper.
   - It carries onlyUnpaused(USDCE). The unpausable fallback is NegRiskAdapter.convertPositions directly, which pays USDC.e and needs CTF setApprovalForAll(NegRiskAdapter).
   - Citation fix: NegRiskCtfCollateralAdapter.sol is only 164 lines. The WRAPPED_COLLATERAL position-id code is at lines 140-142, not 340-342.

2. v2 modules are permissionless and burn whatever the module itself holds.
   - BaseModule.split/merge/redeem (REFS/polymarket-v2-external/src/modules/abstract/BaseModule.sol:205-250) and NegRiskModule.horizontalSplit/horizontalMerge/convert (NegRiskModule.sol:184-234) have no access control. They mint to an arbitrary _to and burn from the module's own balance; the code says positions or collateral must be pre-transferred.
   - Never send positions or pUSD to a module in a separate transaction, because anyone can claim them. Always use the Router 0x1212…2600, which pulls and calls atomically (Router.sol:146-250). Router v2 convert takes conditionIndex as uint16.

3. py-clob-client is archived and its README says it is "no longer functional". The same applies to the TS/Rust CLOB clients, which do not contain the V2 exchange addresses. Use py-sdk (HEAD 2026-11-02).

4. Partial answer to the UMA adapter open question: neg-risk-ctf-adapter/addresses.json (chain 137) lists negRiskUmaCtfAdapter = 0x2F5e3684cb1F318ec51b00Edba38d79Ac2c0aA9d.
   - This is the neg-risk oracle at deploy time; the binary UMA adapter documented on the web is 0x6A9D2226….
   - NegRiskOperator.setOracle can be called only once (NegRiskOperator.sol:85-88), so operator.oracle() cannot be repointed. A different oracle would need a new operator.
   - Live check: eth_call NegRiskOperator.oracle().

5. DELAY_PERIOD is the constant 0 at repo HEAD (NegRiskOperator.sol:51).
   - With 0, resolveQuestion (permissionless) can run as soon as UMA reports, so an admin flag must land before that call.
   - Live check: eth_call DELAY_PERIOD() on 0x71523d0f….

6. v1 neg-risk: a second YES report reverts (MarketAlreadyDetermined; README:27). That question stays unresolved and its YES/NO stay unredeemable until an admin emergency-resolves it. Treat a market with a disputed or second "winner" as capital lock-up risk.

7. v2 resolution details (REFS/polymarket-v2-external/src/oracle/libraries/OptimisticOraclePayoutLib.sol and docs/oracle.md:184-188):
   - v2 binary conditions can pay fractionally: UMA P3 (0.5e18) maps to 500000/1e6, i.e. 50/50.
   - The OracleAggregator also supports an "atomic NegRisk" request type: a single NUMERICAL request whose result is a winner index < arity. Under this design Other cannot be chosen by an atomic request; Other wins only by derivation once all real conditions resolve NO through incremental reports.
   - In atomic mode, cross-condition inconsistency inside an event is impossible by construction.
   - OracleAggregator has a global pause (whenUnpaused on reportResult/resolveResult/finalize) and a per-event marketPaused that blocks finalize only (docs/oracle.md:318-327).

8. v2 migration is opt-in but available. BinaryModule/NegRiskModule migratePositions(legacyConditionIds sorted ascending, outcomeIndices, amounts) is permissionless once a creator has registered the legacy condition or event (prepareMigrationCondition / prepareMigrationEvent; docs/migration.md).
   - It needs CTF setApprovalForAll to the module. This explains why the SDK approves BinaryModule and NegRiskModule on CTF.
   - Migrated neg-risk events also get a synthetic Other, which has no legacy mapping and is derived only.
   - A migrated winning result is not bridge-exported until every real condition has a stored result.

9. In v2, pUSD has a MINTER_ROLE: modules mint pUSD on merge/redeem and burn it on split (CollateralToken.sol:135-144; BaseModule.sol:205-250). So v2 position collateral is pUSD supply that gets burned and re-minted, not USDC held per condition. pUSD solvency rests on the vault plus module correctness and upgradeable proxies (UUPS on CollateralToken, PositionManager, Router and modules, owner-controlled via _authorizeUpgrade).

10. The v2 implementation addresses differ between READMEs. polymarket-v2-external lists the CollateralToken impl as 0xCe84E053…; ctf-exchange-v2 lists 0x6bBCef9f…. This is consistent with the pUSD proxy having been upgraded at least once. Monitor Upgraded events on 0xC011a7E1….

11. New incident (May 22, 2026): about $520K was drained from addresses tied to Polymarket's UMA CTF adapter operations on Polygon. Polymarket attributed it to a compromised internal top-up wallet key, and said user funds and resolutions were unaffected (theblock.co/post/402327; forklog.com/en/polymarket-confirms-private-key-compromise/). This is relevant to admin and operational-key trust assumptions in resolution.

12. Native USDC accepted by pUSD: not found in any ref. CollateralToken exposes immutable USDC() and USDCE() getters (CollateralToken.sol:50-53). Settle with eth_call. The likely value, 0x3c499c54…3359, is unverified.

13. The v2 cutover date remains unconfirmed by primary sources. Web sources only say "tentatively starting November 2" (forklog; docs.polymarket.com/migrate/polymarket-v2/overview). Branch on Gamma market.version at runtime, never on date.

## Open questions (need a live check)

- Did Protocol V2 actually start creating all new markets on 2026-11-02? Check: fetch recent Gamma events and inspect the market `version` field, and look for recent RouterPositionSplit or PositionConverted logs on Router 0x1212…2600 or NegRiskModule 0x2000…8933.
- Live feeBips of Polymarket v1 neg-risk markets (believed 0). Check: eth_call NegRiskAdapter.getFeeBips(marketId) on a sample of active neg-risk markets.
- DELAY_PERIOD of the deployed NegRiskOperator 0x71523d0f… (repo HEAD has 0, docs say 1 hour). Check: eth_call DELAY_PERIOD(). Also check whether a new operator was deployed for newer markets via getOracle(marketId) on recent markets.
- Are the current collateral adapters (0xAdA100Db…, 0xadA20056…) running the same code as the ctf-exchange-v2 repo (pause semantics, pUSD wrapping in convert)? Check: verified source on Polygonscan.
- Is the v2 synthetic 'Other' YES position tradable on the CLOB (needed to close a YES basket with horizontalMerge), and is 'Other' quoted at all? Check: Gamma v2 event payloads and CLOB books for the Other positionId.
- Which UMA adapter address is the oracle for current v1 binary markets (docs list 0x6A9D2226…; another at 0xCB182285… is labelled 'Optimistic Oracle'), and which one does NegRiskOperator.oracle() return? Check: eth_call NegRiskOperator.oracle() and recompute conditionId from Gamma questionID with each candidate oracle.
- Current proposer bond, reward and liveness on Polymarket UMA requests (the $750 / 2h figures come from third parties). Check: read QuestionData via UmaCtfAdapter.getQuestion(questionID) or OOv2 request data for recent markets.
- Relayer limits that apply to a Relayer API key (as opposed to a builder key), and whether merge, convert and redeem calls are allowed through the relayer for Deposit wallets. Check: docs.polymarket.com/trading/gasless with network access, or a test call to /relay-payload.
- Native USDC address accepted by pUSD. Check: eth_call CollateralToken.USDC() and USDCE() on 0xC011a7E1….
- In v2, are split/merge/convert ever blocked (e.g. PositionManager or module pause, or the Router owner upgrading)? There is no pause in the Router or BaseModule source I read, but the proxies are upgradeable. Check: monitor the Upgraded events of the proxies.
