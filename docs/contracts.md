# Module contracts

A reference of the interfaces between APAB's modules: the public classes and functions of each
package, what they promise, and how they fail. Extending an interface (new keyword arguments or
fields with defaults) keeps the modules that use it working; changing one breaks them. The code is
Python 3.11+ with type hints throughout and `from __future__ import annotations`.

Facts about Polymarket come from `docs/research/*.md`. Where that research is uncertain, the code
fails closed (skips the market, marks the book dirty or refuses to trade) and carries a
`# VERIFY-LIVE:` comment describing the live check that would settle it.

## Shared

* `apab.models`: `Market`, `Event`, `Level`, `BookSnapshot`, `Relationship*`, `LegPlan`,
  `Opportunity`, `Settlement`, `Fill`, `ExecutionResult`, `ExecutionStatus`, `Position`,
  `PositionStatus`, `Outcome`, `Side`. Notable fields:
  * `Market.resolution_status` (Gamma `umaResolutionStatus`, lower-case) and
    `Market.v2_resolution_status` (Gamma `resolutionStatus`: inactive / active / resolved).
    `Market.in_resolution` is True when the UMA status is not ""/"requested" OR the V2 status is
    not ""/"active"; `Market.tradeable` requires `not in_resolution`.
  * `Market.neg_risk_fee_bips`: Gamma `negRiskFeeBips`, int in [0, 10000]: the larger of the
    market's and the event's value, 0 when neither is present; a present but invalid value (not a
    whole number in [0, 10000]) is 10000 (`MAX_NEG_RISK_FEE_BIPS`: the convert fee is unknown).
  * `Opportunity.cost_at_limits: float | None`: USDC the basket costs if every leg fills
    entirely at its limit price, fees included (set by the detector).
  * `ExecutionResult.state_unknown: bool`: an order's fate is unknown: reconcile before trading.
  * `Market.clarifications: tuple[str, ...]` (default `()`): the clarifications Polymarket
    published for the market (Gamma `/market-clarifications`), oldest first, each as
    `gamma.parse_clarifications` renders it: part of its rules. Not in the event listing: stored
    by `catalog.refresh_clarifications` / `Database.set_market_clarifications`, kept by catalog
    upserts.
* `apab.config`: `Settings` (+ sections), `load_settings`.
  Validation: `polymarket.ws_pong_timeout_s > ws_ping_interval_s` (default ping 1.0 s),
  `ws_ping_interval_s * 1000 < strategy.max_book_age_ms`, and `execution.mode = "paper"` (the
  only mode: any other value fails with "this public release contains no live-trading code"); a
  config that breaks any of them is an "invalid config" error. `risk.daily_loss_limit_usd` must
  be a finite number > 0 (0, negative, NaN and infinity are rejected at load; see
  `risk.daily_loss_limit_error` for Settings that skipped the validator). `general.log_level` must
  be a level name `logging` knows (`LOG_LEVELS`: DEBUG, INFO, WARNING, ERROR, CRITICAL; any case,
  stored upper case; `log_level_name`), and the CLI checks `--log-level` the same way (exit 2,
  the value not repeated). Validation errors name
  the offending key and error type but never quote the value (`hide_input_in_errors`: it could
  be an API key). `load_settings(path)` resolves a relative `general.data_dir` /
  `general.db_path` against the directory of the file's path as given (a symlinked config keeps
  its data next to the link) and expands `~`; absolute paths and `:memory:` are kept, and
  `Settings()` without a file keeps the defaults relative to the current directory.
* `apab.logic.dsl`, `apab.logic.states`: `enumerate_states(aliases, constraints, max_states=
  DEFAULT_MAX_STATES (20 000), *, shared: WorkBudget | None = None) -> StateSpace`
  (`payoff_vector(alias, outcome)`, `forced()`, `is_unconstrained()`).
  `TooManyStates` (a `StateSpaceError`) is raised for more than `max_states` worlds, for a
  search that would exceed a deterministic budget of `WORK_PER_STATE` (2 500) x `max_states`
  constraint-node evaluations ("the constraints take too long to enumerate; simplify the
  relationship"), and for a search deeper than the recursion limit (about a thousand markets).
  `WorkBudget(remaining)` is work several enumerations share: each charges what it did (at most
  what it was allowed), and `WorkBudgetExhausted` (a `TooManyStates`) means it ran out before
  this search reached its own bound: no answer for that relationship.
  `dsl.parse_constraint` raises `DSLError("constraint is nested too deeply")` instead of
  `RecursionError`;
  `dsl.node_count(node)` bounds the nodes one `evaluate` visits.
* `apab.storage.db.Database(path, *, busy_timeout_ms=5000)`: catalog, relationships,
  opportunity windows, executions, positions, LLM usage, discovery bookkeeping, `utc_now_iso()`.
  Also: `busy_timeout(ms)` (context manager: another busy timeout for one block),
  `mark_market_closed(condition_id) -> bool` (a market the feed reported resolved: it sets
  `resolved_by_feed` in the market's JSON, and `upsert_markets` never reopens such a market, so
  it stays closed across catalog syncs and restarts even while Gamma still lists it open),
  `positions_for_execution(execution_id)`, `list_opportunities(limit=100, relationship_id=None, status=None)`,
  `relationships_for_event(event_id)`, `forget_seen(key) -> bool`, `clear_seen(prefix="") -> int`,
  `set_relationship_status(rel_id, status, approved_by=None, note=None)` (KeyError for an unknown
  id; the status note it appends carries no `by`, so discovery treats such a suspension as a
  person's hold), `get_kv(key, default=None)` / `set_kv(key, value)`,
  `set_market_clarifications(condition_id, clarifications) -> bool` (False for an unknown market).
  Verdict templates (table `verdict_templates`, see `apab.discovery.templates`):
  `get_verdict_template(key) -> dict | None` (its `data` parsed, `conflict` a bool),
  `put_verdict_template(key, verdict, relationship_id, verifiers, data)` (insert or replace;
  verdict must be "valid" or "invalid" (`VERDICT_TEMPLATE_VERDICTS`), verifiers an int >= 0, else
  ValueError and nothing written; a replaced row keeps its `created_at` and its conflict flag
  (a conflict is sticky and never cleared by a put)), `store_verdict_template(key, verdict,
  relationship_id, verifiers, data, disagreement_note) -> str` (how the pipeline writes a
  complete automated verdict: one `BEGIN IMMEDIATE` transaction; "inserted" when the key was
  free, "refreshed" when the stored verdict is the same (relationship, verifiers, data
  replaced), "conflict" when the stored template is in conflict already (nothing written),
  "disagreed" when it holds the other verdict, e.g. written by another process while this
  verdict's verifiers ran: the stored verdict is kept, the template flagged in conflict and
  {at, note} appended to `data["conflicts"]`; validation and ValueError as put),
  `mark_verdict_template_conflict(key, note) ->
  bool` (conflict = 1, appends {at, note} to `data["conflicts"]`; False for an unknown key),
  `verdict_template_stats() -> dict` (total, valid, invalid, conflict, usable).
* `Market.created_at: str | None` (last field): when the market was created: Gamma market
  `createdAt`, else `startDate` (when trading was enabled, slightly later). None when unknown; a catalog upsert keeps a stored value when the new copy has none. It
  is never part of `rules_text`, rules fingerprints or candidate-group keys.
  `save_relationship(rel, *, expected_updated_at=None, insert_only=False) -> bool` inserts or
  replaces a relationship (its market list included) and returns True when saved; it is a
  compare-and-set with `expected_updated_at` (the `updated_at` of the row the caller read: the
  row is replaced only while it is still that version, and every save changes it) or `insert_only`
  (written only while no row has the id); when refused nothing is written and it returns False.
  `close_position(id, exit_value, reason) -> Position | None` returns None (and
  `update_position_holdings(...) -> bool` returns False) when the position is no longer open;
  the caller must then not book anything.
* `apab.storage.journal`: `ExecutionJournal(path)` (`append`, `entries`, `unconfirmed(mode=None)`;
  append-only `<data_dir>/execution-journal.jsonl`, `EXECUTION_JOURNAL_FILENAME`), shared by the
  monitor (executions) and `PositionManager` (exits, resolution payouts): every booking is a
  `pending` line (`kind`: `execution`, also when absent, `exit` or `resolution`) before the
  database is touched, then `recorded` (or `failed`). A `pending` line that cannot be written
  raises `OSError` and is counted (`pending_failures`, `last_error`), so the monitor can stop
  trading after completing that booking. `unappendable() -> str | None` says why lines cannot be
  appended to the existing file now (it only opens it for appending; None also when the file
  does not exist yet). `write_with_retries(db, fn, *args, what,
  busy_ms=CRITICAL_BUSY_MS, delays=DB_RETRY_DELAYS_S, sleep=asyncio.sleep)` runs a database write in
  a worker thread under `db.busy_timeout(busy_ms)` and retries it on `sqlite3.OperationalError`
  after each delay (1 s per attempt, about 40 s in all), then raises.

## `apab.arb.solver`

```python
LadderLevel(price, size, unit_value, limit_value=nan)  # unit_value: USDC per share paid (asks, fees in) /
                                              # received (bids); limit_value: a share's worst case for an order
                                              # limited at this price (asks: ladders.worst_buy_cost; nan: unit_value)
TokenInput(token_id, alias, outcome, condition_id="", asks=(), bids=(), min_order_size=0.0,
           size_step=0.01, max_buy_shares=None, min_buy_notional=0.0)
def optimize(space, tokens, holdings=None, budget=0.0, allow_buys=True, allow_sells=False,
             time_limit_s=0.2, min_improvement=1e-6, *, min_roi=0.0, min_edge=0.0,
             dominate=False) -> Plan | None
def find_entry(space, tokens, budget, time_limit_s=0.2, min_profit=1e-6, *,
               min_roi=0.0, min_edge=0.0) -> Plan | None
def limit_unit_values(levels, *, buy: bool) -> list[float]
def walk_ladder(levels, shares) -> tuple[float, float, list[Level]]
def evaluate_holdings(space, tokens, holdings) -> np.ndarray
def void_stress(space, tokens, holdings) -> float
Plan(legs, cost, proceeds, final_holdings, worst_case_payout, best_case_payout, worst_case_value,
     baseline_value, improvement, payout_by_world, solver_status)   # "optimal" | "time_limit" | "heuristic"
     .buys .sells .cost_at_limits .proceeds_at_limits .worst_case_value_at_limits
TradeLeg(token, side "BUY"|"SELL", shares, value, limit_price, levels, worst_value)
```

Every returned plan satisfies the **limit-safety invariant**: each leg is one limit order at
the deepest level it walks, and even if every leg fills entirely at its limit price
`worst_case_value_at_limits - baseline_value >= min_improvement` (for an entry: guaranteed profit
at limit prices >= `min_profit`) and `cost_at_limits <= budget`. A plan never sells a token
together with buying the other outcome of its market (same alias) or the token itself.
`TradeLeg.worst_value`: USDC paid (BUY, fees included) or received (SELL, net of fee) in the
worst case of an order limited at `limit_price`: a SELL every share at the limit; a BUY its
whole `shares·L` plus the highest fee per share between the ladder's best ask `b` and `L` on the
`shares·L/b` shares a price-improved fill may receive (`LadderLevel.limit_value`, from
`ladders.worst_buy_cost`; `L + fee(L)` when the order only takes the best level, `L` fee-free).
`dominate=True` (exits held for a resolving member) also requires the plan at limit prices to
beat the current holdings by `min_improvement` in every world, not only the worst one. `min_roi` / `min_edge` are entry-only ratio constraints
(ValueError with holdings or sells). `time_limit_s` bounds the LP and the MILP together.

## `apab.polymarket.gamma`: catalog REST client

```python
class GammaClient:
    def __init__(self, base_url: str, timeout_s: float = 15.0, max_rps: float = 5.0,
                 transport: httpx.AsyncBaseTransport | None = None, ...): ...
    legacy_fallbacks: int     # listings served by the deprecated offset endpoints so far
    async def aclose(self) -> None
    async def iter_events(self, *, closed: bool = False, limit: int = 100,
                          **filters) -> AsyncIterator[dict]     # keyset pagination (/events/keyset)
    async def get_event(self, event_id: str) -> dict | None
    async def get_markets(self, *, condition_ids: Sequence[str] = (), **filters) -> list[dict]
    async def get_clarifications(self, market_ids: Sequence[str]) -> list[dict]   # /market-clarifications

def parse_event(raw: dict) -> tuple[Event, list[Market]]      # pure; skips (never guesses) bad markets
def parse_market(raw: dict, event_raw: dict | None = None) -> Market | None
def taker_delay_ms(raw: dict) -> int    # max(takerDelayMs, secondsDelay*1000); unparseable -> UNKNOWN_TAKER_DELAY_MS
def parse_clarifications(rows: Sequence[Any], market_id: str = "") -> tuple[str, ...]   # -> Market.clarifications
INVALID_FEE_EXPONENT = -1.0             # fee-enabled market without a usable schedule
```
`get_clarifications` asks one market id at a time (offset paging) and fails closed: a 404, an
empty body or a response that is not a list of objects raises `ApiError`, never "no
clarifications". `parse_clarifications` keeps every row except `failed` / `cancelled` ones
(`pending`, `queued`, `success` and unknown or missing states count), ignores rows naming
another market and rows without content, orders them by `createdAt` then `id`, keeps a repeated
content once and renders each as "<day of createdAt>: <content, whitespace collapsed>"; a row
that is not an object raises `ValueError`. VERIFY-LIVE: the row shape and plain-array response
come from the official TS client, not a live response.
`parse_market` must: json-decode string-encoded arrays; take token ids from `clobTokenIds`
(v1) or `positionIds` (v2) according to `version` (reject unknown versions); map tokens by
outcome label ("Yes"/"No", case-insensitive) and return None if the market is not a clean
binary Yes/No market; set `tradeable` inputs (`closed`, `enableOrderBook`, `acceptingOrders`;
note `active` is NOT a tradability signal); copy fee schedule, tick size, min order size,
negRisk fields (`negRisk`, `negRiskMarketID`, `negRiskOther`, `negRiskFeeBips`, see `Market.neg_risk_fee_bips`; augmented flag
from the event), `questionID`, both resolution statuses, end date, rules text (`description`).
Fee parsing fails closed: a fee-charging market whose schedule has no rate, or a positive rate
with a missing / negative / non-numeric exponent, gets `fee_exponent = INVALID_FEE_EXPONENT`, so
`FeeSchedule.for_market` raises and every caller skips the market (the CLOB cross-check can fill
it in). Pagination: a keyset page that is empty but carries a cursor does not end the listing;
an offset-endpoint 404 after page 0 raises `ApiError(404)`. Every HTTP client uses
`httpx.AsyncClient` with an injectable `transport` so tests use `httpx.MockTransport`; retries
with backoff on 429/5xx; client-side rate limiting (token bucket at `max_rps`).

## `apab.polymarket.clob`: public CLOB REST client

```python
@dataclass
class ClobMarketInfo:
    condition_id: str; tick_size: float; min_order_size: float; neg_risk: bool
    fee_rate: float; fee_exponent: float; fee_taker_only: bool; accepting_orders: bool
    tokens: dict[str, str]            # outcome label (upper-case) -> token id
    raw: dict = {}                    # the record as received (not in the repr)
    def token_for(self, label: str) -> str | None

class ClobPublicClient:
    def __init__(self, base_url: str, timeout_s: float = 15.0, max_rps: float = 5.0,
                 transport: httpx.AsyncBaseTransport | None = None, ...): ...
    async def aclose(self) -> None
    async def get_book(self, token_id: str) -> BookSnapshot | None
    async def get_books(self, token_ids: Sequence[str]) -> dict[str, BookSnapshot]  # POST /books, chunked
    async def get_market_info(self, condition_id: str) -> ClobMarketInfo | None    # /clob-markets/{id}; 404 -> None
    async def get_prices_history(self, token_id: str, *, interval: str = "1w",
                                 fidelity_min: int = 60) -> list[tuple[int, float]]
    async def server_time(self) -> int

def parse_book(raw: dict, received_mono: float) -> BookSnapshot
def parse_market_info(raw: dict, condition_id: str | None = None) -> ClobMarketInfo | None
```
`parse_book` sorts levels itself (REST returns bids ascending and asks descending, best LAST),
drops zero sizes, merges duplicate prices, parses numeric strings (including ".48").
`/clob-markets` fee data `fd = {r, e, to}`: absent `fd` = fee-free; a missing `r` / `e` inside
`fd` reads as 0 (as in the official SDKs; e = 0 is the most expensive reading and is valid).

## `apab.polymarket.reconcile`: catalog vs CLOB cross-check

```python
async def reconcile_markets(clob: MarketInfoSource, markets: Iterable[Market] | Mapping[str, Market],
                            *, concurrency: int = 8, log_problems: bool = True) -> dict[str, str]
def apply_market_infos(markets, infos: Mapping[str, ClobMarketInfo | None | BaseException]) -> dict[str, str]
def market_info_problem(market: Market, info: ClobMarketInfo) -> str | None
def merge_fee_schedule(market: Market, info: ClobMarketInfo) -> bool          # in place
NOT_CHECKED = "not checked against the CLOB yet"
```
`reconcile_markets` fetches one record per condition id (bounded concurrency) and returns
`{condition_id: problem}` for the markets that must NOT be traded: fetch error or no record
(fail closed), token ids not exactly the catalog's two, YES/NO labels on the wrong tokens,
negRisk mismatch, unusable CLOB fee data. Every other market gets the merged fee schedule in
place: the larger rate with the smaller exponent (bounds both schedules at every price); a CLOB
"no fee" never drops a Gamma fee; an unusable Gamma schedule is replaced by the CLOB's.
`apply_market_infos` is the synchronous half for records fetched earlier (missing ->
`NOT_CHECKED`). Callers never persist the result: problems are in-memory exclusions (do not put
them into `Market.tradeable` in the database: discovery counts tradeable markets).

## `apab.polymarket.books`: local order books

```python
class OrderBookStore:
    def __init__(self, clock: Callable[[], float] = time.monotonic): ...
    def apply_snapshot(self, token_id: str, bids: Iterable[tuple[float, float]],
                       asks: Iterable[tuple[float, float]], exchange_ts_ms: int | None = None,
                       tick_size: float | None = None, min_order_size: float | None = None,
                       book_hash: str | None = None, mark_alive: bool = True) -> None
        # REPLACES the book, clears dirty; mark_alive=False for REST snapshots (which never
        # clear the "feed disconnected" state of mark_feed_down)
    def apply_level(self, token_id: str, side: Side, price: float, size: float,
                    exchange_ts_ms: int | None = None) -> None     # size is the NEW TOTAL (0 removes)
    def mark_dirty(self, token_id: str, reason: str) -> None        # unusable until next snapshot
    def mark_feed_alive(self, token_ids: Iterable[str]) -> None     # PONG / any frame on the feed
    def mark_feed_down(self, token_ids: Iterable[str]) -> None      # disconnect: dirty until the feed's own snapshot
    def mark_validated(self, token_ids: Iterable[str]) -> None      # a REST audit confirmed the book
    def get(self, token_id: str) -> BookSnapshot | None             # copy; None if unknown
    def get_fresh(self, token_id: str, max_silence_ms: float) -> BookSnapshot | None
        # None unless: snapshot present, not dirty, and feed alive within max_silence_ms
    def silence_ms(self, token_id: str) -> float | None
    def update_age_ms(self, token_id: str) -> float | None          # informational: since its own data confirmed it
    def tokens(self) -> set[str]
    def add_listener(self, fn: Callable[[str], None]) -> None       # called with token_id on change
    def set_tick_size(self, token_id: str, tick_size: float) -> None
    def is_dirty(self, token_id: str) -> bool
    def forget(self, token_ids: Iterable[str]) -> None
```
Freshness is "the feed carrying this token is alive and the book is consistent", not "the book
changed recently" (quiet books are valid). Only WebSocket traffic makes a book fresh: REST
snapshots heal books (`mark_alive=False`) but never vouch for the feed. After `mark_feed_down`
(also for a token that has no book yet) a book is usable only once the feed's own snapshot of it
arrives (`apply_snapshot(..., mark_alive=True)`): a REST snapshot meanwhile replaces the levels
but keeps the "feed disconnected" state, so the reconnected connection's first frame (another
asset's book, a PONG) cannot vouch for a REST copy. Other dirty reasons (a gap, a failed mirror
check) are healed by any snapshot, REST included.

Per-asset update age (`update_age_ms`, exposed by `Monitor.status()["book_update_age_ms"]`) is
informational only and never gates trading: Polymarket's market channel sends an asset's updates
only when its book changes, so a healthy quiet book ages without bound while its connection keeps
answering PONGs; a "max update age" gate would reject exactly those books. An asset whose updates
stall while its connection keeps answering is healed by the periodic REST resync within
`rest_resync_interval_s` (`apply_rest_book` replaces a book that differs and resets the age of one
that matches via `mark_validated`), so ages far beyond that interval point at a failing resync.

## `apab.polymarket.ws`: WebSocket market feed

```python
def parse_frame(text: str) -> list[dict]          # object | array | "PONG" | "NO NEW ASSETS" -> events
class MarketFeed:
    def __init__(self, url: str, store: OrderBookStore, *, max_assets_per_connection: int = 200,
                 ping_interval_s: float = 1.0, pong_timeout_s: float = 30.0,
                 connect: Callable[..., Any] | None = None,    # injectable for tests (websockets.connect)
                 on_event: Callable[[dict], None] | None = None, ...): ...
    async def run(self) -> None                    # until cancelled; shards, reconnects with backoff
    async def set_assets(self, token_ids: Iterable[str]) -> None   # add/remove on open connections
    def stats(self) -> dict[str, Any]
```
Handles `book` (replace), `price_change` (route each `price_changes[]` entry by its own
`asset_id`; missing size -> mark dirty, never treat as 0), `tick_size_change`,
`last_trade_price`, `new_market` / `market_resolved` (forwarded to `on_event`), text frames.
Sends text `PING` every `ping_interval_s`; each PONG keeps the books of a quiet connection fresh;
no frame within `pong_timeout_s` -> reconnect. On disconnect calls `store.mark_feed_down` for
that shard's tokens; after reconnect the initial dump re-snapshots. Added assets fill
connections in the order given (the monitor passes each market's YES and NO token together).

## `apab.arb.fees`, `apab.arb.ladders`, `apab.arb.detector`

```python
# fees.py
@dataclass(frozen=True)
class FeeSchedule:
    rate: float = 0.0; exponent: float = 1.0; taker_only: bool = True
    @classmethod
    def for_market(cls, m: Market) -> FeeSchedule        # zero schedule if not fees_enabled;
                                                          # ValueError for an unusable schedule
    def taker_fee_per_share(self, price: float) -> float  # rate * (price*(1-price))**exponent
    def taker_fee(self, price: float, shares: float) -> float

# ladders.py
MIRROR_TOL = 1e-6
def ask_ladder(book: BookSnapshot, fees: FeeSchedule, *, max_price: float,
               max_levels: int) -> list[LadderLevel]      # unit_value = price + fee; limit_value =
                                                          # worst_buy_cost(fees, price, 1, best ask)
def worst_fee_per_share(fees, low, high) -> float         # highest fee per share on [low, high] (peak 0.5)
def worst_buy_fee(fees, limit_price, shares, best_price=None, *, received=None) -> float
    # most fee a FOK BUY can be charged: worst_fee_per_share(best, limit) on every share received
    # (default shares*limit/best: its whole makerAmount at the best ask); inf if best <= 0
def worst_buy_cost(fees, limit_price, shares, best_price=None, *, received=None) -> float
    # shares*limit + worst_buy_fee: THE worst-case BUY cost (solver limit values, detector
    # cost_at_limits, executor limit_cost / _leg_cost_bound, paper booking); fee-free: shares*limit
def bid_ladder(book: BookSnapshot, fees: FeeSchedule, *, min_price: float = 0.001,
               max_levels: int) -> list[LadderLevel]      # unit_value = price - fee
def book_inconsistency(yes: BookSnapshot | None, no: BookSnapshot | None, tol=MIRROR_TOL) -> str | None
def build_token_inputs(rel: Relationship, markets: Mapping[str, Market],
                       books: Mapping[str, BookSnapshot], settings: Settings, *,
                       include_bids: bool = False,
                       on_inconsistent: Callable[[Market, str], None] | None = None) -> list[TokenInput]
```
Use only each token's OWN book (YES and NO books are mirrored views of one book, claim 4
of `docs/research/clob-rest-api.md`; never add complement-derived liquidity). Markets that are not tradeable, that delay taker
orders at all (`Market.taker_delay_ms` != 0, whatever `strategy.max_taker_delay_ms` says: no
gateway fills an order there, see `OrderGateway.fills_delayed_orders`), whose fee schedule
is unusable (warned once per market) or whose books fail `book_inconsistency` (a crossed book,
best asks YES+NO < 1, best bids YES+NO > 1; `on_inconsistent` is called) contribute no tokens;
their alias still exists in the state space. A held token on a delayed market is therefore
never sold by an exit; the exits value it at its worst case.

```python
# detector.py
@dataclass
class Evaluation:
    opportunity: Opportunity | None
    reason: str                 # "ok" or why nothing is tradeable (for logs/metrics)
    plan: Plan | None = None    # raw solver plan (also when gates reject it)

class RelationshipEvaluator:
    def __init__(self, rel: Relationship, markets: Mapping[str, Market], settings: Settings): ...
    rel: Relationship; space: StateSpace; markets: Mapping[str, Market]
    token_ids: set[str]         # both tokens of every tradeable market
    def evaluate(self, store: OrderBookStore, *, budget: float, now_mono: float, now_ms: int,
                 book_view: Callable[[str, BookSnapshot], BookSnapshot] | None = None) -> Evaluation
        # book_view lets paper trading subtract liquidity it already "consumed" (PaperGateway.view)
def classify_settlement(rel: Relationship, markets: Mapping[str, Market], plan: Plan) -> Settlement
```
Gates (all from `settings.strategy`): fresh books for every token with a ladder; markets
tradeable; hard gates: none ending within `exclude_ending_within_minutes`, walked profit >=
`min_profit_usd`, **profit at limit prices** (`guaranteed_payout - cost_at_limits`) >=
`min_profit_usd` ("profit at limit prices X < min_profit Y"), positive payout, and the lock-up
gates (known resolution date, `max_days_to_resolution`); then the ratio gates (roi, edge, and
the annualised return where the lock-up gates apply). The lock-up gates apply to `RESOLUTION`
baskets and also to `MERGE` / `CONVERT` unless `execution.onchain_settlement` is True (the
paper what-if). A plan
that fails only a ratio gate is re-solved (at most twice) with the ratios as constraints.
`classify_settlement` returns `RESOLUTION` instead of `CONVERT` when any market of the partition
has `neg_risk_fee_bips > 0`. Inconsistent books are marked dirty (`store.mark_dirty`). The
opportunity records `void_stress`, `cost_at_limits` and `profit_at_limits` in its notes.

## `apab.discovery`

```python
# catalog.py
@dataclass
class CatalogStats:
    events: int; markets: int; skipped_markets: int; neg_risk_events: int; skipped_events: int
    retired_markets: int; retired_events: int; complete: bool; legacy_fallback: bool; errors: list[str]
    clarifications: ClarificationRefresh | None = None   # members' refresh (None: gamma cannot fetch them)
async def sync_catalog(db: Database, gamma: GammaClient, *, max_events: int | None = None,
                       batch_events: int = 50, page_limit: int = 100) -> CatalogStats
    # unlisted markets/events are retired (closed) only after a COMPLETE listing: no error, no
    # max_events cut-off, non-empty, and not from the legacy offset endpoints (legacy_fallback);
    # a market the feed reported resolved (Database.mark_market_closed) is never reopened; upserts
    # keep stored clarifications. Then refresh_clarifications(pipeline.rules_checked_members(db))
    # when gamma has get_clarifications; its failures are added to errors (after `complete` was
    # decided). `apab catalog sync` runs check_rules_changes when events were listed or a
    # clarification changed, and prints its suspensions even when the listing failed.
@dataclass
class ClarificationRefresh:
    checked: list[str]            # condition ids whose clarifications were fetched
    changed: list[str]            # ... and differed from what was stored (now stored)
    failed: dict[str, str]        # condition id -> why unknown (what was stored is kept)
async def refresh_clarifications(db, gamma, condition_ids, *,
                                 max_consecutive_failures=MAX_CONSECUTIVE_CLARIFICATION_FAILURES  # 3
                                 ) -> ClarificationRefresh
    # one Gamma request per market (by its Gamma id); stores those that differ
    # (Database.set_market_clarifications), which changes the market's rules fingerprint. Fails
    # closed per market (an HTTP error, a 404, an unexpected response, a market unknown to the
    # catalog or without a Gamma id): kept as stored and listed in `failed`, so callers must not
    # analyse it and must keep relationships using it out of trading. After that many failed
    # requests in a row the rest are listed as failed without a request. Never raises for one market.

# negrisk.py
def build_negrisk_relationships(db: Database, settings: Settings) -> list[Relationship]
    # one NEGRISK_PARTITION per negRisk event with >= 2 tradeable markets; saves them (idempotent:
    # stable id from event id + sorted condition ids; a changed market set creates a new id and
    # retires the old). Constraint: at_most_one(all questions) for v1 (at-least-one is NOT
    # enforced on-chain and questions can be added); exactly_one(all real + Other) for v2 events
    # where every member including Other is in the catalog. Activation per approval_mode. A new
    # id inherits a human SUSPENDED/REJECTED hold of the event's latest partition; a partition
    # retired because its event left the catalog (verification["retired_from"]) gets its status
    # back when the event returns. Status notes it writes carry by="auto:negrisk".

# candidates.py
@dataclass
class CandidateGroup:
    key: str                      # stable hash of member condition ids + rules text
    event_ids: list[str]; condition_ids: list[str]; score: float; reason: str
    kind: str = "intra_event"     # | "cross_event"
    similarity: float = 0.0; details: dict[str, float] = {}
def candidate_groups(db: Database, settings: Settings, *, limit: int, now=None,
                     similarity_threshold: float = 0.3, max_markets_per_group: int = 40,
                     include_seen: bool = False) -> list[CandidateGroup]   # best unseen groups first
    # per-event caps pick markets by soonest end date, then creation order (never by price)
def rules_text(m: Market, event_description: str = "") -> str   # question, rules, source, end date, event
    # text and, only when the market has any, its clarifications (so a market without
    # clarifications has the same text, fingerprint and group key as if they were not counted)
def rules_fingerprint(m: Market, event_description: str = "") -> str
def group_key(markets, events=None) -> str   # sha1 of the sorted condition ids + their rules_text

# llm.py
@dataclass
class LLMResult:
    data: dict; model: str; backend: str; input_tokens: int = 0; output_tokens: int = 0
    cost_usd: float = 0.0; raw_text: str = ""
class LLMError(RuntimeError): ...
class UsageLimitReached(LLMError): ...
class LLMAuthError(LLMError): ...
class LLMBackend(Protocol):
    name: str
    async def complete_json(self, *, system: str, prompt: str, schema: dict, model: str,
                            effort: str, purpose: str) -> LLMResult
class ClaudeCLIBackend: ...       # `claude -p --setting-sources ""` headless; subscription usage
    def child_env(self) -> dict[str, str]          # allow-list: PATH, HOME, locale, proxies, CA
                                                   # bundles, CLAUDE_CODE_OAUTH_TOKEN, CLAUDE_CONFIG_DIR
    async def auth_status(self) -> dict            # `claude --setting-sources "" auth status`
class AnthropicAPIBackend: ...    # anthropic SDK; pay-per-token
class FakeBackend: ...            # scripted responses for tests
def make_backend(settings: Settings) -> LLMBackend | None
def parse_json_reply(text: str) -> dict          # whole JSON or exactly one fenced block, else LLMError

# prompts.py: PROPOSER_SYSTEM, VERIFIER_SYSTEM, PROPOSAL_SCHEMA, VERDICT_SCHEMA,
#   build_proposer_prompt(group_markets, events=None)
#   build_verifier_prompt(rel, markets, events=None, event_markets=None)   # same event context
#       as the proposer; never the proposer's title; canonical constraints only
#   claimed_constraints(constraints) -> list[str]; MAX_LISTED_OTHER_MARKETS = 50
#   Each market's clarifications follow its rules, untruncated, oldest first, fenced as untrusted
#   CLARIFICATIONS; both system prompts say they are part of the rules and override the rules
#   text where they differ.

# pipeline.py
@dataclass
class DiscoveryReport:
    groups_examined: int; proposed: int; verified: int; activated: int; rejected: int
    llm_calls: int; errors: list[str]; usage_limit_reached: bool; budget_exhausted: bool
    duplicates: int; relationship_ids: list[str]; reverified: int; rules_changed: list[str]
    groups_reopened: list[str]    # suspended relationships whose candidate group was queued again
    clarifications_failed: dict[str, str]   # condition id -> why: its group was not analysed
    groups_by_tier: dict[str, int]; cost_usd: float; cost_by_tier: dict[str, float]
    day_cost_usd: float; cost_cap: str      # RUN_CAP / DAY_CAP when that cap stopped the run
    pending: int                  # verify_mode "on_demand": of `proposed`, saved PROPOSED
    proposer_runs: int            # proposer calls that returned a reply
    template_reused: int; template_audited: int; template_disagreed: int
    suspended_by_audit: list[str] # inheritors of a template found in disagreement, suspended
    # code ladders (discovery.code_ladders), at the start of the run; not in proposed / pending:
    ladder_families: int; ladders_saved: int; ladders_reproposed: int; ladder_duplicates: int
    ladders_held: int; ladders_check_failed: int; ladders_deferred: int
    ladders_deferred_by: dict[str, int]; ladder_ids: list[str]
async def run_discovery(db: Database, settings: Settings, backend: LLMBackend, *,
                        max_groups: int | None = None, gamma: ClarificationSource | None = None
                        ) -> DiscoveryReport
    # with gamma (`apab discover llm` passes its GammaClient): refresh_clarifications of
    # rules_checked_members first (failures go to errors), then check_rules_changes, then queue
    # the candidate group of every relationship the rules check suspended (now or earlier; not a
    # person's hold, nor a resolution-shortfall hold) for one more analysis; then (code_ladders)
    # ladders.build_code_ladders (no LLM call), before any cost-cap check, never fatal (an
    # exception goes to errors as "code ladders failed (...)"); then each group's markets'
    # clarifications are refreshed right before it is analysed; a failure skips the group without
    # marking it seen (retried by a later run; clarifications_failed). Without gamma the stored
    # clarifications are used. Never raises for backend failures (they fail one group). A result
    # for a relationship someone else saved meanwhile is not saved (compare-and-set on the row read
    # before the LLM calls, insert_only for a new one); errors gets "<id> changed while it was
    # being verified again (now <status>); this run's result (<status>) was not saved" or "<id>
    # was saved elsewhere meanwhile ...". The rules check runs with settings.strategy.max_states;
    # a RulesCheckNotSaved goes to errors (rules_changed = the ids it did suspend). The checks of
    # one proposer reply share a WorkBudget of REPLY_WORK_BOUNDS (2) x WORK_PER_STATE x max_states:
    # the proposals left when it runs out are not saved, errors gets "group <key>: <n> of <m>
    # proposal(s) not checked: ...", and the group is not marked seen (a later run retries it).
    # Each group: proposer_runs (bulk) / top_proposer_runs (top) calls with one prompt, unioned by
    # relationship id (of the copies of one id the most confident is processed (high > medium >
    # low, earliest run among equals) with every copy's edge_cases / risks merged in, first seen
    # first; PROPOSER_RUN is the run of the copy processed); seen only when every run succeeded; the call-budget and cost pre-checks
    # count every run plus (inline only) num_verifiers. verify_mode "inline": verified at once;
    # "on_demand": saved PROPOSED (report.pending); a re-proposal whose rules changed (or that
    # automation suspended) goes back to PROPOSED in place, compare-and-set, history kept.
def reverification_due(old, markets, events) -> str | None
    # why a stored relationship proposed again (LLM or code ladder) must be checked and verified
    # again: its members' rules / negRisk event market sets changed since it was checked, or
    # automation (rules check, template audit) suspended it; None (a duplicate) when it is
    # retired, a person's hold, or unchanged
def suspend_template_inheritors(db, key, note) -> list[str]
    # VERIFIED / ACTIVE relationships whose TEMPLATE_OF key is `key` -> SUSPENDED (compare-and-set;
    # status note "template audit disagreed: ...", TEMPLATE_SUSPENDED record); returns their ids
def template_suspended(rel) -> bool   # SUSPENDED by a template audit (verify.py queues it again)
def check_relationship(rel, markets, settings, *, event_markets=None, events=None,
                       work: WorkBudget | None = None) -> list[str]
    # deterministic checks; returns problems (empty = OK): DSL valid, aliases map to catalog
    # markets, state space feasible within max_states and its work budget ("state space: ...") /
    # not unconstrained / no forced aliases, markets open, >= 2 tradeable; negRisk: no claim that
    # rules out one of an event's questions winning while the relationship's other members of
    # that event resolve NO ("constraints rule out that X resolves YES ..."), and no "at least
    # one of these questions wins" claim unless they are the event's complete v2 outcome set
    # (event_markets must show it; this exemption covers that claim only). With events (event
    # id -> Event; discovery passes it): inside one cumulative_markets event, a member ending on a
    # later calendar day (UTC; a date-only end date names its day; daily rungs included) than
    # another must be able to resolve YES while that one resolves NO: a backwards ladder or an
    # equivalence across dates is a problem, judged on the worlds and end dates, never on alias
    # names; end dates on the same day, or timestamps less than 12 h apart even across UTC
    # midnight, are time-of-day noise (at most 10 backwards pairs are named, then '... and N more
    # pair(s)'). Aliases that repeat a market stop the checks before the enumeration (mapping
    # problems only), and a REJECTED row stores at most 50 problems. Members of different events are
    # left to the verifiers; end-date spread, resolution sources and 50-50 exposure are risk notes
    # only. With work, the enumeration charges that shared budget and WorkBudgetExhausted
    # propagates (not judged) instead of becoming a problem.
def check_rules_changes(db: Database, max_states: int | None = None) -> list[str]
    # suspends PROPOSED/VERIFIED/ACTIVE non-negRisk relationships whose logic may no longer hold
    # in the current catalog (see below); returns their ids. max_states: pass
    # settings.strategy.max_states (None: enumerate_states' default); the negRisk re-check
    # enumerates within it. Reads only list_relationships / get_relationship / get_markets /
    # get_event, writes only compare-and-set save_relationship calls, so a person's change saved
    # since the listing is kept: a suspension that loses the race decides again on the stored row
    # (left alone once no longer PROPOSED/VERIFIED/ACTIVE, else suspended with its status notes
    # kept); after three refused attempts the rest is checked and RulesCheckNotSaved(suspended,
    # unsaved) is raised (a RuntimeError: treat the check as not saved).
    # Call after every catalog sync and before loading relationships to trade.
def rules_changes(db: Database, max_states: int | None = None) -> dict[str, str]
    # read-only: relationship id -> the status note check_rules_changes would suspend it with now
    # (built on the same assessment; pass the same max_states); writes and logs nothing (the
    # monitor's dry run while the suspensions cannot be saved)
def rules_checked_members(db: Database) -> list[str]
    # sorted condition ids of the members of every relationship check_rules_changes covers: the
    # markets whose clarifications are refreshed before it
def settle_rules_change(db: Database, rel_id: str, max_states: int | None = None) -> bool | None
    # (max_states: as for check_rules_changes, so both see the same negRisk check problems)
    # call right after a person activated rel_id (Database.set_relationship_status): True when the
    # catalog is still in the state its RULES_CHANGE record holds, which is accepted (the new
    # baseline); False when it changed back or moved on, so the record is dropped and the baseline it
    # was verified on (or last accepted) governs again (the next check suspends it for any
    # difference, a later return of the recorded state included); None when there is nothing to settle, or
    # the row kept changing (the next rules check decides). Writes only a compare-and-set save.
def member_fingerprints(rel, markets, events) -> dict[str, str]
def negrisk_event_markets(rel, markets, events) -> dict[str, list[str]]
    # {event id: sorted condition ids}: Event.market_condition_ids + the members, for every
    # negRisk event the relationship has members of
def rules_baseline(db, rel) -> dict    # {RULES_FINGERPRINTS: ..., NEGRISK_EVENT_MARKETS: ...} from the
                                       # current catalog, as the pipeline records them (tests, migrations)
def auto_activation_blockers(rel, markets, verdicts, event_markets, events=None) -> list[str]
    # with events: two or more members of a cumulative event, one without an end date, keep it
    # VERIFIED ("... has no end date: the direction of the date ladder cannot be checked")
# Relationship.verification keys
RULES_FINGERPRINTS = "rules_fingerprints"; NEGRISK_EVENT_MARKETS = "negrisk_event_markets"
RULES_CHANGE = "rules_change"; ACCEPTED_PROBLEMS = "accepted_problems"
GROUP_REOPENED = "group_reopened"   # in RULES_CHANGE: when run_discovery queued the group again
RULES_CHANGED_NOTE = "rules changed"; RULES_UNKNOWN_NOTE = "rules not recorded"   # status note prefixes
AUTOMATION = "auto:discovery"; AUTO_ALL_APPROVER = "auto:auto_all"; LLM_SOURCE_PREFIX = "llm:"
PROPOSER_TIER = "tier"; PROPOSER_MODEL = "proposer_model"; PROPOSER_RUN = "proposer_run"
PROPOSER_RUNS = "proposer_runs"       # which run of how many proposed it
TEMPLATE_KEY = "template_key"         # its template key (recorded when verified with reuse on)
TEMPLATE_OF = "template_of"           # {key, relationship_id, verdict, verifiers, summary, at}: a
                                      # reused verdict: no verifier call of its own
TEMPLATE_AUDIT = "template_audit"     # {key, audit, template_verdict, template_relationship, verdict,
                                      # agreed, at}
TEMPLATE_SUSPENDED = "template_suspended"   # {at, key, note}; AUDIT_NOTE = "template audit disagreed"
# verify.VERIFIED_ON_DEMAND = "verified_on_demand": {at, queue, windows, peak_profit, duration_s, was}
# ladders.LADDER = "ladder": {slot, direction, comparator (list), values {alias: raw}, family,
#   creation_window {nested, created {alias: iso}, note} | None}
```
A verdict accepts only "valid" with more than low confidence and an empty counterexample. Under
`approval_mode = "auto_all"` a relationship becomes ACTIVE (`approved_by = AUTO_ALL_APPROVER`)
only with high-confidence, unhedged verdicts, full coverage of every negRisk event it touches and
an end date on every member of a cumulative event it has two or more members of; otherwise it
stays VERIFIED with `verification["auto_activation_blocked"]`. A proposal with problems is saved
REJECTED (`verification["checks"]["problems"]`), before any verifier call.

Every saved relationship records what it was checked against: `RULES_FINGERPRINTS` (each
member's rules, clarifications included) and `NEGRISK_EVENT_MARKETS` (the market set of each
negRisk event it has members of). `check_rules_changes` suspends (status note by `AUTOMATION`,
details in `verification[RULES_CHANGE]`: `at`, `note`, `aliases`, `events` {event: {added,
removed}}, `uncovered` {event: [condition ids]}, `problems` and the catalog's `fingerprints` /
market sets then) when:

* a fingerprint changed (a newly stored clarification included) or a member vanished
  (`rules changed: <aliases>`);
* a negRisk event's market set changed: a question added later may be an outcome the
  relationship does not cover (the note names the event and its new markets);
* the negRisk checks of `check_relationship` (one winner, no forced winner), run again on the
  current catalog, fail, or the worlds are too many or too costly to enumerate within the
  `max_states` the caller passes (`strategy.max_states`, as discovery checked them; None: the
  default 20 000) (`state space: ...; the negRisk check cannot be done`);
* `approved_by == AUTO_ALL_APPROVER` and one of its negRisk events lists an open market it does
  not cover (`uncovered`; auto_all required full coverage, so that market may have been added
  since), whether or not the market set was recorded, and also when that market is in the
  recorded set. The note: `negRisk event <id> (<title>): open market(s) it
  does not cover - <markets> (auto_all approved it as covering every open market of the event,
  so they may have been added since)`; a market reported as added is named there only;
* an LLM relationship (source `llm:...`) has no fingerprints: there is nothing to compare with,
  so it fails closed: fingerprints and market sets are recorded and it is suspended
  (`rules not recorded: ...`) until verified again or re-approved. Any other relationship without
  them gets the missing parts recorded without suspension.

A person's activation after the suspension (`apab rel approve` / `resume`, which call
`settle_rules_change`) accepts the catalog only while it is still in the state the record holds:
it becomes the baseline (problems accepted that way are kept in `ACCEPTED_PROBLEMS`), and a later
change suspends again. When the catalog has changed since, nothing is accepted: the record is
dropped and the verified baseline governs again. A rules check that finds a relationship
matching its baseline again drops a leftover record the same way, so a later return of the
recorded state is never taken as accepted. Saved relationships are date-checked again only
through a new verification (a change of their rules, end dates included, suspends them).

A discovery run that proposes a suspended (by `check_rules_changes`) or changed relationship
again verifies it again in place (`DiscoveryReport.reverified`). So that it is proposed again
even when its candidate group's key did not change (a question added outside a capped group, a
row without a recorded group key, a failed negRisk re-check), `run_discovery` forgets that group
(`Database.forget_seen` of `verification["group_key"]`) once per suspension
(`RULES_CHANGE[GROUP_REOPENED]`, saved compare-and-set). A person's suspension or rejection is
never queued again, nor is a suspension written by `PositionManager` for a resolution shortfall
(its status note has no `by`, so it counts as a person's hold).

### The discovery protocol (code ladders, verification on demand, verdict templates, benchmark)

```python
# prompts.py (notes; names = config.PROMPT_NOTES)
LIVE_NOW = "live_now"; OUTCOME_SETS = "outcome_sets"; SHARED_5050 = "shared_5050"
NOTES: dict[str, tuple[str, str]]          # name -> (proposer text, verifier text)
def proposer_system(notes=()) -> str       # PROPOSER_SYSTEM + the notes in a fixed order; no notes ->
def verifier_system(notes=()) -> str       #   exactly PROPOSER_SYSTEM / VERIFIER_SYSTEM; unknown name: error
def prompt_time(notes, now=None) -> datetime | None   # `now` (default: the current UTC time) only
                                           # when live_now is among the notes
build_proposer_prompt(group_markets, events=None, *, now=None)   # now: the user message starts
build_verifier_prompt(rel, markets, events=None, event_markets=None, *, now=None)  # with
                                           # "Current time: YYYY-MM-DD HH:MM UTC"; the system text never
                                           # holds a time (identical across calls)
format_market(...)                         # has a "created: <Market.created_at or unknown>" line

# candidates.py
def candidate_market(m: Market, settings: Settings) -> bool
    # tradeable, and taker_delay_ms == 0 when discovery.skip_taker_delayed: the markets candidate
    # groups (intra, cross, TF-IDF documents) and code ladders consider

# slots.py: value tokens of market text
@dataclass(frozen=True)
class Slot:
    kind: str            # NUMBER "number" | DATE "date" | TIME "time"
    start: int; end: int; raw: str
    value: float | None  # numbers: signed, scaled (k, m, b, t, million, ...); dates: ordinal of the
                         # date when its year is known, else None (slash and month-year dates: None)
    year: int | None = None; month: int | None = None; day: int | None = None
    unit: str = ""       # "$", "%", "c", "°", "°F", "°C", "bps", "ord" (ordinal) or ""
    sign: int = 0        # sign of the value: -1 / 0 / +1
def find_slots(text) -> list[Slot]   # non-overlapping, left to right: dates, then times, then numbers
                                     # (a date's or time's digits are never numbers); stock-index names
                                     # ("S&P 500") and tokens inside words ("COVID-19", "Q3") are not slots
def skeleton(text, slots=None) -> str      # each slot -> "⟨N⟩" / "⟨D⟩" / "⟨T⟩"; a literal "⟨" doubled
def infer_year(slot, reference_iso) -> Slot   # a date without a year gets the year nearest the
                                     # reference (a market's end date) within YEAR_WINDOW_DAYS (183); else
                                     # returned unchanged

# ladders.py: code ladders (no LLM)
SOURCE = "code:ladder"; LADDER = "ladder"; UP, DOWN, BY = "up", "down", "by"
DEFER_REASONS: dict[str, str]        # reason -> meaning (stats["deferred"] counts families per reason)
@dataclass
class LadderResult: relationships: list[Relationship]; stats: dict
    # stats: markets, candidates, compared, excluded, families_found, families_deferred, deferred,
    # directions, relationships, kinds, families_chunked, links, markets_covered, sizes
def find_ladders(markets, events, settings, *, now=None) -> LadderResult
    # PURE and deterministic (same input and `now` -> same output); relationships sorted by id,
    # each PROPOSED, source SOURCE, kind INTRA_EVENT (one event) or CROSS_EVENT (a series)
@dataclass
class LadderReport:
    dry_run: bool; families: int; relationships: int; saved: int; reproposed: int
    duplicates: int; held: int; check_failed: int; deferred: dict[str, int]
    problems: dict[str, list[str]]; saved_ids: list[str]; reproposed_ids: list[str]
    errors: list[str]; stats: dict
def build_code_ladders(db, settings, *, dry_run=False, now=None) -> LadderReport
    # open catalog markets + all events -> find_ladders -> pipeline.check_relationship each:
    # a ladder with problems is NOT saved (check_failed). New id -> saved PROPOSED (insert_only).
    # Stored id: pipeline.reverification_due decides: rules changed since it was checked, or
    # automation suspended it -> saved PROPOSED in place (history kept, approval dropped,
    # compare-and-set; a change saved meanwhile wins and goes to errors) = reproposed; anything
    # else (a person's hold, a verifier's rejection, retired, unchanged) is a duplicate, never
    # touched (held = those SUSPENDED / REJECTED). dry_run: nothing written, counts what would be.

# templates.py: verdict-template keys
def template_key(rel, markets, events, *, event_markets=None) -> str    # "tpl2-<sha1>"
    # format 2 (TEMPLATE_FORMAT): every number also has its dense rank across units on one scale
    # (CROSS_UNIT_SCALE: ¢ and % as fractions of their base), and when the members are not all
    # one member_sig every number that is not year-like keeps its exact value ("exact_values");
    # format-1 ("tpl1-") templates are never matched again
def audit_selected(rel_id, key, share) -> bool  # int(sha1(rel_id + key)[:8], 16) / 2**32 < share
def template_counters(db) -> dict[str, int]     # kv counters reused / audited / agreed / disagreed

# verify.py: `apab discover verify`
@dataclass(frozen=True)
class QueueItem: rel_id; reason ("observed" | "proposed"); status; title; windows; peak_profit
                 duration_ms; tier; liquidity
def observed_windows(path) -> dict[str, tuple[float | None, int, int]]
    # relationship id -> (max peak_profit, total window duration ms, windows) from obs_windows,
    # opened read-only (mode=ro, query_only, one read transaction); OSError / sqlite3.Error if
    # unreadable; {} without obs_windows
def verification_queue(db, *, observed=None, include_all=False) -> list[QueueItem]
async def verify_relationships(db, settings, backend, *, observe_db=None, include_all=False,
        max_relationships=None, gamma=None, dry_run=False, loop_seconds=None, max_passes=None,
        report=None, clock=None, sleep=asyncio.sleep) -> VerifyReport
    # never raises for LLM problems; backend may be None only with dry_run
@dataclass
class VerifyReport: queued; from_observe; examined; verified; activated; rejected
    rejected_by_checks; template_reused; template_audited; template_disagreed; suspended_by_audit
    skipped; llm_calls; errors; usage_limit_reached; budget_exhausted; cost_usd; cost_by_tier
    day_cost_usd; cost_cap; stopped; relationship_ids; clarifications_failed; observe_db
    observe_error; passes; dry_run; items

# benchmark.py: `apab discover benchmark ...` (gold files "apab-discovery-gold" v1, reply files
# "apab-discovery-reply" v1 at <replies>/<config>/<group>.r<k>.json; "code" and names with "+"
# are reserved config names)
class ReadOnlyCatalog(Database)   # mode=ro; skips Database.__init__ (no schema/migration/kv write)

# observe/analysis.py: the study
def catalog_statuses(catalog_path, relationship_ids) -> tuple[dict[str, str] | None, str | None]
class Selection        # counted statuses {verified, active} (+ proposed with include_unverified);
                       # mode "verified" | "include_unverified" | "unchecked" (no readable catalog)
build_report(source, *, ..., catalog_path=None, include_unverified=False) -> dict   # + "selection"
export_tables(source, out_dir, *, catalog_path=None)  # every row + a last "status" column on
                       # obs_windows / obs_vpositions / obs_landscape ("unknown", "unchecked")
replay(source, params, *, ..., catalog_path=None, include_unverified=False) -> dict  # + "selection"
```

**Status semantics.** `proposed`: found (an LLM proposer, or the code ladders) and through the
deterministic checks, not verified; never traded, never counted by the study, observed
provisionally (`observe.statuses`). `verified`: either `num_verifiers` unanimous automated
verifier calls (each "valid" with more than low confidence and no counterexample), or a verdict
reused from an identical verdict template under the audit rules below (`TEMPLATE_OF` says
which); either way VERIFIED means the same. `active`: verified and approved (a person, or
auto_all, which never activates a reused verdict). `rejected`: deterministic-check problems, a
verifier's dissent, an "invalid" template, or a person. `suspended`: the rules check, a template
audit, a resolution shortfall, or a person; only the automatic ones (status note by
`AUTOMATION`) are ever undone automatically. The study counts `verified` and `active` by their
status in the catalog at report time (a relationship verified after it was observed counts; one
retired or suspended since does not).

**verify_mode.** "on_demand" (default): `run_discovery` saves a proposal that passes the checks
PROPOSED with checks, fingerprints, proposer info and risk notes, and makes no verifier call;
`apab discover verify` verifies it later: checks again on the current catalog, then
`_Session.decide` (template reuse / audit, else the verifiers), compare-and-set save, auto_all
rules as inline. "inline": verified right away. Code ladders are saved PROPOSED in both
modes and verified only on demand.

**Template reuse, audit and suspension** (`discovery.template_reuse`, `template_audit_share`).
Only a complete automated verifier outcome writes a template ("valid" when all `num_verifiers`
accepted, "invalid" on any dissent; uncertain and low confidence count as dissent), and only
after the relationship was saved; never a deterministic-check rejection or a person's decision.
The key (`template_key`) keeps every pairwise order, equality and sign of the values, across
units too (60¢ vs $0.50), and the exact values whenever the members are worded differently
(their numbers may be tied by arithmetic, e.g. two candidates' vote shares). A usable template
("invalid", or "valid" from at least `num_verifiers` verifiers, not in conflict) is reused without an LLM call unless `audit_selected` picks the relationship: then it
is verified for real and compared. Any real verification that disagrees with an existing
template (audit or not) marks it in conflict (sticky, never reused or rewritten) and
`suspend_template_inheritors` suspends its VERIFIED / ACTIVE inheritors; this includes a
template another process wrote with the other verdict while this relationship's verifiers ran
(`store_verdict_template` returns "disagreed": counted as a disagreement, TEMPLATE_AUDIT recorded
on the relationship with audit False), and a relationship saved with a reused verdict whose
template went into conflict before its save is suspended right after it; `apab discover verify`
queues them for a verification of their own (the template in conflict is not reused).
Relationships an "invalid" template rejected are not reopened when it is later found wrong
(recall lost, never safety). A template key that cannot be computed means a real verification.

**Code ladders.** Rules (`ladders.py` module docstring): the comparison text of every member is
identical except one value consistently substituted (compared by value: `$100k` = `$100,000`;
a date without a year gets one via `infer_year` against the market's end date); every
occurrence of that value and every rules reference to it ("the price specified in the title")
is read on its own, the question, event title and group labels strictly (any negation or outcome
word defers), and all readings must agree, at least one in the rules text. UP: a higher threshold
implies every lower one (chain high -> low); DOWN: a lower one implies every higher one; BY: an
earlier deadline implies every later one. Touch words ("reach", "hit", "dip to") need a strict
comparator of the same direction in another reading; ordinals, ranks (chart positions and polls
included), ranges, races, spreads, point-in-time dates ("on <date>") and state deadlines ("be
above $X by D", "worth more than Apple by D", "the #1 app by D" without "any"/"reach"/"hit")
defer. Each reading's clause is gated too (`_gate`): a race before the value ("reach $150k
before it dips below $X", "X first"; a deadline such as "before December 31" or "on or before
the listed end date" is no race) -> `race_or_range`; another quantity bounded from above or
exactly ("fewer than 3 earthquakes of magnitude X+", "above $X on fewer than 10 days",
"exactly 2", "only once") -> `second_quantity` (bounded from below, "1 or more ... of magnitude
X or higher", is fine); a window length ("over 10 consecutive days") -> `time_unit`; a number
that names the comparand ("the 200 day moving average", "the 2024 high", "2023 levels", a bare
year, "version 5.6 or higher") -> `label_value`; for BY, a count that need not grow ("exactly one
cut by D", "two or fewer hurricanes by D") -> `second_quantity` and a total, change, average or
comparison over the window ("outperform ... between Nov 1 and D") -> `aggregate_window`. A
question that is only a line ("Points O/U 9.5", strict fields) is neutral; the rules then decide,
only when they state a strong Yes reading and a strong reading of its complement ('"No" if ...
9.5 points or fewer'), agreeing; else `no_comparator`. Metadata: UP/DOWN members end within `LADDER_MIN_GAP` (12 h); BY end
dates follow the deadline order (ties within 12 h) and no deadline is more than a day after its
end date. **Creation windows:** when the rules start the window at market creation, A -> B is
nested only if B was created no later than A + 1 h; `verification["ladder"]["creation_window"]`
= {nested, created, note}. Not nested, or a creation time unknown, is still proposed, with the
risk note "the earlier-created market also counts what happened between the two creations; if
that already happened it is resolving now": every market shown is live now, so the windows agree
from now on. A family longer than `max_ladder_size` is split into chunks overlapping by one
market. The id is `pipeline.llm_relationship_id` of the chain, so an LLM proposal of the same
chain deduplicates against it.

**Prompt notes.** `live_now` (proposer and verifier): every market shown is open and unresolved
now, so windows that started at creation or at a past date agree from now on; a different
creation time alone is not a counterexample, but a risk / issue to mention; the user message
starts with the current time. `outcome_sets`: exactly_one only when the rules route every case
(ties, cancellations, no winner, "Other") to a listed outcome, at_most_one otherwise.
`shared_5050`: a 50-50 clause with the same trigger in both markets of an implication or an
equivalence breaks neither; one in only one of them (or different triggers) does, and for
at_most_one / exactly_one sets any 50-50 clause still counts. Every note has a proposer and a
verifier text (`NOTES`); `prompt_notes` picks the proposer's, `verifier_notes` the verifiers'.
No note weakens another check.

**Limits of `apab discover verify`.** `max_llm_calls_per_run` and `max_cost_usd_per_run` apply
per invocation (all `--loop` passes together), `max_cost_usd_per_day` is shared with every
run; each relationship's verifier calls are pre-checked against the caps (num_verifiers x the
mean recent verifier call cost); a usage limit stops it gracefully; `--max` limits each pass.
`llm_calls.purpose` is "verify". Near misses are not used to order the queue (obs_landscape has
gaps for negRisk partitions only).

## `apab.execution`

```python
# risk.py
@dataclass
class RiskDecision: ok: bool; reason: str = ""; max_budget: float = 0.0
def write_kill_switch(settings, mode, reason, now=None) -> None   # appends to data/KILL; raises OSError
def daily_loss_limit_error(settings) -> str | None   # why risk.daily_loss_limit_usd is unusable
    # (not a finite amount > 0: Settings built in code or changed after loading skip the config
    # validator), else None. RiskManager then refuses every new entry with "risk.daily_loss_limit_usd
    # is X, not a finite amount greater than 0 (configuration error): ..." (logged CRITICAL once per
    # value) and runs no daily-loss comparison; no kill switch is written, and exits, recovery and
    # resolution bookings go on
class RiskManager:
    def __init__(self, settings: Settings, db: Database, mode: str, *, now=None): ...   # now: UTC clock
    halt_reason: str | None                     # a hard stop could not write the kill switch: halt this run
    def entry_budget(self) -> RiskDecision      # how much may be spent on the next entry (see below)
    def check_entry(self, opp: Opportunity) -> RiskDecision   # walked cost AND cost_at_limits <= budget
    def on_execution(self, result: ExecutionResult) -> None   # loss tracking; kill switch (see below)
    def open_shortfall(self) -> float           # sum of max(0, entry_cost - guaranteed_payout) of OPEN positions
    def daily_loss(self) -> float               # execution losses today - realised P&L today + open_shortfall()
    def realised_loss_today(self) -> float      # execution losses today - realised P&L today (no open shortfall)
    def realised_loss_breach(self) -> str | None          # reason, if it reached the limit and was not stopped today
    def record_realised_loss_stop(self, reason: str) -> None   # kv: raised for today (never raises)
    def check_realised_loss(self) -> str | None # the realised-loss hard stop (once per UTC day and mode)
    def trip_kill_switch(self, reason: str) -> bool   # never raises; False (+ halt_reason) if not written

# base.py
class OrderStateUnknown(RuntimeError): ...   # a gateway cannot tell an order's fate
class OrderGateway(Protocol):        # implemented by the paper gateway (simulated fills)
    async def buy_fok(self, token_id: str, limit_price: float, shares: float) -> Fill | None
    async def sell_fak(self, token_id: str, limit_price: float, shares: float) -> Fill | None
    # None = nothing filled; raise OrderStateUnknown when the fate is unknown (any other
    # exception still means "not filled"). buy_fok fills `shares` at prices <= limit_price or
    # nothing; a fill below the limit may bring MORE than `shares` for at most
    # shares * limit_price USDC (on the exchange: taker price improvement; the paper gateway
    # books the worst of both, exactly `shares` for shares * limit_price). Optional:
    # `supports_reduce_only = True` (class attribute) + a `reduce_only` keyword on both methods:
    # recovery orders then come with reduce_only=True (other gateways are called as above);
    # `halted: str | None`: a gateway that stopped itself for reconciliation: the executor sends
    # nothing more; `fills_delayed_orders = True` (class attribute): it can fill orders on a
    # market that delays taker orders (Market.taker_delay_ms != 0). The executor sends no order
    # (entry leg or recovery order) on such a market to any other gateway, and neither shipped
    # gateway declares it: a basket with such a leg is aborted by the pre-check ("leg X: market
    # ... delays taker orders (N ms), which this gateway never fills"), and recovery leaves those
    # tokens out with a note
@dataclass
class ExecutionContext:
    relationship: Relationship; space: StateSpace; markets: Mapping[str, Market]
    store: OrderBookStore; settings: Settings; budget: float | None = None
    # budget None (the monitor always passes one): opp.cost_at_limits (else total_cost), or
    # risk.max_cost_per_trade_usd if more
    dominate: bool = False   # recovery plans must beat what is held in every world, and no prefix of
    # their legs may leave it more than max_unwind_loss_usd below what was held before (held exits)
@dataclass
class ExitResult:
    fills: list[Fill]; holdings: dict[str, float]; net_proceeds: float; guaranteed_payout: float
    complete: bool; state_unknown: bool = False; notes: list[str]
class Executor:
    def __init__(self, gateway: OrderGateway, mode: str, *, book_view=None,   # default: gateway.view
                 max_recovery_rounds: int = MAX_RECOVERY_ROUNDS): ...   # 3
    interrupted: ExecutionResult | ExitResult | None   # partial result of the last cancelled run
    async def execute(self, opp: Opportunity, ctx: ExecutionContext) -> ExecutionResult
    async def execute_exit(self, plan: Plan, holdings: Mapping[str, float], ctx: ExecutionContext) -> ExitResult
def order_legs(opp: Opportunity, store: OrderBookStore, *, book_view=None) -> list[LegPlan]
def walk_book(book, side, limit_price, shares, fees) -> tuple[float, float]   # (USDC incl. fees, shares)
def limit_cost(side, limit_price, shares, fees, *, best_price=None) -> float  # signed worst case: BUY
    # worst_buy_cost from best_price (None: the limit), SELL every share at the limit
def lowest_fill_price(leg: LegPlan, book: BookSnapshot | None) -> float | None  # cheapest of the plan's
    # levels and the book's asks within the leg's limit
def send_order(plan: Plan) -> tuple[list[TradeLeg], list[TradeLeg]]   # (sells, buys) as an exit or a
    # recovery sends them: sells least liquid first, then buys most fragile first
def legging_loss(ctx, plan, holdings, *, cash=0.0, reference=None) -> float   # the most holdings + cash
    # can be worth less than `reference` (per world; default: now) in any world after any prefix of
    # send_order, each leg at its limit price and the later ones filling nothing; inf if unknown
```
`execute`: the pre-check re-walks every leg on its current fresh book (through the gateway's
`view`) and sends nothing when a leg no longer fits at its limit, the re-priced basket (fees
included) makes less than `min_profit_usd` or exceeds the budget, or filling every leg at its
limit (every BUY at the worst case paper books for it and an exchange fill may be charged,
`limit_cost` from `lowest_fill_price` on the current books (fee-free: all of `shares x limit`;
fee-enabled: also the worst fee on a price-improved fill's extra shares) could cost more than
the guaranteed payout, leave less than `min_profit_usd` of it, or exceed the budget (on the books
the plan was detected on that worst case is `cost_at_limits`, already held to both: it differs
after a book change, e.g. a cheaper ask on a fee-enabled leg). Legs go most-fragile first (or all
at once with `leg_submission = "batch"`, each leg's fill recorded the moment its order returns);
before each further leg the rest is re-priced and the entry stops when finishing could no longer
make `min_profit_usd` or stay within the budget (a BUY still to send counts at that same worst
case, `_leg_cost_bound`, so a basket that passed the pre-send check on unchanged books is not
stopped mid-basket; a SELL at its current book walked down to the limit). Any failure runs recovery:
`solver.optimize(holdings=filled, allow_buys=True, allow_sells=True)` on fresh books (each
plan improves the worst case of what is held if its legs fill at their limits) for at most
`MAX_RECOVERY_ROUNDS` (3: `MAX_*_FAILURES_PER_TOKEN` + 1, so liquidity that first fails inside
recovery can still be distrusted and hedged around); liquidity that failed twice is not trusted
again (mirrored onto the complementary token). `OrderStateUnknown`, or a gateway whose
`halted` is set, stops everything (no further legs, no recovery) and sets `state_unknown`.
Internal errors return the partial result with an "internal error" note;
a cancellation re-raises after storing the partial result in `interrupted`; a cancelled batch first waits for its legs to finish or cancel,
so `interrupted` holds the fills of every leg that completed. `execute_exit` sells least
liquid first, stops at the first partial fill and re-hedges from what is held (the same
recovery, buying back with at most the proceeds just received).

Recovery restores the hedge and never adds exposure, always (not only under the kill switch): a
recovery BUY of a token is capped at the planned shares of that token minus what is held (0 for
a token outside the opportunity); after an exit, at most the shares the exit sold of it. The
worst-case guarantee holds per plan: when a sell of a recovery plan under-fills, the rest of the
plan goes out only if it (every share at its limit price) still raises the worst case of what
is held then; otherwise the round stops with the note "<stage>: the rest of the plan no longer
improves the worst case of what is held (a sell under-filled); stopped to re-plan". A plan can
also stop part-way when a later FOK BUY is killed; either way the next round re-plans from what
is held.

Reduce-only mode: while the kill switch exists the executor sends no entry leg and no exit
leg, checked right before each order, so a switch that appears
mid-entry or mid-exit stops the remaining legs (noted "NOT SENT - kill switch present"; not
counted as liquidity failures). Recovery orders still go out, BUYs included (re-hedge or unwind,
whichever has the better worst case, within the caps above), passed as `reduce_only=True` to a
gateway that declares `supports_reduce_only` (paper does).

The kill switch is for hard stops: `on_execution` trips it when `state_unknown`, when an
execution with fills has a guaranteed result (payout - actual cost) below
`-risk.max_unwind_loss_usd`, or when today's REALISED loss (`realised_loss_today()`: execution
losses minus realised position P&L, open shortfall excluded) reaches `risk.daily_loss_limit_usd`;
`entry_budget` checks the realised loss too, and the position manager after booking a loss. The
realised-loss stop is raised once per UTC day and mode (kv `risk:<mode>:realised_loss_stop:<day>`),
so a human who reviewed it and deleted the switch is not overruled; a human may create the switch
too. `daily_loss()` (it adds an open position's shortfall, on every day it stays open) reaching the
limit makes `entry_budget` / `check_entry` refuse NEW ENTRIES, logged once per UTC day; the open
shortfall alone never writes the kill switch, so its exit can go on; otherwise it would re-create
the switch as soon as a human deleted it and block the exit that closes the position. No path that
trips the switch raises when its file cannot be written: it logs CRITICAL and sets `halt_reason`
(`entry_budget` then refuses; the monitor halts all trading for the run).

```python
# paper.py
class PaperGateway:   # fills against the CURRENT book in the store after settings.execution.paper_latency_ms
    supports_reduce_only = True   # buy_fok / sell_fak take reduce_only=False (filled like any order)
    fills_delayed_orders = False  # refuses orders on a market that delays taker orders (they never fill)
    # buy_fok walks the asks for `shares` at <= limit_price (or kills) and books exactly `shares`
    # at limit_price, never better than an exchange FOK BUY may fill: it records as consumed what a
    # price-improved fill spending all of shares * limit_price would take, and books the highest
    # fee per share at a price between its best ask and its limit on all those shares
    def __init__(self, store: OrderBookStore, markets_by_token: Mapping[str, Market],
                 latency_ms: float, sleep=asyncio.sleep, *, clock_ms=None,
                 min_buy_notional: float = 0.0, mirror: bool = True, db: Database | None = None): ...
        # registers a listener on the store (store.add_listener); with db, loads the saved records
        # (raises RuntimeError when the database cannot be read: the monitor then does not start)
    def view(self, token_id: str, book: BookSnapshot) -> BookSnapshot
        # the book minus liquidity this gateway already consumed, pessimistically (paper P&L
        # must never be optimistic): the shares taken at a level stay subtracted whether it
        # grows, shrinks or stays unchanged, however long (it shows max(0, size - taken): others
        # are assumed to have traded OTHER orders, and an unchanged level is no evidence of a
        # refill; there is no time limit); a record is dropped only when a book the store holds
        # shows its level gone (size 0 or absent: seen through the store listener). A book the
        # store does not hold (a token a reload unsubscribed, or not subscribed yet) is no
        # evidence: its records wait for the token's next snapshot. Pass as book_view so paper
        # trading never "buys" the same liquidity twice
    def consumed(self) -> dict[tuple[str, str, float], float]   # (token, "ask"|"bid", price) -> shares
    async def aclose(self) -> None   # saves what changed since the last write (the monitor stops)
CONSUMED_KV_KEY = "paper:consumed_liquidity"   # the saved records in the database's kv store
SAVE_RETRY_S = 5.0

```
With `db` the paper records survive restarts: they are written to the kv store under
`CONSUMED_KV_KEY` after every fill and by `aclose`, never on a book update (a failed write is
retried every `SAVE_RETRY_S`), and loaded at construction, dropping the records of markets the
database lists as closed or does not list. Saved records that cannot be read exactly (corrupt,
or a newer format) are logged as an error and fail safe: every level a book shows when the
gateway first sees it counts as already taken until it vanishes, and the unreadable value is
never overwritten (`apab paper reset-consumed --yes` deletes it). Without `db` (tests, scans)
the records live in memory.

```python
# positions.py
PARTIAL_EXIT_REASON = "partial early exit of position"   # close_reason of a realised part: "... N"
OVERSOLD_REASON = "sold for more than it paid"           # "execution N sold for more than it paid"
RESOLUTION_SHORTFALL_TOL = 0.01   # USDC a resolution may pay below the guaranteed payout (rounding)
def is_realised_part(pos: Position) -> bool
def restrict_to_resolved(space: StateSpace, rel: Relationship, outcomes: Mapping[str, bool]) -> StateSpace
    # space without the worlds the final YES (True) / NO (False) resolutions in outcomes (condition
    # id -> bool, never 50-50) rule out; space itself when no member resolved, and also (logged
    # once) when no world agrees with them (the logic contradicts them), so positions are valued
    # over every world
def with_fifty_fifty(space: StateSpace, rel: Relationship, even: Collection[str]) -> StateSpace
    # space in which both tokens of rel's markets in even (condition ids resolved 50-50) pay 0.5
    # per share in every world (FiftyFiftySpace(StateSpace), field even: frozenset of aliases);
    # space itself when none
EXIT_HOLD_WARN_S = 24 * 3600.0   # seconds a held exit lasts before its warning (once per hold)
class PositionManager:
    def __init__(self, db: Database, settings: Settings, mode: str, *,
                 journal: ExecutionJournal | None = None,     # default: <data_dir>/execution-journal.jsonl
                 clock: Callable[[], float] = time.monotonic, hold_warn_s: float = EXIT_HOLD_WARN_S): ...
    def held_exits(self) -> dict[int | None, tuple[tuple[str, ...], float]]   # held position ->
                            # (aliases its exit waits for, seconds held); in memory only
    journal: ExecutionJournal
    halted: str | None      # why every order must stop for this run (the kill switch could not be written)
    resolved_outcomes: dict[str, bool]   # condition id -> resolved YES / NO, for the markets of open
                            # positions' relationships, held or not; exits are valued with them
    resolved_even: set[str]  # the markets Gamma reported resolved 50-50 (they pin no world)
    resolved_markets: set[str]   # property: resolved_outcomes | resolved_even: no exit order there
    pending_resolutions: set[str]  # markets Gamma last reported closed or in resolution, not final
    def resolution_condition_ids(self, positions: Sequence[Position]) -> set[str]   # every market of
                            # their relationships, those they do not hold too
    def open_from_execution(self, opp: Opportunity, result: ExecutionResult, execution_id: int) -> Position | None
    async def review(self, store: OrderBookStore, evaluators: Mapping[str, RelationshipEvaluator],
                     gateway: OrderGateway, *, should_stop: Callable[[], bool] | None = None) -> list[str]
    async def check_resolutions(self, gamma: GammaMarkets, *, book: bool = True) -> list[str]
        # anything with Gamma's get_markets (GammaClient); resolved markets -> realise the payout
    async def learn_resolutions(self, gamma: GammaMarkets) -> dict[str, bool]   # read-only; never raises
```
`open_from_execution` stores MERGE / CONVERT baskets as `RESOLUTION` and keeps them open unless
`execution.onchain_settlement` (paper then closes them at the guaranteed payout). `entry_cost` is
never negative: proceeds beyond the cost basis are realised as an extra CLOSED row
(`is_realised_part`). `review` sends nothing while the kill switch exists or `halted` is set,
re-reads every position before reviewing it, exits through `Executor.execute_exit` and stops when
`should_stop()` is true. Exit fills and resolution payouts are booked like executions: journaled
(`kind` `exit` / `resolution`), then written by `write_with_retries` (worker thread,
`CRITICAL_BUSY_MS` per attempt, `DB_RETRY_DELAYS_S` between attempts, so a locked database never
stalls the event loop); a booking the database never takes is logged CRITICAL with its fills /
payout and journaled `failed`. An unknown order state (tripped before its known fills are recorded)
or a failed booking stops the review (or the resolution check) at once and trips the kill switch;
when the kill-switch file cannot be written, `halted` is set instead and the monitor stops all
trading (entries, exits, recovery, resolution bookings) for the rest of the run.
`check_resolutions` re-reads positions after the Gamma request and never books a position twice.
Hard loss stops (kill switch, else `halted`): a position that resolves more than
`RESOLUTION_SHORTFALL_TOL` below its guaranteed payout (the relationship's logic or the resolution
failed; once per position: kv
`positions:<mode>:resolved_below_guarantee:<id>`) also gets its relationship SUSPENDED with the
note `resolved below its guaranteed payout: X < Y` (`Database.set_relationship_status`: a hold
discovery never lifts, like a person's), while the other resolved positions are still booked; and
after booking a loss (an exit or a resolution) the realised daily-loss stop of
`RiskManager` runs.

`check_resolutions(gamma, book=False)` (the monitor while the kill switch exists) books,
records and journals nothing: a payout below the guaranteed one still trips the kill switch
(appending to it) and suspends the relationship, once per position, and the outcomes are still
learned. Every final YES / NO resolution it sees goes into `resolved_outcomes` (a 50-50 one, which
pins nothing, into `resolved_even`), and every market Gamma reports closed or in resolution (UMA
status other than ""/"requested", V2 "resolved") without a final outcome into
`pending_resolutions`, until Gamma reports it final or explicitly open (`closed` false, UMA
status absent / null / "" / "requested", V2 status absent / null / "" / "active" / "inactive"; a
partial or malformed record changes nothing); `learn_resolutions` asks Gamma
about the other markets of the open positions' relationships not known to be resolved yet and
returns the YES / NO outcomes learned now. `review` values each exit only over the worlds
`restrict_to_resolved` keeps. It holds a position's exit (message `early exit held until Gamma
reports the resolution of <aliases> final`, once per position and set of markets) while a market
of its relationship that Gamma has not reported resolved is closed or in resolution in the
evaluator's markets (the feed's `market_resolved`, the catalog) or is in `pending_resolutions`.
So a basket a resolution made certain is held rather than sold below its payout from the moment
the monitor sees the market close. During a hold only an exit that beats holding in every world
(`optimize(dominate=True)`, its recovery too: `ExecutionContext.dominate`) still goes out, and it
never trades the resolving members. That guarantee covers the whole plan, while its sells go out
one by one and stop at the first under-fill: the escape (and each recovery plan after it) goes
out only while every prefix of its send order (`base.send_order`), filled at its limit prices with
the later legs filling nothing (`base.legging_loss`), leaves the position at most
`risk.max_unwind_loss_usd` worse than holding (what it held before the exit) in every world;
otherwise it is held (reported once per hold: "an exit that beats holding in every world (+x) was
not sent: ..."; a recovery round notes "... not sent: ...; holding"). Each is measured against what
is held when it is sent, so once an escape filled only in part (`not ExitResult.complete` with
fills or `state_unknown`, or cancelled after a fill) `_ExitHold.under_filled` is set and no
further escape goes out until the hold ends ("... an earlier one during this hold filled only in
part ..."); an escape that filled in full beats what was held before it in every world. Remaining
legging risk, over the whole hold: that much below what the position held when the hold began,
in the world of a leg that filled while a later one did not (50 shares sold at 0.99: 0.5), with
every leg at its limit price and the fees the solver's limit values count (VERIFY-LIVE, as for
every exit); holds are in memory, so after a restart a hold begins again from what is held then.
The cap is small on purpose (holding to the resolution is the safe default): with the default
0.5 only a small position escapes (51 fee-free shares at 0.99, or 50 on a fee-enabled market,
are held), and the hold and refusal messages say a larger one waits for the resolution.
`risk.max_unwind_loss_usd` has three uses: the kill switch (`on_execution`), this escape and its
recovery (`Executor._legging_refusal`). `held_exits()` maps each held position to (aliases, seconds
held) for the monitor's status (`exits_held`), and a hold that lasts `hold_warn_s`
(`EXIT_HOLD_WARN_S`, 24 h) is reported once more as a warning. An exit and its recovery see every
market in `resolved_markets` as closed: no order goes there, whatever the store's last book of it
shows (the exchange has closed it), and its held tokens are valued at their payout (after a
50-50 resolution exactly 0.5 per share in every world with `with_fifty_fifty` / `FiftyFiftySpace`).

## `apab.monitor` and `apab.cli`

```python
# monitor.py
FeedFactory = Callable[[OrderBookStore, Callable[[dict], None]], Feed]   # (store, on_event) -> feed
class Monitor:
    def __init__(self, settings: Settings, db: Database, *, gamma, clob,
                 feed_factory: FeedFactory | None = None,   # default: real MarketFeed from settings
                 gateway: OrderGateway | None = None,        # default: PaperGateway
                 store: OrderBookStore | None = None, risk=None, positions=None,
                 clock=time.monotonic, wall_ms=None, sleep=asyncio.sleep, debounce_s=0.05,
                 reload_interval_s=300, resolution_interval_s=600, status_interval_s=60,
                 window_recheck_s=1.0, install_signal_handlers=False, drain_timeout_s=60.0,
                 reconcile_wait_s=10.0): ...
    journal: ExecutionJournal; market_info: MarketInfoCache   # the journal is shared with `positions`
    market_problems: dict[str, str]     # condition id -> why it is not traded (CLOB check)
    rules_excluded: set[str]            # ACTIVE but not entered by this (re)load: rules changed and the
                                        # suspension is not saved yet, or a market's clarifications
                                        # could not be refreshed
    clarifications_failed: dict[str, str]   # condition id -> why its clarifications are unknown
    stats: MonitorStats                 # counters, e.g. clarification_failures (markets a (re)load could
                                        # not refresh), status_changes (entries refused: stored status no
                                        # longer ACTIVE), rules_suspended, rules_check_failures
    halted: str | None                  # property: all trading stopped for this run (kill switch unwritable,
                                        # by the monitor, the position manager or RiskManager.halt_reason)
    async def run(self, duration_s: float | None = None) -> None
        # raises MonitorAlreadyRunning before anything else
    def stop(self) -> None                                         # again while stopping: stop waiting
    def load_relationships(self) -> set[str]; async def reload(self) -> None
    async def refresh_member_clarifications(self) -> None   # before every (re)load; never raises
    async def refresh_market_info(self, *, wait_s: float | None = None) -> None
    async def resync_books(self) -> int; async def review_positions(self) -> list[str]
    async def check_resolutions(self) -> list[str]; def status(self) -> dict; def status_line(self) -> str
ExecutionJournal                      # apab.storage.journal.ExecutionJournal, re-exported
class MarketInfoCache:   # CLOB /clob-markets records by condition id, kept across reloads
    async def get_market_info(self, condition_id) -> ClobMarketInfo | None
    def due(self, condition_ids, *, ttl_s=600, retry_s=60) -> list[str]
    def snapshot(self, max_age_s=3600) -> dict[str, ClobMarketInfo | None | BaseException]
def load_evaluators(db, settings, relationships, *, closed_markets=(), markets=None)
    -> tuple[dict[str, RelationshipEvaluator], dict[str, str]]
async def scan_once(settings, db, clob, *, budget=None, clock=..., wall_ms=None) -> ScanResult
    # ScanResult.excluded: condition id -> why the CLOB check excluded it
def build_report(db: Database, *, top: int = 5, settings: Settings | None = None) -> dict
    # positions (a row per mode with executions or positions, also one whose executions all
    # unwound): closed / wins / losses exclude realised parts, counted in "realised_parts";
    # execution_losses (what executions lost without leaving a position, e.g. a leg sold back
    # after another failed: the risk manager's running total), losing_executions (how many),
    # net_pnl (realized_pnl - execution_losses) and, for paper with settings, paper_balance
    # (RiskManager.paper_balance: starting balance + net P&L - open exposure).
    # opportunities["best"][i]["note"]: the execution's status for an executed window
MONITOR_LOCK_FILENAME = "monitor.lock"   # in general.data_dir
class MonitorAlreadyRunning(RuntimeError): ...
class MonitorLock:       # exclusive non-blocking flock on <data_dir>/monitor.lock, holding the pid
    def __init__(self, path): ...
    def acquire(self) -> None   # MonitorAlreadyRunning while another holder has it; OSError when it
                                # cannot be taken (no fcntl, the file cannot be opened)
    def release(self) -> None   # the file is never deleted; the kernel releases the lock at exit
def apply_rest_book(store, book) -> bool     # REST snapshot unless the local book is newer
def kill_switch_unwritable(settings) -> str | None   # why the kill switch could not be written now
    # (None: it can): creates the data dir if missing, writes and deletes a scratch file next to
    # the kill switch (never the kill switch itself)
```
`run`: take the single-instance lock (`MonitorLock`, held for the whole run; another holder
raises `MonitorAlreadyRunning`; a lock that cannot be taken for another reason, or a platform
without `fcntl`, makes it warn and run unguarded), check the journal (unconfirmed executions,
exits or resolution payouts trip the kill switch), set up the gateway (warnings when
`kill_switch_unwritable` or the journal file cannot be appended to
(`ExecutionJournal.unappendable`), then `PaperGateway(..., db=db)`), close stale windows, refresh CLOB records (waiting at most
`reconcile_wait_s`), refresh the clarifications of the members of every ACTIVE non-negRisk
relationship (`refresh_member_clarifications`, also before every reload; a market that fails
keeps its relationships out of that (re)load, in `rules_excluded`), learn the resolutions of the
open positions' markets (`PositionManager.learn_resolutions`, unless halted), load relationships (rules-change check first,
failing closed: when its suspensions cannot be saved (the database is busy) or it fails, the
read-only `pipeline.rules_changes` keeps every ACTIVE relationship it would suspend out of trading
for that (re)load (logged with its note, listed in `rules_excluded` /
`status()["rules_excluded"]`), and all relationships it covers if even that fails; ACTIVE
relationships plus those of open positions, for exits only; markets cross-checked with the
cached CLOB records (problems excluded in memory and listed in `status()["market_problems"]`);
invalid relationships logged and skipped), subscribe their tokens (YES/NO of a market
together); on book updates re-evaluate affected relationships (debounced); maintain opportunity
windows in the DB (open / update / close, `executed` after an execution with fills; windows left
open by a dead process are closed at startup); right before an entry re-read the relationship's
stored status (one primary-key read; not ACTIVE (suspended, rejected or deleted by another
process) drops it from trading, closes its window, wakes a reload and counts in
`stats.status_changes`; a read that fails refuses that entry only; approvals and resumes wait
for the next reload); hand opportunities to the executor one at a time
with `relationship_cooldown_s` and `RiskManager.check_entry(opp).max_budget` as
`ExecutionContext.budget`; journal, then `db.record_execution` (detail includes
`state_unknown` and the journal key), `risk.on_execution` and `positions.open_from_execution`,
all of it also when the execution's hard stop could not write the kill switch (a risk manager
that raises OSError for it is treated the same: the booking completes, then trading halts);
periodic REST resync, relationship reload (also when background CLOB records arrive), position
review, resolution checks (also triggered by the feed's `market_resolved`, which closes the
market for the rest of the run and in the database, where catalog syncs never reopen it; a
resolution Gamma reported (`PositionManager.resolved_markets`, learned at start before the first
load, by the prefetch and by the check) closes the market the same way, should the feed miss
it) and
a status line (`status()["book_update_age_ms"]`: per-asset update age, informational only, see
`apab.polymarket.books`; `status()["entries_refused"]` / `entries=REFUSED (...)`: why no new
entry would be made now: `trading halted for this run (...)` while `halted` is set (the position
manager's halt included), else `RiskManager.entry_budget`'s reason, e.g. the daily loss limit,
which writes no kill switch; `status()["resolutions_paused"]`; `status()["exits_held"]` /
`exits_held=N(longest Xh)`: `PositionManager.held_exits()`, the open positions whose early exit
is held for a member's resolution). Executions, exit reviews,
resolution bookings and reloads share one execution lock; executions, reviews and resolution
bookings run shielded so shutdown can drain them (`drain_timeout_s`). A booking that went to the
database without its journal line (`ExecutionJournal.pending_failures` grew) trips the kill
switch once it is done, else halts the run; an exit review asks before each position
(`should_stop`), so it sends no further exit after such a booking. While `halted` is set nothing new is entered or
exited, and while `halted` is set or the kill switch exists no resolution payout is booked (the
stored holdings may be wrong; checked before asking Gamma and again under the lock; logged when
the pause starts and ends). While only the kill switch exists Gamma is still asked:
`PositionManager.check_resolutions(book=False)` still stops on a shortfall and learns outcomes;
once the file is deleted the one-second window job wakes the resolution check at once. While
`halted` is set Gamma is not asked. Paper mode passes `PaperGateway.view` as `book_view` to the
detector.

CLI (`typer`, entry point `apab`, global `--config` / `$APAB_CONFIG`, `--log-level`): `init
[--force]`, `catalog sync [--max-events N]` (then suspends relationships whose rules changed),
`discover negrisk`, `discover llm [--max-groups N] [--backend NAME] [--allow-api-billing]`,
`rel list [--status] [--kind]`, `rel show ID`, `rel approve [ID...] [--all-verified] [--kind]
[--force]`, `rel reject ID --reason TEXT`, `rel suspend ID`, `rel resume ID`, `scan [--budget]
[--near N]`, `monitor [--duration S]`, `report [--top N]`, `positions list [--mode paper]
[--closed]`, `paper reset-consumed --yes`, `diag mirror [--markets N]`, `diag fees [--markets N]`.

* `catalog sync` and `discover llm` list every relationship the rules check suspended with its
  note (`rules_change_notes`); both check within `strategy.max_states`, and `catalog sync` exits
  with code 1 on `RulesCheckNotSaved` once it has listed the suspensions it did save; `discover llm` passes its `GammaClient` to `run_discovery` and
  shows `clarifications_failed`. `rel show` prints each member's stored clarifications under
  `clarifications of <alias>`.
* `rel approve` / `rel resume` call `pipeline.settle_rules_change` (within
  `strategy.max_states`, as the rules check) right after activating and,
  for a relationship the rules check suspended, print its note and the outcome: the catalog is
  still in the suspended-for state (accepted), it is not (nothing accepted; checked against its
  verified rules again, and, when `rules_changes` already finds a difference, the note the
  next rules check will suspend it with), or the next rules check decides. A settlement that
  raises exits with code 1, telling the person to suspend and activate it again.
* `positions list` shows entry cost, guaranteed payout, dates, close reason and realised P&L
  (open positions only without `--closed`).
* `paper reset-consumed` deletes the kv row `paper:consumed_liquidity` after printing a warning
  (paper may buy again what earlier runs took); it refuses without `--yes`, and while a monitor
  holds the data directory's `MonitorLock` (or the lock cannot be checked).
* `init` prints the database path (absolute: paths in a config file are anchored to its
  directory); `monitor` prints the absolute database and kill-switch paths, and exits with code
  1 naming the other pid on `MonitorAlreadyRunning`.

Network commands exit with code 3 and a friendly message when Polymarket is unreachable; config
errors exit with code 2 (the message names the key, never the value). Text that does not come
from the CLI itself is printed with rich markup escaped.

## Conventions across modules

* `markets: Mapping[str, Market]` arguments (ladders, detector, executor, pipeline) are keyed by
  `condition_id`.
* `RelationshipEvaluator.__init__` raises `apab.arb.detector.RelationshipError` (a `ValueError`)
  for relationships that cannot be evaluated; callers skip them.
* `ExecutionContext.budget` is the most USDC the execution may spend, entry plus recovery. A
  basket completed by recovery is reported as `PARTIAL`.
* Markets whose taker orders are delayed at all (`Market.taker_delay_ms` != 0, the larger of
  Gamma `takerDelayMs` and `secondsDelay`) get no ladders and no orders, whatever
  `strategy.max_taker_delay_ms` says (no shipped gateway declares `fills_delayed_orders`).
* Writes that keep a relationship tradeable or re-verify it never overwrite a change saved since
  the row was read: `Database.save_relationship(expected_updated_at=...)` / `insert_only=True`.
* A clarification fetch that fails means "rules unknown", never "no clarifications": the stored
  ones are kept, and the market is neither analysed nor traded on until a refresh succeeds.
* In-memory exclusions (resolved by the feed, failed CLOB check) are applied to the monitor's
  shared `Market` objects and never written back as "not tradeable"; only a feed-reported
  resolution is persisted (`Database.mark_market_closed`, which catalog upserts never undo).
