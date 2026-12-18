"""SQLite persistence for the catalog, the relationship database, opportunities, executions,
positions and LLM usage.

One ``Database`` object per process. All methods are synchronous and cheap; call them from
asyncio code directly (they do not block for meaningful time at APAB's volumes) - except while
another connection (another ``apab`` command, an sqlite3 shell) holds the write lock: a write
then waits up to the busy timeout (``busy_timeout_ms``, or :meth:`Database.busy_timeout` for one
block) and raises ``sqlite3.OperationalError: database is locked``. Every method takes one
re-entrant lock, so a ``Database`` may also be used from worker threads (``asyncio.to_thread``).
"""

from __future__ import annotations

import json
import sqlite3
import threading
from collections.abc import Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager, suppress
from dataclasses import asdict
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, NamedTuple

from apab.models import (
    Event,
    ExecutionResult,
    Market,
    Opportunity,
    Position,
    PositionStatus,
    Relationship,
    RelationshipKind,
    RelationshipMarket,
    RelationshipStatus,
    Settlement,
)

SCHEMA_VERSION = 1
# How long a statement waits for another connection's write lock before raising
# "database is locked" (SQLite's busy timeout, set explicitly on every connection).
DEFAULT_BUSY_TIMEOUT_MS = 5000

SCHEMA = """
CREATE TABLE IF NOT EXISTS events (
    event_id TEXT PRIMARY KEY,
    slug TEXT, title TEXT, description TEXT,
    neg_risk INTEGER NOT NULL DEFAULT 0,
    neg_risk_market_id TEXT,
    neg_risk_augmented INTEGER NOT NULL DEFAULT 0,
    protocol_version TEXT NOT NULL DEFAULT 'v1',
    cumulative_markets INTEGER NOT NULL DEFAULT 0,
    end_date TEXT,
    active INTEGER NOT NULL DEFAULT 1,
    closed INTEGER NOT NULL DEFAULT 0,
    tags TEXT NOT NULL DEFAULT '[]',
    market_condition_ids TEXT NOT NULL DEFAULT '[]',
    liquidity REAL NOT NULL DEFAULT 0,
    volume REAL NOT NULL DEFAULT 0,
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS markets (
    condition_id TEXT PRIMARY KEY,
    data TEXT NOT NULL,              -- JSON of models.Market
    event_id TEXT,
    yes_token_id TEXT NOT NULL,
    no_token_id TEXT NOT NULL,
    active INTEGER NOT NULL,
    closed INTEGER NOT NULL,
    end_date TEXT,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_markets_event ON markets(event_id);
CREATE INDEX IF NOT EXISTS idx_markets_yes ON markets(yes_token_id);
CREATE INDEX IF NOT EXISTS idx_markets_no ON markets(no_token_id);

CREATE TABLE IF NOT EXISTS relationships (
    id TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    title TEXT NOT NULL,
    constraints TEXT NOT NULL,       -- JSON list of DSL lines
    reasoning TEXT NOT NULL DEFAULT '',
    risks TEXT NOT NULL DEFAULT '[]',
    status TEXT NOT NULL,
    source TEXT NOT NULL DEFAULT '',
    verification TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    approved_by TEXT,
    approved_at TEXT
);
CREATE INDEX IF NOT EXISTS idx_rel_status ON relationships(status);
CREATE TABLE IF NOT EXISTS relationship_markets (
    relationship_id TEXT NOT NULL REFERENCES relationships(id) ON DELETE CASCADE,
    position INTEGER NOT NULL,
    alias TEXT NOT NULL,
    condition_id TEXT NOT NULL,
    PRIMARY KEY (relationship_id, alias)
);
CREATE INDEX IF NOT EXISTS idx_relm_cond ON relationship_markets(condition_id);

CREATE TABLE IF NOT EXISTS opportunities (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    relationship_id TEXT NOT NULL,
    first_seen_at TEXT NOT NULL,
    last_seen_at TEXT NOT NULL,
    first_seen_ms INTEGER NOT NULL,
    last_seen_ms INTEGER NOT NULL,
    observations INTEGER NOT NULL DEFAULT 1,
    best_profit REAL NOT NULL,
    best_roi REAL NOT NULL,
    best_cost REAL NOT NULL,
    best_detail TEXT NOT NULL,       -- JSON of the best Opportunity seen in the window
    status TEXT NOT NULL DEFAULT 'open',   -- open | closed | executed
    note TEXT
);
CREATE INDEX IF NOT EXISTS idx_opp_rel ON opportunities(relationship_id, status);

CREATE TABLE IF NOT EXISTS executions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    opportunity_id INTEGER,
    relationship_id TEXT NOT NULL,
    mode TEXT NOT NULL,
    started_at TEXT NOT NULL,
    finished_at TEXT,
    status TEXT NOT NULL,
    planned_cost REAL NOT NULL,
    actual_cost REAL NOT NULL,
    guaranteed_payout REAL NOT NULL,
    detail TEXT NOT NULL DEFAULT '{}'
);
CREATE TABLE IF NOT EXISTS fills (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    execution_id INTEGER NOT NULL REFERENCES executions(id) ON DELETE CASCADE,
    token_id TEXT NOT NULL,
    side TEXT NOT NULL,
    price REAL NOT NULL,
    shares REAL NOT NULL,
    fee REAL NOT NULL,
    order_id TEXT,
    ts_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS positions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    relationship_id TEXT NOT NULL,
    execution_id INTEGER,
    mode TEXT NOT NULL,
    status TEXT NOT NULL,
    settlement TEXT NOT NULL,
    holdings TEXT NOT NULL,          -- JSON {token_id: shares}
    entry_cost REAL NOT NULL,
    guaranteed_payout REAL NOT NULL,
    opened_at TEXT NOT NULL,
    closed_at TEXT,
    exit_value REAL,
    realized_pnl REAL,
    close_reason TEXT
);
CREATE INDEX IF NOT EXISTS idx_pos_status ON positions(mode, status);

CREATE TABLE IF NOT EXISTS llm_calls (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts TEXT NOT NULL,
    backend TEXT NOT NULL,
    model TEXT NOT NULL,
    purpose TEXT NOT NULL,
    input_tokens INTEGER NOT NULL DEFAULT 0,
    output_tokens INTEGER NOT NULL DEFAULT 0,
    cost_usd REAL NOT NULL DEFAULT 0,
    ok INTEGER NOT NULL,
    error TEXT,
    api_cost_usd REAL
);
CREATE INDEX IF NOT EXISTS idx_llm_calls_ts ON llm_calls(ts);
CREATE TABLE IF NOT EXISTS discovery_seen (
    key TEXT PRIMARY KEY,
    ts TEXT NOT NULL,
    result TEXT NOT NULL DEFAULT ''
);
CREATE TABLE IF NOT EXISTS kv (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
-- Verdicts reusable across relationships with an identical normalized template
-- (discovery.templates.template_key); see Database.put_verdict_template.
CREATE TABLE IF NOT EXISTS verdict_templates (
    template_key TEXT PRIMARY KEY,
    verdict TEXT NOT NULL,           -- VERDICT_TEMPLATE_VERDICTS
    relationship_id TEXT NOT NULL,   -- the relationship whose verification produced the verdict
    verifiers INTEGER NOT NULL,      -- how many verifiers reached it
    data TEXT NOT NULL,              -- JSON: verdicts, models, notes, conflicts
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    conflict INTEGER NOT NULL DEFAULT 0  -- 1: an audit disagreed; never reused again
);
-- Title screen (discovery.screen): the events whose titles were screened against every earlier
-- screened event, and the pairs of events a screener flagged as possibly related.
CREATE TABLE IF NOT EXISTS screen_events (
    event_id TEXT PRIMARY KEY,
    screened_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS screen_pairs (
    event_a TEXT NOT NULL,           -- event_a < event_b
    event_b TEXT NOT NULL,
    strength TEXT NOT NULL,          -- "likely" | "possible" (the strongest any call gave it)
    relation TEXT NOT NULL DEFAULT '',  -- the screener's few words, of the call that set the strength
    model TEXT NOT NULL DEFAULT '',
    flags INTEGER NOT NULL DEFAULT 1,   -- how many screening calls flagged the pair
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (event_a, event_b)
);
-- Provenance: who found each relationship (discovery.pipeline, the code layer, imports). One
-- proposer event is one analysis of a candidate group by one proposer asked runs_asked times;
-- runs_ok of them returned a usable reply.
CREATE TABLE IF NOT EXISTS proposer_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    group_key TEXT NOT NULL,
    group_kind TEXT NOT NULL DEFAULT '',
    tier TEXT NOT NULL DEFAULT '',
    model TEXT NOT NULL,             -- the configured proposer model
    runs_asked INTEGER NOT NULL,
    runs_ok INTEGER NOT NULL DEFAULT 0,
    call_ids TEXT NOT NULL DEFAULT '[]',  -- llm_calls.id per run index (null: no reply)
    started_at TEXT NOT NULL,
    finished_at TEXT
);
CREATE INDEX IF NOT EXISTS idx_proposer_events_group ON proposer_events(group_key);
-- One row per (relationship, finder): a code source ("code:ladder", "auto:negrisk", ...), an
-- import ("import:<name>"), or one LLM proposer run ("llm": proposer event + run index).
CREATE TABLE IF NOT EXISTS relationship_provenance (
    relationship_id TEXT NOT NULL,
    finder TEXT NOT NULL,
    model TEXT NOT NULL DEFAULT '',            -- llm: the served model of the run
    run_index INTEGER NOT NULL DEFAULT -1,     -- llm: 0..runs_asked-1 in its proposer event
    proposer_event INTEGER NOT NULL DEFAULT 0, -- llm: proposer_events.id
    group_key TEXT NOT NULL DEFAULT '',
    call_id INTEGER,                           -- llm: llm_calls.id of the reply
    first_seen_at TEXT NOT NULL,
    PRIMARY KEY (relationship_id, finder, proposer_event, run_index)
);
CREATE INDEX IF NOT EXISTS idx_provenance_event ON relationship_provenance(proposer_event);
-- Members (with their rules hash) of every candidate group a proposer analysed: a later group
-- whose members all sat, unchanged, in one of them was asked already (pipeline "seen: subset").
CREATE TABLE IF NOT EXISTS discovery_group_members (
    group_key TEXT NOT NULL,
    kind TEXT NOT NULL,
    model TEXT NOT NULL DEFAULT '',
    runs INTEGER NOT NULL DEFAULT 0,
    condition_id TEXT NOT NULL,
    rules_hash TEXT NOT NULL,
    PRIMARY KEY (group_key, condition_id)
);
CREATE INDEX IF NOT EXISTS idx_group_members_market ON discovery_group_members(condition_id, rules_hash);
-- When the clarifications of a market were last fetched (catalog.refresh_clarifications), changed or
-- not: the next refresh asks the members never checked, then those checked longest ago, first.
CREATE TABLE IF NOT EXISTS market_clarification_checks (
    condition_id TEXT PRIMARY KEY,
    checked_ms INTEGER NOT NULL
);
-- Answers to the observer's verification requests (observe.db obs_verify_requests; apab.discovery.verify
-- --from-requests): one row per request, keyed by the observe.db's verify_uid and the request id.
CREATE TABLE IF NOT EXISTS verification_results (
    obs_uid TEXT NOT NULL,
    req_id INTEGER NOT NULL,
    rid TEXT NOT NULL,
    trigger TEXT NOT NULL,
    def_hash TEXT,
    requested_ms INTEGER,
    picked_ms INTEGER,          -- when the verifier took it up (queue wait = picked - requested)
    done_ms INTEGER,            -- when its verdict was known (model time = done - picked)
    model TEXT,
    verdict TEXT,               -- valid | invalid | uncertain; NULL with an error
    failure_category TEXT,      -- prompts.FAILURE_CATEGORIES ("none" when valid)
    confidence TEXT,
    issues TEXT,                -- JSON list
    reused INTEGER NOT NULL DEFAULT 0,  -- answered from an earlier verdict (no call for this request)
    calls INTEGER NOT NULL DEFAULT 0,
    error TEXT,
    status_after TEXT,          -- the relationship's status once answered
    source_trigger TEXT,        -- what produced the verdict's model calls: open | near | sample (that request's
                                -- verification), template (an inherited verdict), catalog (stored on the relationship)
    PRIMARY KEY (obs_uid, req_id)
);
CREATE INDEX IF NOT EXISTS idx_verification_results_rel ON verification_results(rid, def_hash);
CREATE INDEX IF NOT EXISTS idx_verification_results_done ON verification_results(done_ms);
"""

# relationship_provenance.finder of an LLM proposer run; an import is IMPORT_FINDER_PREFIX + name
LLM_FINDER = "llm"
IMPORT_FINDER_PREFIX = "import:"
# Verification states of provenance_summary, by relationship status
_VERIFICATION_STATE = {"proposed": "proposed", "verified": "verified", "active": "verified", "rejected": "rejected",
                       "suspended": "suspended", "retired": "retired"}


WIDE_ONLY_LABEL = "llm_wide_only"  # found only by a "wide" model (discovery.wide_models): the run-2 Opus pass
# found_by of provenance_summary: who found a relationship, by kind of finder
FOUND_BY_CODE, FOUND_BY_LLM, FOUND_BY_WIDE, FOUND_BY_IMPORT = "code", "llm", "wide", "import"


def is_wide_model(model: str, wide_models: Sequence[str]) -> bool:
    """Whether a proposer row's model is one of ``wide_models`` (a served snapshot id counts as
    its model, as ``pipeline.same_model`` reads them)."""
    from apab.discovery.llm import _price_key  # noqa: PLC0415 - storage stays light to import

    key = _price_key(model)
    return any(model == w or key == _price_key(w) for w in wide_models)


def provenance_label(code: Sequence[str], llm: dict[str, dict[str, int]], imports: Sequence[str],
                     wide: Mapping[str, Any] | None = None) -> dict[str, Any]:
    """The provenance label of a relationship from its finders: "code+llm" (a code source and an
    LLM proposer), "code", "llm_k_of_n" (with k = the most runs of one proposer event that
    proposed it and n = that event's runs_asked), "import:<name>" (found only by an import), or
    "none". Returns {"label", "k", "n"} (k, n None unless an LLM found it).

    ``llm`` holds the models that are NOT "wide" (``discovery.wide_models``); ``wide`` the wide
    ones (run 2's Opus pass). They never count for the label, k or n: a relationship keeps the
    label of run 1 whatever the wide pass said, and one found only by wide models is
    ``llm_wide_only`` (k, n None)."""
    best = max(llm.values(), key=lambda v: (v["votes"], v["runs_asked"]), default=None)
    k, n = (best["votes"], best["runs_asked"]) if best is not None else (None, None)
    if code and llm:
        label = "code+llm"
    elif code:
        label = "code"
    elif llm:
        label = f"llm_{k}_of_{n}"
    elif imports:
        label = imports[0]
    elif wide:
        label = WIDE_ONLY_LABEL
    else:
        label = "none"
    return {"label": label, "k": k, "n": n}


def verification_state(status: str, verification: dict[str, Any]) -> dict[str, Any]:
    """What verification said about a relationship: {"state" (proposed / verified / rejected /
    suspended / retired), "verdict" (valid / invalid / None: never verified by a model),
    "verifier_models", "failure_category" (of the first dissenting verdict that has one),
    "template_of" (the template key whose verdict it took), "rejected_by_checks"}."""
    verdicts = [v for v in verification.get("verdicts") or [] if isinstance(v, dict)]
    template = verification.get("template_of") if isinstance(verification.get("template_of"), dict) else None
    verdict: str | None = None
    if verdicts:
        required = int(verification.get("verifiers_required") or len(verdicts))
        verdict = "valid" if len(verdicts) >= required and all(v.get("verdict") == "valid" for v in verdicts) \
            else "invalid"
    elif template is not None:
        verdict = str(template.get("verdict") or "") or None
    category = next((str(v["failure_category"]) for v in verdicts
                     if v.get("verdict") != "valid" and v.get("failure_category")), None)
    checks = verification.get("checks") if isinstance(verification.get("checks"), dict) else {}
    return {"state": _VERIFICATION_STATE.get(status, status), "verdict": verdict,
            "verifier_models": sorted({str(v.get("model")) for v in verdicts if v.get("model")}),
            "failure_category": category, "template_of": template.get("key") if template else None,
            "rejected_by_checks": bool(checks.get("problems")) and status == "rejected" and not verdicts}


SCREEN_CALL_PREFIX = "screen:"  # discovery_seen keys of finished title-screen calls
VERDICT_TEMPLATE_VERDICTS = ("valid", "invalid")  # what a verdict template may record


def utc_now_iso() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _json(obj: Any) -> str:
    return json.dumps(obj, sort_keys=True, default=str)


_MARKET_FIELDS = frozenset(Market.__dataclass_fields__)
# Key in a market's JSON set by Database.mark_market_closed: the market feed reported the market
# resolved, so it stays closed whatever a later catalog upsert says (not a Market field).
RESOLVED_BY_FEED = "resolved_by_feed"


def _resolved_by_feed(data_sql: str) -> str:
    """SQL: true when the market JSON ``data_sql`` carries the RESOLVED_BY_FEED flag."""
    return f"json_extract({data_sql}, '$.{RESOLVED_BY_FEED}')"


def _closed_by_feed(data_sql: str) -> str:
    """SQL: the market JSON ``data_sql`` marked closed with the RESOLVED_BY_FEED flag set."""
    return f"json_set({data_sql}, '$.closed', json('true'), '$.{RESOLVED_BY_FEED}', json('true'))"


def _kept_clarifications(data_sql: str) -> str:
    """SQL: the market JSON ``data_sql`` with the clarifications already stored for the market
    (``markets.data``), when there are any stored: only :meth:`Database.set_market_clarifications`
    changes them, never a catalog upsert (the event listing does not carry them)."""
    return (f"CASE WHEN json_type(markets.data, '$.clarifications') = 'array' THEN json_set({data_sql}, "
            f"'$.clarifications', json(json_extract(markets.data, '$.clarifications'))) ELSE {data_sql} END")


def _kept_created_at(data_sql: str) -> str:
    """SQL: the market JSON ``data_sql``, with the creation time already stored for the market
    (``markets.data``) when ``data_sql`` has none: a market's creation time never changes, so a
    copy that lacks it (an older parser, a payload without ``createdAt``/``startDate``) must not
    erase it. A creation time in ``data_sql`` wins."""
    return (f"CASE WHEN json_type({data_sql}, '$.created_at') = 'text' THEN {data_sql} "
            f"WHEN json_type(markets.data, '$.created_at') = 'text' THEN json_set({data_sql}, '$.created_at', "
            f"json_extract(markets.data, '$.created_at')) ELSE {data_sql} END")


class RelationshipHead(NamedTuple):
    """A relationship without its rules, reasoning or verification record
    (:meth:`Database.list_relationship_heads`): what the observe universe screens before it
    builds the few relationships it keeps (:meth:`Database.get_relationships`)."""

    id: str
    kind: RelationshipKind
    status: RelationshipStatus
    event_id: str | None  # verification["event_id"] when it is a non-empty string
    condition_ids: tuple[str, ...]  # member markets, in position order


class MarketHead:
    """A market as the observe universe screens it (:meth:`Database.get_market_heads`): the
    fields it reads, from the same JSON as :func:`market_from_json` and with the same defaults;
    ``tradeable`` and ``in_resolution`` are :class:`Market`'s own properties."""

    __slots__ = ("condition_id", "yes_token_id", "no_token_id", "event_id", "end_date", "created_at", "active",
                 "closed", "accepting_orders", "enable_order_book", "is_placeholder", "resolution_status",
                 "v2_resolution_status")
    tradeable = Market.tradeable
    in_resolution = Market.in_resolution

    def __init__(self, row: Sequence[Any]):
        for name, value in zip(self.__slots__, row, strict=True):
            setattr(self, name, value)
        if not isinstance(self.created_at, str) or not self.created_at:
            self.created_at = None


_HEAD_DEFAULTS = {f: Market.__dataclass_fields__[f].default for f in MarketHead.__slots__[3:]}


def market_from_json(data: str) -> Market:
    d = {k: v for k, v in json.loads(data).items() if k in _MARKET_FIELDS}
    if d.get("outcome_prices") is not None:
        d["outcome_prices"] = tuple(d["outcome_prices"])
    d["tags"] = tuple(d.get("tags") or ())
    clarifications = d.get("clarifications") or ()
    d["clarifications"] = (clarifications,) if isinstance(clarifications, str) else tuple(map(str, clarifications))
    if not isinstance(d.get("created_at"), str) or not d["created_at"]:
        d["created_at"] = None  # rows stored before Market.created_at existed (or without one)
    return Market(**d)


class Database:
    def __init__(self, path: str | Path, *, busy_timeout_ms: int = DEFAULT_BUSY_TIMEOUT_MS):
        self.path = str(path)
        if self.path != ":memory:":
            Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self.busy_timeout_ms = max(0, int(busy_timeout_ms))
        self._busy_ms = self.busy_timeout_ms  # current value (see busy_timeout())
        self.conn = sqlite3.connect(
            self.path, timeout=self.busy_timeout_ms / 1000.0, check_same_thread=False, isolation_level=None
        )
        self.conn.row_factory = sqlite3.Row
        self.conn.execute(f"PRAGMA busy_timeout = {self.busy_timeout_ms}")
        self.conn.execute("PRAGMA foreign_keys = ON")
        if self.path != ":memory:":
            self.conn.execute("PRAGMA journal_mode = WAL")
            self.conn.execute("PRAGMA synchronous = NORMAL")
        self.conn.executescript(SCHEMA)
        self._add_llm_call_columns()
        self._add_verification_columns()
        self.set_kv("schema_version", str(SCHEMA_VERSION))

    @classmethod
    def reader(cls, path: str | Path, *, busy_timeout_ms: int = DEFAULT_BUSY_TIMEOUT_MS,
               max_s: float | None = None) -> Database:
        """The catalog opened READ-ONLY (``mode=ro``, ``query_only``): no schema script, no write
        (a write raises), for a process that only looks (the day judge's polls). ``max_s``: every
        statement on it is interrupted (``sqlite3.OperationalError``) once that many seconds have
        passed since the open, so a read never hangs its caller. Raises when the file is absent."""
        p = Path(path).expanduser()
        if not p.is_file():
            raise FileNotFoundError(f"no catalog database at {p}")
        self = cls.__new__(cls)
        self.path = str(p)
        self._lock = threading.RLock()
        self.busy_timeout_ms = self._busy_ms = max(0, int(busy_timeout_ms))
        self.conn = sqlite3.connect(p.resolve().as_uri() + "?mode=ro", uri=True, timeout=self.busy_timeout_ms / 1000.0,
                                    check_same_thread=False, isolation_level=None)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute(f"PRAGMA busy_timeout = {self.busy_timeout_ms}")
        self.conn.execute("PRAGMA query_only = 1")
        if max_s is not None:
            import time  # noqa: PLC0415

            deadline = time.monotonic() + max(0.0, float(max_s))
            self.conn.set_progress_handler(lambda: int(time.monotonic() > deadline), 1000)
        return self

    def close(self) -> None:
        with self._lock:
            self.conn.close()

    @contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        with self._lock:
            self.conn.execute("BEGIN")
            try:
                yield self.conn
            except BaseException:
                self.conn.execute("ROLLBACK")
                raise
            else:
                self.conn.execute("COMMIT")

    @contextmanager
    def busy_timeout(self, ms: float) -> Iterator[None]:
        """Use another busy timeout inside the block: e.g. a short one for bookkeeping that should
        give up quickly (``sqlite3.OperationalError``) rather than wait for another process's write
        lock. Holds the connection lock for the whole block (other threads wait for it)."""
        with self._lock:
            previous, value = self._busy_ms, max(0, int(ms))
            self.conn.execute(f"PRAGMA busy_timeout = {value}")
            self._busy_ms = value
            try:
                yield
            finally:
                self._busy_ms = previous
                with suppress(sqlite3.Error):  # e.g. the connection was closed inside the block
                    self.conn.execute(f"PRAGMA busy_timeout = {previous}")

    def _query(self, sql: str, params: Iterable[Any] = ()) -> list[sqlite3.Row]:
        with self._lock:
            return self.conn.execute(sql, tuple(params)).fetchall()

    # ------------------------------------------------------------------ kv
    def get_kv(self, key: str, default: str | None = None) -> str | None:
        rows = self._query("SELECT value FROM kv WHERE key = ?", (key,))
        return rows[0]["value"] if rows else default

    def set_kv(self, key: str, value: str) -> None:
        with self._lock:
            self.conn.execute(
                "INSERT INTO kv(key, value) VALUES(?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                (key, value),
            )

    def delete_kv(self, key: str) -> bool:
        """Remove one kv entry; True if it existed."""
        with self._lock:
            return self.conn.execute("DELETE FROM kv WHERE key = ?", (key,)).rowcount > 0

    # ------------------------------------------------------------------ catalog
    def upsert_catalog(self, markets: Iterable[Market], events: Iterable[Event]) -> tuple[int, int]:
        """:meth:`upsert_markets` and :meth:`upsert_events` in ONE transaction (the catalog sync):
        a reader (the observer's reload, in another process) never sees a market without the
        event row written with it, nor markets retired while their events are not."""
        with self.transaction() as c:
            return self._upsert_markets(c, markets), self._upsert_events(c, events)

    def upsert_events(self, events: Iterable[Event]) -> int:
        with self.transaction() as c:
            return self._upsert_events(c, events)

    @staticmethod
    def _upsert_events(c: sqlite3.Connection, events: Iterable[Event]) -> int:
        now = utc_now_iso()
        n = 0
        for e in events:
            c.execute(
                """INSERT INTO events(event_id, slug, title, description, neg_risk, neg_risk_market_id,
                       neg_risk_augmented, protocol_version, cumulative_markets, end_date, active, closed,
                       tags, market_condition_ids, liquidity, volume, updated_at)
                   VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                   ON CONFLICT(event_id) DO UPDATE SET slug=excluded.slug, title=excluded.title,
                       description=excluded.description, neg_risk=excluded.neg_risk,
                       neg_risk_market_id=excluded.neg_risk_market_id,
                       neg_risk_augmented=excluded.neg_risk_augmented,
                       protocol_version=excluded.protocol_version,
                       cumulative_markets=excluded.cumulative_markets, end_date=excluded.end_date,
                       active=excluded.active, closed=excluded.closed, tags=excluded.tags,
                       market_condition_ids=excluded.market_condition_ids, liquidity=excluded.liquidity,
                       volume=excluded.volume, updated_at=excluded.updated_at""",
                (
                    e.event_id, e.slug, e.title, e.description, int(e.neg_risk), e.neg_risk_market_id,
                    int(e.neg_risk_augmented), e.protocol_version, int(e.cumulative_markets), e.end_date,
                    int(e.active), int(e.closed), _json(list(e.tags)), _json(list(e.market_condition_ids)),
                    e.liquidity, e.volume, now,
                ),
            )
            n += 1
        return n

    def upsert_markets(self, markets: Iterable[Market]) -> int:
        """Insert or replace markets (the catalog sync). A market the market feed reported
        resolved (:meth:`mark_market_closed`) is never reopened: it keeps ``closed`` and its
        ``resolved_by_feed`` flag whatever the new copy says, because Gamma can still list a
        resolved market as open (and accepting orders) for a while. A known market keeps the
        clarifications stored for it (:meth:`set_market_clarifications`) whatever the new copy
        says: the event listing does not carry them, so an upsert must not erase them. It also
        keeps its stored ``created_at`` when the new copy has none (a new one replaces it)."""
        with self.transaction() as c:
            return self._upsert_markets(c, markets)

    @staticmethod
    def _upsert_markets(c: sqlite3.Connection, markets: Iterable[Market]) -> int:
        now = utc_now_iso()
        n = 0
        feed_closed = (f"CASE WHEN {_resolved_by_feed('markets.data')} THEN {_closed_by_feed('excluded.data')} "
                       "ELSE excluded.data END")
        for m in markets:
            c.execute(
                f"""INSERT INTO markets(condition_id, data, event_id, yes_token_id, no_token_id, active, closed,
                       end_date, updated_at) VALUES(?,?,?,?,?,?,?,?,?)
                   ON CONFLICT(condition_id) DO UPDATE SET
                       data = {_kept_created_at(_kept_clarifications(feed_closed))},
                       event_id=excluded.event_id, yes_token_id=excluded.yes_token_id,
                       no_token_id=excluded.no_token_id, active=excluded.active,
                       closed = CASE WHEN {_resolved_by_feed("markets.data")} THEN 1 ELSE excluded.closed END,
                       end_date=excluded.end_date, updated_at=excluded.updated_at""",
                (
                    m.condition_id, _json(asdict(m)), m.event_id, m.yes_token_id, m.no_token_id,
                    int(m.active), int(m.closed), m.end_date, now,
                ),
            )
            n += 1
        return n

    def mark_market_closed(self, condition_id: str) -> bool:
        """Mark a market the market feed reported resolved closed - the ``closed`` column and its
        JSON - so restarts and other processes stop treating it as tradeable. It stays closed:
        the ``resolved_by_feed`` flag in its JSON keeps catalog upserts (:meth:`upsert_markets`)
        from reopening it. False if the market is unknown."""
        with self._lock:
            cur = self.conn.execute(
                f"UPDATE markets SET data = {_closed_by_feed('data')}, closed = 1, updated_at = ?"
                " WHERE condition_id = ?",
                (utc_now_iso(), condition_id),
            )
            return cur.rowcount == 1

    def set_market_clarifications(self, condition_id: str, clarifications: Sequence[str]) -> bool:
        """Store the clarifications Polymarket published for a market (``Market.clarifications``,
        oldest first; see ``catalog.refresh_clarifications``). Catalog upserts keep them
        (:meth:`upsert_markets`). False if the market is unknown."""
        with self._lock:
            cur = self.conn.execute(
                "UPDATE markets SET data = json_set(data, '$.clarifications', json(?)) WHERE condition_id = ?",
                (_json([str(c) for c in clarifications]), condition_id),
            )
            return cur.rowcount == 1

    def set_clarification_checks(self, checked: Mapping[str, int]) -> None:
        """Note when the clarifications of these markets were fetched (condition id -> epoch ms)."""
        if not checked:
            return
        with self._lock:
            self.conn.executemany(
                "INSERT INTO market_clarification_checks (condition_id, checked_ms) VALUES (?, ?) "
                "ON CONFLICT(condition_id) DO UPDATE SET checked_ms = excluded.checked_ms",
                [(str(c), int(ms)) for c, ms in checked.items()])

    def clarification_checks(self, condition_ids: Iterable[str]) -> dict[str, int]:
        """condition id -> when its clarifications were last fetched (epoch ms); never: absent."""
        ids = list(dict.fromkeys(condition_ids))
        out: dict[str, int] = {}
        for i in range(0, len(ids), 500):
            chunk = ids[i : i + 500]
            q = ",".join("?" * len(chunk))
            for r in self._query("SELECT condition_id, checked_ms FROM market_clarification_checks "
                                 f"WHERE condition_id IN ({q})", chunk):
                out[r["condition_id"]] = int(r["checked_ms"])
        return out

    def get_market(self, condition_id: str) -> Market | None:
        rows = self._query("SELECT data FROM markets WHERE condition_id = ?", (condition_id,))
        return market_from_json(rows[0]["data"]) if rows else None

    def get_markets(self, condition_ids: Iterable[str]) -> dict[str, Market]:
        ids = list(dict.fromkeys(condition_ids))
        out: dict[str, Market] = {}
        for i in range(0, len(ids), 500):
            chunk = ids[i : i + 500]
            q = ",".join("?" * len(chunk))
            for r in self._query(f"SELECT data FROM markets WHERE condition_id IN ({q})", chunk):
                m = market_from_json(r["data"])
                out[m.condition_id] = m
        return out

    def get_market_heads(self, condition_ids: Iterable[str]) -> dict[str, MarketHead]:
        """:meth:`get_markets` as light :class:`MarketHead` rows: SQLite reads the few fields from
        the JSON, no Market is built (the observe universe screens every candidate's markets at
        each reload and keeps the full rows of a few)."""
        def col(f: str) -> str:
            default = _HEAD_DEFAULTS.get(f)
            lit = "NULL" if default is None else (str(int(default)) if isinstance(default, bool) else f"'{default}'")
            return f"CASE WHEN json_type(data, '$.{f}') IS NULL THEN {lit} ELSE json_extract(data, '$.{f}') END"

        cols = ", ".join([*(f"json_extract(data, '$.{f}')" for f in MarketHead.__slots__[:3]),
                          *(col(f) for f in MarketHead.__slots__[3:])])
        ids = list(dict.fromkeys(condition_ids))
        out: dict[str, MarketHead] = {}
        with self._lock:
            cur = self.conn.cursor()
            cur.row_factory = None  # plain tuples
            for i in range(0, len(ids), 500):
                chunk = ids[i : i + 500]
                q = ",".join("?" * len(chunk))
                for row in cur.execute(f"SELECT {cols} FROM markets WHERE condition_id IN ({q})", chunk):
                    h = MarketHead(row)
                    out[h.condition_id] = h
        return out

    def get_market_by_token(self, token_id: str) -> Market | None:
        rows = self._query("SELECT data FROM markets WHERE yes_token_id = ? OR no_token_id = ?", (token_id, token_id))
        return market_from_json(rows[0]["data"]) if rows else None

    def list_markets(self, active_only: bool = True, event_id: str | None = None) -> list[Market]:
        sql = "SELECT data FROM markets WHERE 1=1"
        params: list[Any] = []
        if active_only:
            sql += " AND active = 1 AND closed = 0"
        if event_id is not None:
            sql += " AND event_id = ?"
            params.append(event_id)
        return [market_from_json(r["data"]) for r in self._query(sql + " ORDER BY condition_id", params)]

    def _event_from_row(self, r: sqlite3.Row) -> Event:
        return Event(
            event_id=r["event_id"], slug=r["slug"] or "", title=r["title"] or "", description=r["description"] or "",
            neg_risk=bool(r["neg_risk"]), neg_risk_market_id=r["neg_risk_market_id"],
            neg_risk_augmented=bool(r["neg_risk_augmented"]), protocol_version=r["protocol_version"],
            cumulative_markets=bool(r["cumulative_markets"]), end_date=r["end_date"], active=bool(r["active"]),
            closed=bool(r["closed"]), tags=tuple(json.loads(r["tags"])),
            market_condition_ids=tuple(json.loads(r["market_condition_ids"])), liquidity=r["liquidity"],
            volume=r["volume"],
        )

    def get_event(self, event_id: str) -> Event | None:
        rows = self._query("SELECT * FROM events WHERE event_id = ?", (event_id,))
        return self._event_from_row(rows[0]) if rows else None

    def list_events(self, active_only: bool = True, neg_risk: bool | None = None) -> list[Event]:
        sql = "SELECT * FROM events WHERE 1=1"
        params: list[Any] = []
        if active_only:
            sql += " AND active = 1 AND closed = 0"
        if neg_risk is not None:
            sql += " AND neg_risk = ?"
            params.append(int(neg_risk))
        return [self._event_from_row(r) for r in self._query(sql + " ORDER BY event_id", params)]

    def markets_for_event(self, event_id: str, active_only: bool = False) -> list[Market]:
        return self.list_markets(active_only=active_only, event_id=event_id)

    # ------------------------------------------------------------------ relationships
    def save_relationship(self, rel: Relationship, *, expected_updated_at: str | None = None,
                          insert_only: bool = False) -> bool:
        """Insert or fully replace a relationship (including its market list); True when saved.

        Compare-and-set, for a caller that read the row and must not overwrite a change saved
        since by anyone else (a person's ``apab rel ...`` in another process, the monitor): with
        ``expected_updated_at`` - the ``updated_at`` of the row it read; every save changes it -
        the row is replaced only while it is still that version, with ``insert_only`` it is
        written only while no row has its id. Otherwise nothing is written and False is returned.
        """
        now = utc_now_iso()
        rel.created_at = rel.created_at or now
        rel.updated_at = now
        values = (str(rel.kind), rel.title, _json(rel.constraints), rel.reasoning, _json(rel.risks),
                  str(rel.status), rel.source, _json(rel.verification))
        with self.transaction() as c:
            if expected_updated_at is not None:
                cur = c.execute(
                    """UPDATE relationships SET kind=?, title=?, constraints=?, reasoning=?, risks=?, status=?,
                           source=?, verification=?, updated_at=?, approved_by=?, approved_at=?
                       WHERE id = ? AND updated_at = ?""",
                    (*values, rel.updated_at, rel.approved_by, rel.approved_at, rel.id, expected_updated_at),
                )
            else:
                on_conflict = "NOTHING" if insert_only else """UPDATE SET kind=excluded.kind, title=excluded.title,
                       constraints=excluded.constraints, reasoning=excluded.reasoning, risks=excluded.risks,
                       status=excluded.status, source=excluded.source, verification=excluded.verification,
                       updated_at=excluded.updated_at, approved_by=excluded.approved_by,
                       approved_at=excluded.approved_at"""
                cur = c.execute(
                    f"""INSERT INTO relationships(id, kind, title, constraints, reasoning, risks, status, source,
                           verification, created_at, updated_at, approved_by, approved_at)
                       VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(id) DO {on_conflict}""",
                    (rel.id, *values, rel.created_at, rel.updated_at, rel.approved_by, rel.approved_at),
                )
            if (expected_updated_at is not None or insert_only) and cur.rowcount != 1:
                return False  # changed (or created) by someone else since it was read: nothing written
            c.execute("DELETE FROM relationship_markets WHERE relationship_id = ?", (rel.id,))
            for i, rm in enumerate(rel.markets):
                c.execute(
                    "INSERT INTO relationship_markets(relationship_id, position, alias, condition_id) VALUES(?,?,?,?)",
                    (rel.id, i, rm.alias, rm.condition_id),
                )
        return True

    def _relationship_from_row(self, r: sqlite3.Row) -> Relationship:
        mrows = self._query(
            "SELECT alias, condition_id FROM relationship_markets WHERE relationship_id = ? ORDER BY position",
            (r["id"],),
        )
        return self._relationship_from_parts(r, [RelationshipMarket(m["alias"], m["condition_id"]) for m in mrows])

    @staticmethod
    def _relationship_from_parts(r: sqlite3.Row, markets: list[RelationshipMarket]) -> Relationship:
        return Relationship(
            id=r["id"], kind=RelationshipKind(r["kind"]), title=r["title"],
            markets=markets,
            constraints=json.loads(r["constraints"]), reasoning=r["reasoning"], risks=json.loads(r["risks"]),
            status=RelationshipStatus(r["status"]), source=r["source"], verification=json.loads(r["verification"]),
            created_at=r["created_at"], updated_at=r["updated_at"], approved_by=r["approved_by"],
            approved_at=r["approved_at"],
        )

    def get_relationship(self, rel_id: str) -> Relationship | None:
        rows = self._query("SELECT * FROM relationships WHERE id = ?", (rel_id,))
        return self._relationship_from_row(rows[0]) if rows else None

    def list_relationships(
        self,
        status: RelationshipStatus | Iterable[RelationshipStatus] | None = None,
        kind: RelationshipKind | None = None,
    ) -> list[Relationship]:
        sql = "SELECT * FROM relationships WHERE 1=1"
        params: list[Any] = []
        if status is not None:
            statuses = [status] if isinstance(status, RelationshipStatus) else list(status)
            sql += f" AND status IN ({','.join('?' * len(statuses))})"
            params.extend(str(s) for s in statuses)
        if kind is not None:
            sql += " AND kind = ?"
            params.append(str(kind))
        return [self._relationship_from_row(r) for r in self._query(sql + " ORDER BY created_at, id", params)]

    def list_relationship_heads(
        self,
        status: RelationshipStatus | Iterable[RelationshipStatus] | None = None,
        kind: RelationshipKind | None = None,
    ) -> list[RelationshipHead]:
        """What :meth:`list_relationships` lists, in the same order (created_at, id), as light
        :class:`RelationshipHead` rows: two queries in one read transaction, no relationship
        built and no rules or verification JSON parsed in Python (the verification's
        ``event_id`` is read by SQLite). For the observe universe, which screens every
        candidate relationship to keep a few hundred."""
        where, params = "", []
        if status is not None:
            statuses = [status] if isinstance(status, RelationshipStatus) else list(status)
            where += f" AND r.status IN ({','.join('?' * len(statuses))})"
            params.extend(str(s) for s in statuses)
        if kind is not None:
            where += " AND r.kind = ?"
            params.append(str(kind))
        valid = "json_valid(r.verification)"
        with self.transaction() as conn:  # one snapshot for both queries
            cur = conn.cursor()
            cur.row_factory = None  # plain tuples
            rows = cur.execute(
                "SELECT r.id, r.kind, r.status, "
                f"CASE WHEN {valid} AND json_type(r.verification, '$.event_id') = 'text' "
                "THEN json_extract(r.verification, '$.event_id') END, "
                f"CASE WHEN {valid} THEN NULL ELSE r.verification END "
                f"FROM relationships r WHERE 1=1{where} ORDER BY r.created_at, r.id", params).fetchall()
            members: dict[str, list[str]] = {}
            for rid, cid in cur.execute(
                "SELECT rm.relationship_id, rm.condition_id FROM relationship_markets rm "
                f"JOIN relationships r ON r.id = rm.relationship_id WHERE 1=1{where} "
                "ORDER BY rm.relationship_id, rm.position", params):
                group = members.get(rid)
                if group is None:
                    members[rid] = [cid]
                else:
                    group.append(cid)
        kinds = {str(k): k for k in RelationshipKind}
        statuses_by_name = {str(s): s for s in RelationshipStatus}
        heads: list[RelationshipHead] = []
        for rid, kind_s, status_s, event_id, raw in rows:
            if raw is not None:  # JSON SQLite does not take (e.g. NaN): read it as list_relationships does
                verification = json.loads(raw)
                event_id = verification.get("event_id") if isinstance(verification, dict) else None
            kind_v = kinds.get(kind_s) or RelationshipKind(kind_s)  # (an unknown value raises, as there)
            status_v = statuses_by_name.get(status_s) or RelationshipStatus(status_s)
            heads.append(RelationshipHead(rid, kind_v, status_v, event_id if isinstance(event_id, str) and event_id
                                          else None, tuple(members.get(rid, ()))))
        return heads

    def get_relationships(self, rel_ids: Iterable[str]) -> dict[str, Relationship]:
        """Relationships by id (ids not found are left out), a few queries per 500 ids."""
        ids = list(dict.fromkeys(rel_ids))
        out: dict[str, Relationship] = {}
        for i in range(0, len(ids), 500):
            chunk = ids[i:i + 500]
            marks = ",".join("?" * len(chunk))
            with self.transaction() as conn:
                markets: dict[str, list[RelationshipMarket]] = {}
                for m in conn.execute(
                    "SELECT relationship_id, alias, condition_id FROM relationship_markets "
                    f"WHERE relationship_id IN ({marks}) ORDER BY relationship_id, position", chunk):
                    markets.setdefault(m["relationship_id"], []).append(RelationshipMarket(m["alias"], m["condition_id"]))
                rows = conn.execute(f"SELECT * FROM relationships WHERE id IN ({marks})", chunk).fetchall()
            for r in rows:
                out[r["id"]] = self._relationship_from_parts(r, markets.get(r["id"], []))
        return out

    def relationships_for_market(self, condition_id: str) -> list[Relationship]:
        rows = self._query(
            "SELECT DISTINCT relationship_id FROM relationship_markets WHERE condition_id = ?", (condition_id,)
        )
        out = [self.get_relationship(r["relationship_id"]) for r in rows]
        return [r for r in out if r is not None]

    def relationships_for_event(self, event_id: str) -> list[Relationship]:
        """Relationships (any status) with at least one market in event ``event_id``, by id."""
        rows = self._query(
            "SELECT DISTINCT rm.relationship_id FROM relationship_markets rm "
            "JOIN markets m ON m.condition_id = rm.condition_id WHERE m.event_id = ? ORDER BY rm.relationship_id",
            (event_id,),
        )
        out = [self.get_relationship(r["relationship_id"]) for r in rows]
        return [r for r in out if r is not None]

    def set_relationship_status(
        self,
        rel_id: str,
        status: RelationshipStatus,
        approved_by: str | None = None,
        note: str | None = None,
    ) -> None:
        rel = self.get_relationship(rel_id)
        if rel is None:
            raise KeyError(f"unknown relationship {rel_id}")
        rel.status = status
        if status is RelationshipStatus.ACTIVE and approved_by:
            rel.approved_by = approved_by
            rel.approved_at = utc_now_iso()
        if note:
            rel.verification.setdefault("status_notes", []).append(
                {"at": utc_now_iso(), "status": str(status), "note": note}
            )
        self.save_relationship(rel)

    # ------------------------------------------------------------------ opportunities
    def open_opportunity_window(self, opp: Opportunity) -> int:
        now = utc_now_iso()
        with self._lock:
            cur = self.conn.execute(
                """INSERT INTO opportunities(relationship_id, first_seen_at, last_seen_at, first_seen_ms, last_seen_ms,
                       observations, best_profit, best_roi, best_cost, best_detail, status)
                   VALUES(?,?,?,?,?,1,?,?,?,?,'open')""",
                (
                    opp.relationship_id, now, now, opp.detected_ms, opp.detected_ms, opp.guaranteed_profit, opp.roi,
                    opp.total_cost, _json(asdict(opp)),
                ),
            )
            return int(cur.lastrowid)

    def update_opportunity_window(self, window_id: int, opp: Opportunity) -> None:
        with self._lock:
            row = self.conn.execute("SELECT best_profit FROM opportunities WHERE id = ?", (window_id,)).fetchone()
            if row is None:
                raise KeyError(window_id)
            better = opp.guaranteed_profit > row["best_profit"]
            self.conn.execute(
                """UPDATE opportunities SET last_seen_at = ?, last_seen_ms = ?, observations = observations + 1,
                       best_profit = CASE WHEN ? THEN ? ELSE best_profit END,
                       best_roi = CASE WHEN ? THEN ? ELSE best_roi END,
                       best_cost = CASE WHEN ? THEN ? ELSE best_cost END,
                       best_detail = CASE WHEN ? THEN ? ELSE best_detail END
                   WHERE id = ?""",
                (
                    utc_now_iso(), opp.detected_ms, better, opp.guaranteed_profit, better, opp.roi, better,
                    opp.total_cost, better, _json(asdict(opp)), window_id,
                ),
            )

    def close_opportunity_window(self, window_id: int, status: str = "closed", note: str | None = None) -> None:
        with self._lock:
            self.conn.execute("UPDATE opportunities SET status = ?, note = ? WHERE id = ?", (status, note, window_id))

    def list_opportunities(
        self, limit: int = 100, relationship_id: str | None = None, status: str | None = None
    ) -> list[dict[str, Any]]:
        """Opportunity windows, newest first; ``status`` filters on open | closed | executed."""
        sql = "SELECT * FROM opportunities WHERE 1=1"
        params: list[Any] = []
        if relationship_id:
            sql += " AND relationship_id = ?"
            params.append(relationship_id)
        if status:
            sql += " AND status = ?"
            params.append(status)
        sql += " ORDER BY id DESC LIMIT ?"
        params.append(limit)
        out = []
        for r in self._query(sql, params):
            d = dict(r)
            d["duration_ms"] = d["last_seen_ms"] - d["first_seen_ms"]
            out.append(d)
        return out

    # ------------------------------------------------------------------ executions & fills
    def record_execution(
        self,
        relationship_id: str,
        mode: str,
        result: ExecutionResult,
        opportunity_id: int | None = None,
        started_at: str | None = None,
        detail: dict[str, Any] | None = None,
    ) -> int:
        with self.transaction() as c:
            cur = c.execute(
                """INSERT INTO executions(opportunity_id, relationship_id, mode, started_at, finished_at, status,
                       planned_cost, actual_cost, guaranteed_payout, detail) VALUES(?,?,?,?,?,?,?,?,?,?)""",
                (
                    opportunity_id, relationship_id, mode, started_at or utc_now_iso(), utc_now_iso(),
                    str(result.status), result.planned_cost, result.actual_cost, result.guaranteed_payout,
                    _json({"notes": result.notes, **(detail or {})}),
                ),
            )
            exec_id = int(cur.lastrowid)
            for f in result.fills:
                c.execute(
                    "INSERT INTO fills(execution_id, token_id, side, price, shares, fee, order_id, ts_ms) "
                    "VALUES(?,?,?,?,?,?,?,?)",
                    (exec_id, f.token_id, str(f.side), f.price, f.shares, f.fee, f.order_id, f.ts_ms),
                )
        return exec_id

    def list_executions(self, limit: int = 100, mode: str | None = None) -> list[dict[str, Any]]:
        sql = "SELECT * FROM executions"
        params: list[Any] = []
        if mode:
            sql += " WHERE mode = ?"
            params.append(mode)
        sql += " ORDER BY id DESC LIMIT ?"
        params.append(limit)
        return [dict(r) for r in self._query(sql, params)]

    # ------------------------------------------------------------------ positions
    def open_position(self, pos: Position) -> int:
        with self._lock:
            cur = self.conn.execute(
                """INSERT INTO positions(relationship_id, execution_id, mode, status, settlement, holdings, entry_cost,
                       guaranteed_payout, opened_at) VALUES(?,?,?,?,?,?,?,?,?)""",
                (
                    pos.relationship_id, pos.execution_id, pos.mode, str(PositionStatus.OPEN), str(pos.settlement),
                    _json(pos.holdings), pos.entry_cost, pos.guaranteed_payout, pos.opened_at or utc_now_iso(),
                ),
            )
            pos.id = int(cur.lastrowid)
            pos.status = PositionStatus.OPEN
            return pos.id

    def _position_from_row(self, r: sqlite3.Row) -> Position:
        return Position(
            id=r["id"], relationship_id=r["relationship_id"], execution_id=r["execution_id"], mode=r["mode"],
            status=PositionStatus(r["status"]), settlement=Settlement(r["settlement"]),
            holdings=json.loads(r["holdings"]), entry_cost=r["entry_cost"], guaranteed_payout=r["guaranteed_payout"],
            opened_at=r["opened_at"], closed_at=r["closed_at"], exit_value=r["exit_value"],
            realized_pnl=r["realized_pnl"], close_reason=r["close_reason"],
        )

    def get_position(self, position_id: int) -> Position | None:
        rows = self._query("SELECT * FROM positions WHERE id = ?", (position_id,))
        return self._position_from_row(rows[0]) if rows else None

    def list_positions(self, mode: str | None = None, status: PositionStatus | None = None) -> list[Position]:
        sql = "SELECT * FROM positions WHERE 1=1"
        params: list[Any] = []
        if mode:
            sql += " AND mode = ?"
            params.append(mode)
        if status:
            sql += " AND status = ?"
            params.append(str(status))
        return [self._position_from_row(r) for r in self._query(sql + " ORDER BY id", params)]

    def positions_for_execution(self, execution_id: int) -> list[Position]:
        """Every position row (open or closed) opened from execution ``execution_id``, by id."""
        rows = self._query("SELECT * FROM positions WHERE execution_id = ? ORDER BY id", (execution_id,))
        return [self._position_from_row(r) for r in rows]

    def update_position_holdings(self, position_id: int, holdings: dict[str, float], entry_cost: float,
                                 guaranteed_payout: float) -> bool:
        """Update an OPEN position. Returns False (and changes nothing) if it is not open."""
        with self._lock:
            cur = self.conn.execute(
                "UPDATE positions SET holdings = ?, entry_cost = ?, guaranteed_payout = ? WHERE id = ? AND status = ?",
                (_json(holdings), entry_cost, guaranteed_payout, position_id, str(PositionStatus.OPEN)),
            )
            return cur.rowcount == 1

    def close_position(self, position_id: int, exit_value: float, reason: str) -> Position | None:
        """Close an OPEN position. Returns the closed position, or None if it was not open
        (already closed by a concurrent exit/resolution) - callers must then not book P&L again.
        Raises KeyError if the position does not exist."""
        with self._lock:
            row = self.conn.execute("SELECT entry_cost, status FROM positions WHERE id = ?", (position_id,)).fetchone()
            if row is None:
                raise KeyError(position_id)
            if row["status"] != str(PositionStatus.OPEN):
                return None
            pnl = exit_value - float(row["entry_cost"])
            cur = self.conn.execute(
                """UPDATE positions SET status = ?, closed_at = ?, exit_value = ?, realized_pnl = ?, close_reason = ?
                   WHERE id = ? AND status = ?""",
                (str(PositionStatus.CLOSED), utc_now_iso(), exit_value, pnl, reason, position_id,
                 str(PositionStatus.OPEN)),
            )
            if cur.rowcount != 1:
                return None
        return self.get_position(position_id)

    def exposure(self, mode: str) -> float:
        """Total entry cost of open positions (USDC at risk) in ``mode``."""
        rows = self._query(
            "SELECT COALESCE(SUM(entry_cost), 0) AS e FROM positions WHERE mode = ? AND status = ?",
            (mode, str(PositionStatus.OPEN)),
        )
        return float(rows[0]["e"])

    def realized_pnl_since(self, mode: str, since_iso: str) -> float:
        rows = self._query(
            "SELECT COALESCE(SUM(realized_pnl), 0) AS p FROM positions WHERE mode = ? AND status = ? AND closed_at >= ?",
            (mode, str(PositionStatus.CLOSED), since_iso),
        )
        return float(rows[0]["p"])

    # ------------------------------------------------------------------ LLM usage
    # llm_calls.cost_usd is what a call was billed (0 on a subscription); api_cost_usd is its
    # API-equivalent cost (tokens x list prices, whatever the backend), NULL in rows recorded
    # before the column existed (their tokens are priced when read, see discovery.pipeline).
    def _add_llm_call_columns(self) -> None:
        """Upgrades an llm_calls table created before api_cost_usd existed (old rows keep NULL)."""
        with self._lock:
            have = {r["name"] for r in self.conn.execute("PRAGMA table_info(llm_calls)")}
            if "api_cost_usd" in have:
                return
            try:
                self.conn.execute("ALTER TABLE llm_calls ADD COLUMN api_cost_usd REAL")
            except sqlite3.OperationalError as exc:  # another connection added it meanwhile
                if "duplicate column" not in str(exc).lower():
                    raise

    def _add_verification_columns(self) -> None:
        """Upgrades a verification_results table created before source_trigger existed (old rows: NULL)."""
        with self._lock:
            have = {r["name"] for r in self.conn.execute("PRAGMA table_info(verification_results)")}
            if not have or "source_trigger" in have:
                return
            try:
                self.conn.execute("ALTER TABLE verification_results ADD COLUMN source_trigger TEXT")
            except sqlite3.OperationalError as exc:  # another connection added it meanwhile
                if "duplicate column" not in str(exc).lower():
                    raise

    def record_llm_call(
        self, backend: str, model: str, purpose: str, input_tokens: int = 0, output_tokens: int = 0,
        cost_usd: float = 0.0, ok: bool = True, error: str | None = None, *,
        api_cost_usd: float | None = None, ts: str | None = None,
    ) -> int:
        """One LLM call. ``api_cost_usd``: its API-equivalent cost; ``ts``: when (default now, UTC
        ISO). Returns the row id (provenance names the call of each proposer reply by it)."""
        with self._lock:
            cur = self.conn.execute(
                "INSERT INTO llm_calls(ts, backend, model, purpose, input_tokens, output_tokens, cost_usd, ok, error, "
                "api_cost_usd) VALUES(?,?,?,?,?,?,?,?,?,?)",
                (ts or utc_now_iso(), backend, model, purpose, input_tokens, output_tokens, cost_usd, int(ok), error,
                 api_cost_usd),
            )
            return int(cur.lastrowid)

    def llm_calls_since(self, since_iso: str) -> list[str]:
        """The ts of every LLM call (any purpose, failed ones included) at or after ``since_iso``,
        oldest first: the rolling call budget of ``discovery.max_calls_per_window`` counts them,
        so it holds across processes and restarts."""
        return [str(r["ts"]) for r in self._query("SELECT ts FROM llm_calls WHERE ts >= ? ORDER BY ts, id",
                                                  (since_iso,))]

    def llm_usage_groups(self, since_iso: str | None = None) -> list[dict[str, Any]]:
        """Per (purpose, model), sorted by both: calls, failures, input/output tokens, billed
        cost_usd, the api_cost_usd recorded, and the tokens of the rows without one
        (unpriced_input_tokens / unpriced_output_tokens). ``since_iso``: rows with ts >= it only."""
        sql = ("SELECT purpose, model, COUNT(*) AS calls, COALESCE(SUM(1-ok),0) AS failures, "
               "COALESCE(SUM(input_tokens),0) AS input_tokens, COALESCE(SUM(output_tokens),0) AS output_tokens, "
               "COALESCE(SUM(cost_usd),0) AS cost_usd, COALESCE(SUM(api_cost_usd),0) AS api_cost_usd, "
               "COALESCE(SUM(CASE WHEN api_cost_usd IS NULL THEN input_tokens ELSE 0 END),0) AS unpriced_input_tokens, "
               "COALESCE(SUM(CASE WHEN api_cost_usd IS NULL THEN output_tokens ELSE 0 END),0) AS unpriced_output_tokens "
               "FROM llm_calls")
        params: list[Any] = []
        if since_iso:
            sql += " WHERE ts >= ?"
            params.append(since_iso)
        sql += " GROUP BY purpose, model ORDER BY purpose, model"
        return [dict(r) for r in self._query(sql, params)]

    def recent_llm_calls(self, limit: int) -> list[dict[str, Any]]:
        """The last ``limit`` LLM calls, oldest first: id, ts, purpose, model, ok, tokens, api_cost_usd."""
        rows = self._query(
            "SELECT id, ts, purpose, model, ok, input_tokens, output_tokens, api_cost_usd FROM llm_calls "
            "ORDER BY id DESC LIMIT ?", (max(0, int(limit)),))
        return [dict(r) for r in reversed(rows)]

    def llm_usage_summary(self, since_iso: str | None = None) -> dict[str, Any]:
        sql = ("SELECT COUNT(*) AS calls, COALESCE(SUM(input_tokens),0) AS input_tokens, "
               "COALESCE(SUM(output_tokens),0) AS output_tokens, COALESCE(SUM(cost_usd),0) AS cost_usd, "
               "COALESCE(SUM(1-ok),0) AS failures FROM llm_calls")
        params: list[Any] = []
        if since_iso:
            sql += " WHERE ts >= ?"
            params.append(since_iso)
        return dict(self._query(sql, params)[0])

    # ------------------------------------------------------------------ verdict templates
    @staticmethod
    def _verdict_template_from_row(r: sqlite3.Row) -> dict[str, Any]:
        return {
            "template_key": r["template_key"], "verdict": r["verdict"], "relationship_id": r["relationship_id"],
            "verifiers": int(r["verifiers"]), "data": json.loads(r["data"]), "created_at": r["created_at"],
            "updated_at": r["updated_at"], "conflict": bool(r["conflict"]),
        }

    def get_verdict_template(self, key: str) -> dict[str, Any] | None:
        """The verdict template stored under ``key`` as a dict (``template_key``, ``verdict``,
        ``relationship_id``, ``verifiers``, ``data`` - parsed JSON -, ``created_at``,
        ``updated_at``, ``conflict`` - a bool), or None. A template with ``conflict`` True must
        not be reused (the caller checks; it is returned so the conflict can be reported)."""
        rows = self._query("SELECT * FROM verdict_templates WHERE template_key = ?", (key,))
        return self._verdict_template_from_row(rows[0]) if rows else None

    def put_verdict_template(self, key: str, verdict: str, relationship_id: str, verifiers: int,
                             data: dict[str, Any]) -> None:
        """Insert the verdict template ``key``, or replace its verdict, relationship, verifier
        count and data. A replaced row keeps its ``created_at`` and its ``conflict`` flag: a
        template an audit found in disagreement stays out of reuse whatever is written later
        (fail-safe; nothing here clears it). ``verdict`` must be one of
        ``VERDICT_TEMPLATE_VERDICTS`` ("valid" | "invalid") and ``verifiers`` >= 0, else
        ``ValueError`` and nothing is written."""
        if verdict not in VERDICT_TEMPLATE_VERDICTS:
            raise ValueError(f"verdict template {key}: verdict must be one of {VERDICT_TEMPLATE_VERDICTS}, "
                             f"not {verdict!r}")
        if isinstance(verifiers, bool) or not isinstance(verifiers, int) or verifiers < 0:
            raise ValueError(f"verdict template {key}: verifiers must be an int >= 0, not {verifiers!r}")
        now = utc_now_iso()
        with self._lock:
            self.conn.execute(
                """INSERT INTO verdict_templates(template_key, verdict, relationship_id, verifiers, data, created_at,
                       updated_at, conflict) VALUES(?,?,?,?,?,?,?,0)
                   ON CONFLICT(template_key) DO UPDATE SET verdict = excluded.verdict,
                       relationship_id = excluded.relationship_id, verifiers = excluded.verifiers,
                       data = excluded.data, updated_at = excluded.updated_at""",
                (key, verdict, relationship_id, verifiers, _json(data), now, now),
            )

    def store_verdict_template(self, key: str, verdict: str, relationship_id: str, verifiers: int,
                               data: dict[str, Any], disagreement_note: str) -> str:
        """Record a complete automated verdict under template ``key`` atomically (one ``BEGIN
        IMMEDIATE`` transaction, so another process cannot write the key between the read and
        the write). Returns what happened:

        * ``"inserted"``: no template had the key; it is written as ``put_verdict_template`` does;
        * ``"refreshed"``: the stored template has the same verdict; it is replaced (relationship,
          verifier count, data);
        * ``"conflict"``: the stored template is in conflict already; nothing is written;
        * ``"disagreed"``: the stored template holds the OTHER verdict (e.g. written by another
          process while this verdict's verifiers ran): the stored verdict is kept, the template is
          flagged in conflict and ``{"at", "note": disagreement_note}`` appended to its
          ``conflicts`` - the caller suspends the relationships that inherited it.

        Validation as ``put_verdict_template`` (``ValueError``, nothing written)."""
        if verdict not in VERDICT_TEMPLATE_VERDICTS:
            raise ValueError(f"verdict template {key}: verdict must be one of {VERDICT_TEMPLATE_VERDICTS}, "
                             f"not {verdict!r}")
        if isinstance(verifiers, bool) or not isinstance(verifiers, int) or verifiers < 0:
            raise ValueError(f"verdict template {key}: verifiers must be an int >= 0, not {verifiers!r}")
        now = utc_now_iso()
        with self._lock:
            c = self.conn
            c.execute("BEGIN IMMEDIATE")
            try:
                row = c.execute("SELECT verdict, conflict, data FROM verdict_templates WHERE template_key = ?",
                                (key,)).fetchone()
                if row is None:
                    c.execute("""INSERT INTO verdict_templates(template_key, verdict, relationship_id, verifiers, data,
                                     created_at, updated_at, conflict) VALUES(?,?,?,?,?,?,?,0)""",
                              (key, verdict, relationship_id, verifiers, _json(data), now, now))
                    result = "inserted"
                elif row["conflict"]:
                    result = "conflict"
                elif row["verdict"] == verdict:
                    c.execute("""UPDATE verdict_templates SET relationship_id = ?, verifiers = ?, data = ?,
                                     updated_at = ? WHERE template_key = ?""",
                              (relationship_id, verifiers, _json(data), now, key))
                    result = "refreshed"
                else:
                    stored = json.loads(row["data"])
                    if not isinstance(stored, dict):
                        stored = {"data": stored}
                    conflicts = stored.get("conflicts")
                    stored["conflicts"] = [*(conflicts if isinstance(conflicts, list) else []),
                                           {"at": now, "note": disagreement_note}]
                    c.execute("UPDATE verdict_templates SET conflict = 1, data = ?, updated_at = ? "
                              "WHERE template_key = ?", (_json(stored), now, key))
                    result = "disagreed"
            except BaseException:
                c.execute("ROLLBACK")
                raise
            c.execute("COMMIT")
        return result

    def mark_verdict_template_conflict(self, key: str, note: str) -> bool:
        """Flag the verdict template ``key`` as in conflict (an audit disagreed with it), so it is
        never reused again, and append ``{"at", "note"}`` to the ``conflicts`` list in its data.
        Idempotent (a second call adds another note). False if no template has that key."""
        with self.transaction() as c:
            row = c.execute("SELECT data FROM verdict_templates WHERE template_key = ?", (key,)).fetchone()
            if row is None:
                return False
            data = json.loads(row["data"])
            if not isinstance(data, dict):
                data = {"data": data}
            now = utc_now_iso()
            conflicts = data.get("conflicts")
            data["conflicts"] = [*(conflicts if isinstance(conflicts, list) else []), {"at": now, "note": note}]
            c.execute("UPDATE verdict_templates SET conflict = 1, data = ?, updated_at = ? WHERE template_key = ?",
                      (_json(data), now, key))
        return True

    def verdict_template_stats(self) -> dict[str, int]:
        """Counts over the verdict templates: ``total``, ``valid`` / ``invalid`` (by verdict,
        conflicts included), ``conflict`` (flagged, never reused) and ``usable`` (not flagged)."""
        row = self._query(
            "SELECT COUNT(*) AS total, COALESCE(SUM(verdict = 'valid'), 0) AS valid, "
            "COALESCE(SUM(verdict = 'invalid'), 0) AS invalid, COALESCE(SUM(conflict != 0), 0) AS conflict "
            "FROM verdict_templates")[0]
        out = {k: int(row[k]) for k in ("total", "valid", "invalid", "conflict")}
        out["usable"] = out["total"] - out["conflict"]
        return out

    # ------------------------------------------------------------------ title screen
    def screened_events(self) -> set[str]:
        """Event ids whose title screen is complete (``discovery.screen``)."""
        return {str(r["event_id"]) for r in self._query("SELECT event_id FROM screen_events")}

    def mark_events_screened(self, event_ids: Iterable[str]) -> None:
        now = utc_now_iso()
        with self._lock:
            self.conn.executemany("INSERT OR IGNORE INTO screen_events(event_id, screened_at) VALUES(?,?)",
                                  [(e, now) for e in event_ids])

    def add_screen_pair(self, event_a: str, event_b: str, strength: str, relation: str = "",
                        model: str = "") -> bool:
        """Record that a screening call flagged the pair of events (order free; stored sorted).
        A stored pair counts one more flag, and a "likely" flag upgrades a "possible" pair (its
        relation text and model replaced). True when the pair is new, or became "likely" now."""
        a, b = sorted((event_a, event_b))
        if a == b:
            raise ValueError("a screened pair needs two different events")
        if strength not in ("likely", "possible"):
            raise ValueError(f"unknown screen strength {strength!r}")
        now = utc_now_iso()
        with self._lock:
            rows = self.conn.execute("SELECT strength FROM screen_pairs WHERE event_a = ? AND event_b = ?",
                                     (a, b)).fetchall()
            if not rows:
                self.conn.execute(
                    "INSERT INTO screen_pairs(event_a, event_b, strength, relation, model, flags, created_at, "
                    "updated_at) VALUES(?,?,?,?,?,1,?,?)", (a, b, strength, relation, model, now, now))
                return True
            upgrade = strength == "likely" and rows[0]["strength"] != "likely"
            if upgrade:
                self.conn.execute(
                    "UPDATE screen_pairs SET strength = ?, relation = ?, model = ?, flags = flags + 1, "
                    "updated_at = ? WHERE event_a = ? AND event_b = ?", (strength, relation, model, now, a, b))
            else:
                self.conn.execute("UPDATE screen_pairs SET flags = flags + 1, updated_at = ? "
                                  "WHERE event_a = ? AND event_b = ?", (now, a, b))
            return upgrade

    def screen_pairs(self, strength: str | None = None) -> list[dict[str, Any]]:
        """The flagged event pairs (only those of ``strength`` when given), sorted by event ids."""
        sql = "SELECT event_a, event_b, strength, relation, model, flags, created_at, updated_at FROM screen_pairs"
        rows = self._query(sql + (" WHERE strength = ?" if strength else "") + " ORDER BY event_a, event_b",
                           (strength,) if strength else ())
        return [dict(r) for r in rows]

    def clear_screen(self) -> None:
        """Forget the whole title screen: screened events, flagged pairs and the finished calls
        (the next discovery run screens every event again)."""
        with self._lock:
            self.conn.execute("DELETE FROM screen_events")
            self.conn.execute("DELETE FROM screen_pairs")
        self.clear_seen(SCREEN_CALL_PREFIX)

    # ------------------------------------------------------------------ discovery bookkeeping
    def was_seen(self, key: str) -> bool:
        return bool(self._query("SELECT 1 FROM discovery_seen WHERE key = ?", (key,)))

    def mark_seen(self, key: str, result: str = "") -> None:
        with self._lock:
            self.conn.execute(
                "INSERT INTO discovery_seen(key, ts, result) VALUES(?,?,?) "
                "ON CONFLICT(key) DO UPDATE SET ts = excluded.ts, result = excluded.result",
                (key, utc_now_iso(), result),
            )

    def forget_seen(self, key: str) -> bool:
        """Forget one discovery key (it will be examined again); True if it was recorded."""
        with self._lock:
            return self.conn.execute("DELETE FROM discovery_seen WHERE key = ?", (key,)).rowcount > 0

    def clear_seen(self, prefix: str = "") -> int:
        """Forget every discovery key starting with ``prefix`` (all of them when empty); returns
        how many were removed."""
        with self._lock:
            cur = self.conn.execute(
                "DELETE FROM discovery_seen WHERE substr(key, 1, ?) = ?", (len(prefix), prefix)
            )
            return int(cur.rowcount)

    # ------------------------------------------------------------------ provenance
    def start_proposer_event(self, group_key: str, *, kind: str, tier: str, model: str, runs_asked: int) -> int:
        """Open one proposer event (a group about to be asked ``runs_asked`` times); returns its id."""
        with self._lock:
            cur = self.conn.execute(
                "INSERT INTO proposer_events(group_key, group_kind, tier, model, runs_asked, runs_ok, call_ids, "
                "started_at) VALUES(?,?,?,?,?,0,'[]',?)", (group_key, kind, tier, model, int(runs_asked), utc_now_iso()))
            return int(cur.lastrowid)

    def finish_proposer_event(self, event_id: int, *, runs_ok: int, call_ids: Sequence[int | None]) -> None:
        """Record how many runs of a proposer event returned a usable reply, and their call ids
        (by run index; None for a run without a reply)."""
        with self._lock:
            self.conn.execute("UPDATE proposer_events SET runs_ok = ?, call_ids = ?, finished_at = ? WHERE id = ?",
                              (int(runs_ok), json.dumps(list(call_ids)), utc_now_iso(), event_id))

    def proposer_event(self, event_id: int) -> dict[str, Any] | None:
        rows = self._query("SELECT * FROM proposer_events WHERE id = ?", (event_id,))
        if not rows:
            return None
        out = dict(rows[0])
        out["call_ids"] = json.loads(out["call_ids"])
        return out

    def add_provenance(self, relationship_id: str, finder: str, *, model: str = "", run_index: int = -1,
                       proposer_event: int = 0, group_key: str = "", call_id: int | None = None,
                       at: str | None = None) -> bool:
        """Record that ``finder`` found the relationship (a code source such as "code:ladder", an
        import "import:<name>", or ``LLM_FINDER`` with its proposer event and run index). The
        first record of a (relationship, finder, event, run) is kept, with its ``first_seen_at``;
        True when this one is new."""
        with self._lock:
            cur = self.conn.execute(
                "INSERT OR IGNORE INTO relationship_provenance(relationship_id, finder, model, run_index, "
                "proposer_event, group_key, call_id, first_seen_at) VALUES(?,?,?,?,?,?,?,?)",
                (relationship_id, finder, model, int(run_index), int(proposer_event), group_key, call_id,
                 at or utc_now_iso()))
            return cur.rowcount == 1

    def provenance(self, relationship_id: str) -> list[dict[str, Any]]:
        """Every finder record of a relationship, oldest first: relationship_provenance columns plus
        ``runs_asked`` / ``runs_ok`` of the proposer event (None for a code source or an import)."""
        rows = self._query(
            "SELECT p.*, e.runs_asked, e.runs_ok, e.tier FROM relationship_provenance p LEFT JOIN proposer_events e "
            "ON e.id = p.proposer_event AND p.proposer_event != 0 WHERE p.relationship_id = ? "
            "ORDER BY p.first_seen_at, p.finder, p.proposer_event, p.run_index", (relationship_id,))
        return [dict(r) for r in rows]

    def provenance_summary(self, relationship_ids: Iterable[str] | None = None, *,
                           wide_models: Sequence[str] = ()) -> dict[str, dict[str, Any]]:
        """relationship id -> {"code": [code sources], "imports": [...], "llm": {model: {"votes" (runs
        of the best proposer event of that model that proposed it), "runs_ok", "runs_asked",
        "events" (proposer events of that model that proposed it)}}, "label", "k", "n"
        (``provenance_label``), "found_by", "status", "source", plus ``verification_state``}, for
        every stored relationship (only ``relationship_ids`` when given). A relationship without
        any finder record (saved before provenance existed) gets its ``source`` as its only finder.

        ``wide_models`` (``discovery.wide_models``, run 2): the proposer rows of these models are
        the wide pass; they move from "llm" to "wide" and never count for the label (see
        ``provenance_label``). Empty: every model counts, as in run 1. ``found_by`` is the sorted
        list of "code", "llm" (a model that is not wide), "wide", "import"."""
        wanted = None if relationship_ids is None else set(relationship_ids)
        finders: dict[str, list[sqlite3.Row]] = {}
        for r in self._query("SELECT p.relationship_id, p.finder, p.model, p.run_index, p.proposer_event, "
                             "e.runs_asked, e.runs_ok FROM relationship_provenance p LEFT JOIN proposer_events e "
                             "ON e.id = p.proposer_event AND p.proposer_event != 0"):
            if wanted is None or r["relationship_id"] in wanted:
                finders.setdefault(r["relationship_id"], []).append(r)
        out: dict[str, dict[str, Any]] = {}
        for r in self._query("SELECT id, status, source, verification FROM relationships ORDER BY id"):
            rid = r["id"]
            if wanted is not None and rid not in wanted:
                continue
            code: set[str] = set()
            imports: set[str] = set()
            events: dict[str, dict[int, dict[str, Any]]] = {}  # model -> event -> {"runs": set, ...}
            rows = finders.get(rid)
            if not rows:  # stored before provenance: its first finder, from its source
                src = str(r["source"] or "")
                if src.startswith("llm:"):
                    events.setdefault(src[4:], {})[0] = {"runs": {0}, "runs_ok": None, "runs_asked": None}
                elif src.startswith(IMPORT_FINDER_PREFIX):
                    imports.add(src)
                elif src:
                    code.add(src)
            for p in rows or ():
                if p["finder"] == LLM_FINDER:
                    ev = events.setdefault(p["model"], {}).setdefault(
                        int(p["proposer_event"]), {"runs": set(), "runs_ok": p["runs_ok"], "runs_asked": p["runs_asked"]})
                    ev["runs"].add(int(p["run_index"]))
                elif str(p["finder"]).startswith(IMPORT_FINDER_PREFIX):
                    imports.add(str(p["finder"]))
                else:
                    code.add(str(p["finder"]))
            llm: dict[str, dict[str, Any]] = {}
            wide: dict[str, dict[str, Any]] = {}
            for model, by_event in sorted(events.items()):
                best = max(by_event.values(), key=lambda e: (len(e["runs"]), e["runs_asked"] or 0))
                (wide if wide_models and is_wide_model(model, wide_models) else llm)[model] = {
                    "votes": len(best["runs"]), "runs_ok": best["runs_ok"],
                    "runs_asked": best["runs_asked"] if best["runs_asked"] is not None else len(best["runs"]),
                    "events": len(by_event)}
            found_by = sorted(name for name, found in ((FOUND_BY_CODE, code), (FOUND_BY_LLM, llm),
                                                       (FOUND_BY_WIDE, wide), (FOUND_BY_IMPORT, imports)) if found)
            try:
                verification = json.loads(r["verification"])
            except (TypeError, ValueError):
                verification = {}
            verification = verification if isinstance(verification, dict) else {}
            out[rid] = {"code": sorted(code), "imports": sorted(imports), "llm": llm,
                        **({"wide": wide} if wide_models else {}),
                        **provenance_label(sorted(code), llm, sorted(imports), wide), "found_by": found_by,
                        "status": r["status"],
                        "source": r["source"], **verification_state(str(r["status"]), verification)}
        return out

    # ------------------------------------------------------------------ verification results
    _VERIFICATION_COLUMNS = ("obs_uid", "req_id", "rid", "trigger", "def_hash", "requested_ms", "picked_ms", "done_ms",
                             "model", "verdict", "failure_category", "confidence", "issues", "reused", "calls", "error",
                             "status_after", "source_trigger")

    def save_verification_results(self, rows: Iterable[Mapping[str, Any]]) -> int:
        """Insert answers to verification requests (an answered request is never answered again:
        an existing (obs_uid, req_id) is left as it is). Returns the rows inserted."""
        cols = self._VERIFICATION_COLUMNS
        n = 0
        with self.transaction() as c:
            for row in rows:
                values = [row.get(k) for k in cols]
                values[cols.index("issues")] = json.dumps(list(row.get("issues") or []))
                cur = c.execute(f"INSERT OR IGNORE INTO verification_results ({', '.join(cols)}) "
                                f"VALUES ({', '.join('?' * len(cols))})", values)
                n += max(0, cur.rowcount)
        return n

    def verification_results(self, obs_uid: str | None = None) -> list[dict[str, Any]]:
        """Every answer (of one observe.db when ``obs_uid`` is given), oldest first."""
        sql = "SELECT * FROM verification_results"
        params: tuple[Any, ...] = ()
        if obs_uid is not None:
            sql += " WHERE obs_uid = ?"
            params = (obs_uid,)
        out = []
        for r in self._query(sql + " ORDER BY done_ms, req_id", params):
            d = dict(r)
            try:
                d["issues"] = json.loads(d["issues"]) if d["issues"] else []
            except ValueError:
                d["issues"] = []
            out.append(d)
        return out

    _VERDICT_COLUMNS = ("verdict", "failure_category", "confidence", "model", "issues", "calls")

    def replace_verification_verdict(self, obs_uid: str, req_id: int, fields: Mapping[str, Any]) -> int:
        """Replace the verdict of one answered request (a recheck after a conflict among verdicts,
        ``discovery.verify.recheck_conflicts``): only the columns ``_VERDICT_COLUMNS``; the
        caller keeps the first verdict readable in ``issues``. Returns the rows changed (0 or 1)."""
        cols = [k for k in self._VERDICT_COLUMNS if k in fields]
        if not cols:
            return 0
        values = [json.dumps(list(fields[k] or [])) if k == "issues" else fields[k] for k in cols]
        with self.transaction() as c:
            cur = c.execute(f"UPDATE verification_results SET {', '.join(f'{k} = ?' for k in cols)} "
                            "WHERE obs_uid = ? AND req_id = ?", (*values, obs_uid, int(req_id)))
            return max(0, cur.rowcount)

    def verification_answered(self, obs_uid: str) -> set[int]:
        return {int(r[0]) for r in self._query("SELECT req_id FROM verification_results WHERE obs_uid = ?", (obs_uid,))}

    def verification_verdict(self, rid: str, def_hash: str) -> dict[str, Any] | None:
        """The earliest verdict given for this relationship and definition (any observe.db), or None."""
        rows = self._query("SELECT * FROM verification_results WHERE rid = ? AND def_hash = ? AND verdict IS NOT NULL "
                           "ORDER BY reused, done_ms LIMIT 1", (rid, def_hash))
        return dict(rows[0]) if rows else None

    def verified_relationships_since(self, since_ms: int, triggers: Iterable[str] | None = None, *,
                                     sources: Iterable[str] | None = None) -> int:
        """Relationships verified with model calls (not reused) since ``since_ms`` (the verify caps);
        ``triggers``: only verifications run for requests of these triggers; ``sources``: only rows
        of these ``source_trigger`` values (the day judge's own: ``open_day``)."""
        sql = ("SELECT COUNT(DISTINCT rid || ':' || COALESCE(def_hash, '')) FROM verification_results "
               "WHERE reused = 0 AND calls > 0 AND done_ms >= ?")
        params: list[Any] = [int(since_ms)]
        for column, values in (("trigger", triggers), ("source_trigger", sources)):
            if values is not None:
                wanted = list(values)
                sql += f" AND {column} IN ({','.join('?' * len(wanted))})" if wanted else " AND 0"
                params.extend(wanted)
        rows = self._query(sql, tuple(params))
        return int(rows[0][0] or 0)

    def source_calls_since(self, since_ms: int, source: str) -> int:
        """The model calls of the rows of one ``source_trigger`` answered since ``since_ms`` (by
        ``done_ms``): the day judge's own rolling call budgets."""
        rows = self._query("SELECT COALESCE(SUM(calls), 0) FROM verification_results WHERE source_trigger = ? "
                           "AND done_ms >= ?", (source, int(since_ms)))
        return int(rows[0][0] or 0)

    def source_rows_since(self, since_ms: int, source: str) -> list[dict[str, Any]]:
        """The rows of one ``source_trigger`` answered since ``since_ms`` that carry model calls
        (``reused = 0``): the day judge's counts of the day (no ``issues``)."""
        return [dict(r) for r in self._query(
            "SELECT rid, def_hash, requested_ms, picked_ms, done_ms, verdict, failure_category, calls "
            "FROM verification_results WHERE source_trigger = ? AND reused = 0 AND calls > 0 AND done_ms >= ? "
            "ORDER BY done_ms", (source, int(since_ms)))]

    def answered_among(self, obs_uid: str, req_ids: Iterable[int]) -> set[int]:
        """Which of ``req_ids`` (of one observe.db) are answered already."""
        wanted = [int(r) for r in req_ids]
        out: set[int] = set()
        for i in range(0, len(wanted), 500):
            chunk = wanted[i:i + 500]
            out |= {int(r[0]) for r in self._query(
                f"SELECT req_id FROM verification_results WHERE obs_uid = ? AND req_id IN ({','.join('?' * len(chunk))})",
                (obs_uid, *chunk))}
        return out

    def last_failed_call(self, prefix: str = "", since_iso: str | None = None) -> dict[str, Any] | None:
        """The newest failed LLM call (``ok = 0``) whose error starts with ``prefix`` (e.g.
        "UsageLimitReached"), at or after ``since_iso`` when given: {ts, purpose, error}, else None.
        A usage limit seen by any process (the day judge's back-off) or the cause of a failure."""
        sql = "SELECT ts, purpose, error FROM llm_calls WHERE ok = 0"
        params: list[Any] = []
        if prefix:
            sql += " AND substr(COALESCE(error, ''), 1, ?) = ?"
            params += [len(prefix), prefix]
        if since_iso is not None:
            sql += " AND ts >= ?"
            params.append(since_iso)
        rows = self._query(sql + " ORDER BY ts DESC, id DESC LIMIT 1", tuple(params))
        return dict(rows[0]) if rows else None

    # ------------------------------------------------------------------ analysed group members
    def record_group_members(self, group_key: str, kind: str, members: Mapping[str, str], *, model: str = "",
                             runs: int = 0) -> None:
        """Remember the members (condition id -> rules hash) of a group a proposer analysed."""
        with self.transaction() as c:
            c.execute("DELETE FROM discovery_group_members WHERE group_key = ?", (group_key,))
            c.executemany("INSERT INTO discovery_group_members(group_key, kind, model, runs, condition_id, rules_hash) "
                          "VALUES(?,?,?,?,?,?)",
                          [(group_key, kind, model, int(runs), cid, h) for cid, h in sorted(members.items())])

    def forget_group_members(self, group_key: str) -> None:
        with self._lock:
            self.conn.execute("DELETE FROM discovery_group_members WHERE group_key = ?", (group_key,))

    def covering_group(self, kind: str, members: Mapping[str, str], *, model: str = "", runs: int = 0,
                       exclude: str = "") -> str | None:
        """The key of an analysed group of ``kind`` (proposed by ``model`` with at least ``runs``
        runs) that held every one of ``members`` (condition id -> rules hash) with the same rules
        hash, other than ``exclude``; None when there is none (the smallest key on a tie)."""
        items = sorted(members.items())
        if not items:
            return None
        values = ",".join("(?,?)" for _ in items)
        rows = self._query(
            f"SELECT group_key FROM discovery_group_members WHERE kind = ? AND model = ? AND runs >= ? "
            f"AND group_key != ? AND (condition_id, rules_hash) IN (VALUES {values}) "
            "GROUP BY group_key HAVING COUNT(*) = ? ORDER BY group_key LIMIT 1",
            (kind, model, int(runs), exclude, *[x for item in items for x in item], len(items)))
        return str(rows[0]["group_key"]) if rows else None
