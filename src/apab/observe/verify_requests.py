"""Verification requests: which relationships a stronger model should judge, and when it was asked.

The observer never calls a model (nor imports the discovery LLM code); it only writes rows of
``obs_verify_requests``. A separate process (``apab discover verify --from-requests``,
:mod:`apab.discovery.verify`) reads them read-only and answers into apab.db
``verification_results``, joined back by ``req_id`` (and the file's ``verify_uid`` in ``obs_meta``,
so the answers of one observe.db never answer another's requests). Triggers:

* ``sample`` - at every universe load: a Poisson sample of the CORE PANEL per provenance group (the
  panel's own groups: the middle part of the panel stratum; shape and liquidity are not strata
  here). A panel key of group g is drawn iff ``u = sha256(verify_seed:panel_key) < q_g``, among the
  members that need a judgement (every relationship but a negRisk partition, which the exchange
  itself defines: code-layer ladders, price and number links are rules of thumb that can be wrong,
  and form their own group, ``code``); every relationship of a drawn key is requested. ``q_g`` is fixed when the
  group is first seen - the rate giving ``observe.verify_sample_per_group`` expected keys among
  the group's eligible keys then, at most 1 - and stored in ``obs_verify_sample_rates``
  (append-only: the latest row of a group is in force); it never changes afterwards except by an
  explicit :func:`set_sample_rate`. Membership is therefore independent of arrival time and of
  any verdict; each request row stores ``q`` and ``u``, and the relationship's inclusion
  probability is ``pi`` (panel) x ``q`` (:mod:`apab.observe.verify_study`).
* ``near`` - a relationship's top-of-book gap first at or below ``observe.verify_near_gap``.
* ``open`` - a window opens.

At most one request per (relationship, trigger, definition) for the life of observe.db: a request
is made again only when the relationship's definition (:func:`definition_hash`: kind, members,
constraints) changed. Requests are cheap rows; the consumer decides what is actually run (caps,
reuse of a verdict for the same definition).
"""

from __future__ import annotations

import hashlib
import json
import logging
import math
import uuid
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Any

from apab.observe.panel import provenance_from_source, provenance_group

log = logging.getLogger(__name__)

TABLE = "obs_verify_requests"
RATES_TABLE = "obs_verify_sample_rates"
SAMPLE, NEAR, OPEN = "sample", "near", "open"
TRIGGERS = (OPEN, NEAR, SAMPLE)  # the consumer's order
UID_KEY = "verify_uid"  # obs_meta: identifies this observe.db's requests in apab.db
CODE = "code"  # the provenance group of the code layer (ladders, price / number links; partitions are exempt)
PARTITION_KIND = "negrisk_partition"  # RelationshipKind.NEGRISK_PARTITION: defined by the exchange, never requested
_U_BITS = 52


def definition_hash(rel: Any) -> str:
    """Hash of what a verdict is about: kind, (alias, condition id) members, constraints. A
    re-saved relationship with other members or constraints needs a new verdict."""
    members = sorted((str(m.alias), str(m.condition_id)) for m in rel.markets)
    body = json.dumps([str(rel.kind), members, sorted(str(c) for c in rel.constraints)], separators=(",", ":"))
    return hashlib.sha256(body.encode("utf-8")).hexdigest()[:24]


def sample_u(seed: str, key: str) -> float:
    """The sample draw of ``key``: the first 52 bits of sha256(seed:key) / 2**52, in [0, 1)."""
    digest = hashlib.sha256(f"{seed}:{key}".encode()).digest()
    return (int.from_bytes(digest[:8], "big") >> (64 - _U_BITS)) / float(1 << _U_BITS)


def needs_judgement(kind: Any) -> bool:
    """False only for a negRisk partition (its kind; the exchange defines the set of outcomes):
    every other relationship, code-layer ones included, may be wrong and is requested."""
    return str(kind) != PARTITION_KIND


@dataclass(slots=True)
class _Info:
    def_hash: str
    provenance: str = "unknown"
    panel_key: str | None = None
    stratum: str | None = None
    pi: float | None = None
    code: bool = False  # exempt (a negRisk partition): never requested
    ev: Any = None  # the evaluator the hash was taken from (unchanged evaluator: no new hash)
    key: tuple | None = None  # (kind, members, constraints) as read: an equal one needs no new hash


class VerifyRequests:
    """Writes ``obs_verify_requests`` (see the module docstring). Every method is called inside
    the Observer's hook guard; :meth:`on_near` is on the evaluation path and O(1)."""

    def __init__(self, settings: Any, store: Any, *, session_id: int):
        obs = settings.observe
        self.store = store
        self.session_id = int(session_id)
        self.enabled = bool(obs.verify_requests)
        self.near_gap = float(obs.verify_near_gap)
        self.per_group = int(obs.verify_sample_per_group)
        self.seed = str(obs.verify_seed)
        self.rates: dict[str, float] = {}  # provenance group -> q in force (obs_verify_sample_rates)
        self._info: dict[str, _Info] = {}
        self._done: set[tuple[str, str, str]] = set()  # (rid, trigger, def_hash) requested
        self._next_id = 1
        # several processes on one observe.db (apab.observe.workers): each gives req_ids of its own
        # class (the store's id slot / stride), and only the coordinator draws the sample (it sees
        # every panel member: the rate of a group depends on the group's size)
        self._id_slot = int(getattr(store, "id_slot", 0) or 0)
        self._id_stride = max(1, int(getattr(store, "id_stride", 1) or 1))
        self.sample_enabled = True
        self.uid: str | None = None
        self._n: dict[str, float] = dict.fromkeys(
            ("requests_sample", "requests_near", "requests_open", "panel_partitions_skipped"), 0)
        if self.enabled:
            self._load()

    def _load(self) -> None:
        try:
            self.store.flush()
            rows = self.store.query(f"SELECT req_id, rid, trigger, def_hash FROM {TABLE}")
            meta = self.store.query("SELECT value FROM obs_meta WHERE key = ?", (UID_KEY,))
        except Exception:
            log.exception("verification requests: observe.db not read; requests are off for this session")
            self.enabled = False
            return
        try:
            self.rates = load_sample_rates(self.store)
        except Exception:
            log.exception("verification requests: the sample rates were not read; requests are off for this session")
            self.enabled = False
            return
        for r in rows:
            self._done.add((str(r["rid"]), str(r["trigger"]), str(r["def_hash"])))
            self._next_id = max(self._next_id, int(r["req_id"]) + 1)
        self._next_id += (self._id_slot - self._next_id) % self._id_stride
        if meta and meta[0]["value"]:
            self.uid = str(meta[0]["value"])
        else:
            self.uid = uuid.uuid4().hex
            self.store.upsert("obs_meta", {"key": UID_KEY, "value": self.uid})

    # ------------------------------------------------------------------ observer hooks
    def set_definitions(self, evaluators: Mapping[str, Any]) -> None:
        """After a (re)load: the definition of every observed relationship (re-hashed only when
        its evaluator changed)."""
        if not self.enabled:
            return
        info: dict[str, _Info] = {}
        for rid, ev in evaluators.items():
            old = self._info.get(rid)
            if old is not None and old.ev is ev:
                info[rid] = old
                continue
            rel = ev.rel
            key = (str(rel.kind), tuple((m.alias, m.condition_id) for m in rel.markets), tuple(rel.constraints))
            if old is not None and old.key == key:  # a rebuilt evaluator of the same definition
                old.ev = ev
                info[rid] = old
                continue
            new = _Info(definition_hash(rel), provenance_group(provenance_from_source(str(rel.source or ""))), ev=ev,
                        key=key)
            if old is not None:  # keep what the universe said about it
                new.provenance, new.panel_key, new.stratum, new.pi = old.provenance, old.panel_key, old.stratum, old.pi
            new.code = not needs_judgement(rel.kind)
            info[rid] = new
        self._info = info

    def on_universe(self, entries: Iterable[Any], now_ms: int) -> int:
        """At a universe load (``UniverseEntry`` objects, tracked or not): record each one's panel
        key, stratum, pi and provenance, and request the sample (fixing the rate of a group seen
        for the first time). Returns the requests made."""
        if not self.enabled:
            return 0
        by_group: dict[str, dict[str, list[tuple[Any, _Info]]]] = {}
        for e in entries:
            rel = e.relationship
            info = self._info.get(rel.id)
            if info is None:  # not observed (an untracked panel member): its definition from here
                info = self._info[rel.id] = _Info(definition_hash(rel))
            info.provenance = str(getattr(e, "provenance", "") or info.provenance)
            info.code = not needs_judgement(rel.kind)
            info.panel_key = str(getattr(e, "panel_key", "") or "") or info.panel_key
            panel = bool(getattr(e, "panel", False))
            info.stratum = str(getattr(e, "panel_stratum", "") or "") or str(getattr(e, "stratum", "") or "") or None
            pi = getattr(e, "pi", None)
            info.pi = float(pi) if panel and isinstance(pi, int | float) and math.isfinite(pi) else None
            if panel and info.panel_key and self.per_group > 0 and self.sample_enabled:
                group = sample_group(info.stratum, info.provenance)
                if info.code:
                    self._n["panel_partitions_skipped"] += 1
                    continue
                by_group.setdefault(group, {}).setdefault(info.panel_key, []).append((rel, info))
        made = 0
        for group, keys in sorted(by_group.items()):
            q = self.rates.get(group)
            if q is None:
                q = self.rates[group] = initial_rate(self.per_group, len(keys))
                record_sample_rate(self.store, group, q, now_ms, session_id=self.session_id, keys=len(keys),
                                   target=float(self.per_group), reason="first_seen")
            for key in sorted(keys):
                u = sample_u(self.seed, key)
                if not u < q:
                    continue
                for rel, info in sorted(keys[key], key=lambda p: p[0].id):
                    made += self._request(rel.id, info, SAMPLE, now_ms, u=u, q=q, group=group)
        return made

    def on_near(self, rid: str, gap: Any, now_ms: int) -> None:
        """The relationship's gap is at or below ``verify_near_gap`` (the observer checks the
        value first): the first time, a ``near`` request."""
        info = self._info.get(rid)
        if info is None or info.code or (rid, NEAR, info.def_hash) in self._done:
            return
        self._request(rid, info, NEAR, now_ms, gap=gap.value, size=gap.size)

    def near_settled(self, rid: str) -> bool:
        """True when :meth:`on_near` can no longer make a request for ``rid`` (made already, or
        none possible with the current definitions)."""
        info = self._info.get(rid)
        return not self.enabled or info is None or bool(info.code) or (rid, NEAR, info.def_hash) in self._done

    def on_window_open(self, rid: str, window_id: int, gap: float | None, size: float | None, now_ms: int) -> None:
        info = self._info.get(rid)
        if info is None or info.code or (rid, OPEN, info.def_hash) in self._done:
            return
        self._request(rid, info, OPEN, now_ms, window_id=window_id, gap=gap, size=size)

    def counters(self) -> dict[str, float]:
        return dict(self._n)

    # ------------------------------------------------------------------ rows
    def _request(self, rid: str, info: _Info, trigger: str, now_ms: int, *, window_id: int | None = None,
                 gap: float | None = None, size: float | None = None, u: float | None = None,
                 q: float | None = None, group: str | None = None) -> int:
        key = (rid, trigger, info.def_hash)
        if not self.enabled or info.code or key in self._done:
            return 0
        self._done.add(key)
        req_id = self._next_id
        self._next_id += self._id_stride
        self.store.upsert(TABLE, {
            "req_id": req_id, "rid": rid, "panel_key": info.panel_key, "trigger": trigger,
            "requested_ms": int(now_ms), "window_id": window_id, "gap_at_request": _finite(gap),
            "size_at_request": _finite(size), "stratum": info.stratum, "pi": info.pi, "u": u,
            "def_hash": info.def_hash, "provenance": info.provenance, "session_id": self.session_id,
            "q": q, "sample_group": group,
        })
        self._n[f"requests_{trigger}"] += 1
        return 1


def sample_group(stratum: str | None, provenance: str | None = None) -> str:
    """The verification sample's stratum: the provenance group of the panel stratum
    (``shape|provenance|tier``), else of ``provenance``."""
    parts = (stratum or "").split("|")
    if len(parts) == 3 and parts[1]:
        return parts[1]
    return provenance_group(provenance)


def initial_rate(per_group: int, keys: int) -> float:
    """The rate fixed for a group first seen with ``keys`` eligible panel keys: ``per_group``
    expected keys, at most 1 (a census)."""
    if per_group <= 0:
        return 0.0
    return 1.0 if keys <= per_group else per_group / keys


def load_sample_rates(store: Any) -> dict[str, float]:
    """The rate in force per group: the latest ``obs_verify_sample_rates`` row (buffered rows are
    flushed first)."""
    store.flush()
    rows = store.query(f"SELECT grp, q FROM {RATES_TABLE} ORDER BY set_ms, id")
    return {str(r["grp"]): float(r["q"]) for r in rows}


def record_sample_rate(store: Any, group: str, q: float, now_ms: int, *, session_id: int | None = None,
                       keys: int | None = None, target: float | None = None, reason: str = "first_seen") -> None:
    """Append a group's rate (never rewritten: the latest row is in force)."""
    if not (isinstance(q, int | float) and math.isfinite(q) and 0.0 <= q <= 1.0):
        raise ValueError(f"a sample rate in [0, 1] is expected, not {q!r}")
    store.insert(RATES_TABLE, {"grp": str(group), "q": float(q), "set_ms": int(now_ms), "session_id": session_id,
                               "keys": keys, "target": target, "reason": reason})


def set_sample_rate(store: Any, group: str, q: float, now_ms: int) -> None:
    """The explicit command that changes a group's rate (between tests: a lowered rate drops keys
    from the sample, a raised one adds keys; the history keeps both). A running observer takes it
    at its next start."""
    record_sample_rate(store, group, q, now_ms, reason="command")
    store.flush()


def _finite(x: float | None) -> float | None:
    return float(x) if isinstance(x, int | float) and math.isfinite(x) else None
