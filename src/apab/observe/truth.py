"""Ground truth: what the resolutions of its markets say about each relationship ever observed.

One ``obs_rel_truth`` row per relationship that has ever been in the universe, written when it is
first seen and again whenever one of its member markets is learned resolved (final prices from
Gamma, :func:`apab.runtime.resolution.resolved_prices`). The known outcomes are checked against
the relationship's feasible worlds (the evaluator's enumerated ``StateSpace``; re-enumerated from
the stored aliases and constraints after a restart):

* ``consistent_so_far`` - some feasible world still matches the known outcomes (also: none known);
* ``held`` - every member resolved and the outcome is a feasible world;
* ``violated`` - the known outcomes match no feasible world (``violation``: the members and
  outcomes known then, and the constraints already false on them; ``first_violation_ms``);
* ``ambiguous`` - a member resolved at a non-0/1 price (a 50-50 resolution) and the decisive
  outcomes known violate nothing.

``violated`` is final: the decisive (0/1) outcomes are checked whatever else resolved, and a member
resolved at a non-0/1 price never overwrites a violation; such members are listed alongside in
``ambiguous`` (JSON aliases) whatever the state.

``learned_ms`` is when this process learned the latest outcome (up to a resolution-job interval
after the fact); ``exchange_ms`` is the latest Gamma ``closedTime`` among the resolved members,
when Gamma gives one (the time trading closed, which for UMA-resolved markets usually precedes the
final settlement; see :func:`parse_gamma_time`); ``resolution_ms`` the latest Gamma ``umaEndDate``
among them (the oracle's resolution time; per member as ``uma_end_ms`` in ``outcomes``, next to
``closed_ms``; NULL when Gamma gives none). ``first_covered_ms`` is the first time the relationship
had usable books in a coverage interval (:class:`~apab.observe.coverage.CoverageTracker`), over all
sessions; ``first_seen_ms`` is only its first universe load.

What is asked: members of observed relationships once past their end date (each at most every
:data:`PAST_END_EVERY_MS`), and every unresolved member of the relationships no longer observed
("awaiting resolution": they left the universe, e.g. because a market closed) at the first check
of a session and every :data:`AWAITING_SWEEP_MS` - through the runtime's existing resolution job
(batched public Gamma reads). Nothing here trades.
"""

from __future__ import annotations

import contextlib
import json
import logging
import math
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from apab.arb.detector import parse_end_ms
from apab.observe.verify_requests import definition_hash

log = logging.getLogger(__name__)

TABLE = "obs_rel_truth"
CONSISTENT, HELD, VIOLATED, AMBIGUOUS = "consistent_so_far", "held", "violated", "ambiguous"
PAST_END_EVERY_MS = 30 * 60_000  # an observed member past its end date: asked at most this often
AWAITING_SWEEP_MS = 6 * 3_600_000  # every unresolved member of the relationships awaiting resolution
_TOL = 1e-9
_LOGGED_ERRORS = 20


def parse_gamma_time(value: Any) -> int | None:
    """Epoch ms of a Gamma timestamp (``closedTime`` is e.g. "2024-11-06 12:00:00+00"; ISO forms
    too); None when absent or unreadable."""
    if not isinstance(value, str) or not value.strip():
        return None
    text = value.strip().replace(" ", "T", 1)
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    elif len(text) > 3 and text[-3] in "+-" and text[-2:].isdigit():
        text += ":00"  # "+00" -> "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return int(dt.timestamp() * 1000)


@dataclass(slots=True)
class _Rel:
    rid: str
    def_hash: str
    members: dict[str, str]  # alias -> condition id
    constraints: tuple[str, ...]
    panel_key: str | None = None
    states: tuple[tuple[bool, ...], ...] | None = None  # feasible worlds aligned with aliases (lazy)
    aliases: tuple[str, ...] = ()
    end_ms: dict[str, int | None] = field(default_factory=dict)  # observed: condition id -> end date
    observed: bool = False  # in the universe now
    ev: Any = None  # the evaluator last seen for it (an unchanged one is not looked at again)
    state: str = CONSISTENT
    first_violation_ms: int | None = None
    violation: dict[str, Any] | None = None  # members, outcomes and false constraints (violated)
    ambiguous: list[str] = field(default_factory=list)  # aliases resolved at a non-0/1 price
    first_seen_ms: int | None = None
    last_in_universe_ms: int | None = None
    first_covered_ms: int | None = None

    @property
    def cids(self) -> set[str]:
        return set(self.members.values())


class RelTruth:
    """Keeps ``obs_rel_truth`` (see the module docstring). Called by the Observer's hooks."""

    def __init__(self, settings: Any, store: Any, *, session_id: int):
        self.store = store
        self.session_id = int(session_id)
        self.max_states = int(settings.strategy.max_states)
        self._rels: dict[str, _Rel] = {}
        self._by_cid: dict[str, set[str]] = {}
        self._final: dict[str, tuple[float, float]] = {}  # condition id -> final (yes, no)
        self._learned: dict[str, int] = {}
        self._closed: dict[str, int | None] = {}  # condition id -> Gamma closedTime (ms)
        self._uma_end: dict[str, int] = {}  # condition id -> Gamma umaEndDate (ms)
        self._covered: dict[str, int] = {}  # rid -> first coverage (also before its row exists)
        self._next_ask: dict[str, int] = {}  # observed member past its end -> not before
        self._next_sweep_ms = 0  # the first check asks about every awaiting relationship
        self._n: dict[str, float] = dict.fromkeys(("truth_rows", "truth_violated", "truth_held", "truth_errors"), 0)
        self._load()

    # ------------------------------------------------------------------ hooks
    def on_universe(self, evaluators: Mapping[str, Any], now_ms: int) -> None:
        """After a (re)load: register new relationships (a row at once), refresh changed
        definitions, and mark the ones no longer observed as awaiting resolution."""
        now_ms = int(now_ms)
        for t in self._rels.values():
            t.observed = False
        for rid, ev in evaluators.items():
            t = self._rels.get(rid)
            if t is None or t.ev is not ev:
                t = self._observe(rid, ev, t, now_ms)
            t.observed = True
            t.last_in_universe_ms = now_ms

    def _observe(self, rid: str, ev: Any, t: _Rel | None, now_ms: int) -> _Rel:
        """A new or rebuilt evaluator: (re)register when the definition changed, and read the
        members' end dates (only then: a reload of an unchanged universe costs no hashing)."""
        rel = ev.rel
        members = {m.alias: m.condition_id for m in rel.markets}
        constraints = tuple(rel.constraints)
        if t is None or t.members != members or t.constraints != constraints:
            h = definition_hash(rel)
            if t is None or t.def_hash != h:
                t = self._register(rid, h, members, constraints,
                                   first_seen_ms=t.first_seen_ms if t is not None else now_ms,
                                   panel_key=t.panel_key if t is not None else None)
                space = getattr(ev, "space", None)
                if space is not None:
                    t.aliases, t.states = tuple(space.aliases), tuple(space.states)
                self._evaluate(t, now_ms, write=True)
        t.ev = ev
        markets = getattr(ev, "markets", None) or {}
        for cid in t.cids:
            m = markets.get(cid)
            t.end_ms[cid] = parse_end_ms(m.end_date) if m is not None else None
        return t

    def set_panel_keys(self, keys: Mapping[str, str]) -> None:
        for rid, key in keys.items():
            t = self._rels.get(rid)
            if t is not None and key and t.panel_key != key:
                t.panel_key = key
                self._write(t)

    def resolution_candidates(self, now_ms: int) -> set[str]:
        now_ms = int(now_ms)
        sweep = now_ms >= self._next_sweep_ms
        if sweep:
            self._next_sweep_ms = now_ms + AWAITING_SWEEP_MS
        out: set[str] = set()
        for t in self._rels.values():
            if self._final_state(t):
                continue
            for cid in t.cids:
                if cid in self._final:
                    continue
                if not t.observed:
                    if sweep:
                        out.add(cid)
                    continue
                end = t.end_ms.get(cid)
                if end is not None and end <= now_ms and self._next_ask.get(cid, 0) <= now_ms:
                    out.add(cid)
        for cid in out:
            self._next_ask[cid] = now_ms + PAST_END_EVERY_MS
        return out

    def note_closed_time(self, condition_id: str, closed_ms: int | None, resolved_ms: int | None = None) -> None:
        """Gamma's ``closedTime`` and ``umaEndDate`` of a market found resolved (called before
        :meth:`on_market_resolved`)."""
        if closed_ms is not None:
            self._closed[str(condition_id)] = int(closed_ms)
        if resolved_ms is not None:
            self._uma_end[str(condition_id)] = int(resolved_ms)

    def note_covered(self, rid: str, start_ms: int) -> None:
        """A coverage interval of ``rid`` started (its books usable): the first one is kept."""
        rid, start_ms = str(rid), int(start_ms)
        if rid in self._covered:
            return
        self._covered[rid] = start_ms
        t = self._rels.get(rid)
        if t is not None and t.first_covered_ms is None:
            t.first_covered_ms = start_ms
            self._write(t)

    def on_market_resolved(self, condition_id: str, prices: tuple[float, float] | None, now_ms: int) -> None:
        if prices is None:  # reported by the feed: the final prices come later
            return
        cid = str(condition_id)
        yes, no = float(prices[0]), float(prices[1])
        if not all(math.isfinite(p) and 0.0 <= p <= 1.0 for p in (yes, no)):
            return
        if cid in self._final:
            return
        self._final[cid] = (yes, no)
        self._learned[cid] = int(now_ms)
        for rid in sorted(self._by_cid.get(cid, ())):
            t = self._rels.get(rid)
            if t is not None:
                self._evaluate(t, int(now_ms), write=True)

    def counters(self) -> dict[str, float]:
        out = dict(self._n)
        out["truth_relationships"] = len(self._rels)
        out["truth_awaiting"] = sum(1 for t in self._rels.values() if not t.observed and not self._final_state(t))
        return out

    def close(self, now_ms: int) -> None:  # noqa: ARG002 - the hook interface
        return

    # ------------------------------------------------------------------ evaluation
    def state_of(self, rid: str) -> str | None:
        t = self._rels.get(rid)
        return t.state if t is not None else None

    def _final_state(self, t: _Rel) -> bool:
        """Every member resolved (an ambiguous one does not stop the others being learned)."""
        return all(cid in self._final for cid in t.cids)

    def _worlds(self, t: _Rel) -> tuple[tuple[str, ...], tuple[tuple[bool, ...], ...]] | None:
        if t.states is None:
            from apab.logic.states import enumerate_states  # noqa: PLC0415

            try:
                space = enumerate_states(list(t.members), list(t.constraints), max_states=self.max_states)
            except Exception:
                self._error(f"enumerating the worlds of {t.rid}")
                return None
            t.aliases, t.states = tuple(space.aliases), tuple(space.states)
        return t.aliases, t.states

    def _evaluate(self, t: _Rel, now_ms: int, *, write: bool) -> None:
        resolved = {a: self._final[c] for a, c in t.members.items() if c in self._final}
        known = {a: p for a, p in resolved.items() if _decisive(p)}
        t.ambiguous = sorted(a for a in resolved if a not in known)
        before = t.state
        if before == VIOLATED:  # final: later outcomes (decisive or not) never undo a violation
            if write:
                self._write(t)
            return
        t.violation = None
        violated = False
        if known:
            worlds = self._worlds(t)
            if worlds is None:
                return
            aliases, states = worlds
            want = {aliases.index(a): p[0] >= 0.5 for a, p in known.items() if a in aliases}
            if not any(all(s[i] == v for i, v in want.items()) for s in states):
                violated = True
                t.state = VIOLATED
                t.violation = {"members": sorted(known), "outcomes": {a: int(p[0] >= 0.5) for a, p in known.items()},
                               "constraints": _false_constraints(t.constraints, known)}
        if not violated:
            if t.ambiguous:
                t.state = AMBIGUOUS
            else:
                t.state = HELD if known and len(known) == len(t.members) else CONSISTENT
        if t.state == VIOLATED and t.first_violation_ms is None:
            t.first_violation_ms = now_ms
            self._n["truth_violated"] += 1
        if t.state == HELD and before != HELD:
            self._n["truth_held"] += 1
        if write:
            self._write(t)

    # ------------------------------------------------------------------ rows
    def _register(self, rid: str, def_hash: str, members: dict[str, str], constraints: tuple[str, ...], *,
                  first_seen_ms: int | None, panel_key: str | None) -> _Rel:
        old = self._rels.get(rid)
        if old is not None:
            for cid in old.cids:
                self._by_cid.get(cid, set()).discard(rid)
        t = _Rel(rid, def_hash, dict(members), tuple(constraints), panel_key=panel_key, first_seen_ms=first_seen_ms,
                 first_covered_ms=old.first_covered_ms if old is not None else self._covered.get(rid))
        if old is not None:
            t.first_violation_ms = None  # a new definition is judged afresh
            t.last_in_universe_ms = old.last_in_universe_ms
        self._rels[rid] = t
        for cid in t.cids:
            self._by_cid.setdefault(cid, set()).add(rid)
        return t

    def _write(self, t: _Rel) -> None:
        outcomes = {}
        for alias, cid in sorted(t.members.items()):
            if cid in self._final:
                yes, no = self._final[cid]
                outcomes[cid] = {"alias": alias, "yes": yes, "no": no, "learned_ms": self._learned.get(cid),
                                 "closed_ms": self._closed.get(cid), "uma_end_ms": self._uma_end.get(cid)}
        learned = [v["learned_ms"] for v in outcomes.values() if v["learned_ms"] is not None]
        closed = [v["closed_ms"] for v in outcomes.values() if v["closed_ms"] is not None]
        resolved = [v["uma_end_ms"] for v in outcomes.values() if v["uma_end_ms"] is not None]
        row: dict[str, Any] = {
            "rid": t.rid, "panel_key": t.panel_key, "def_hash": t.def_hash, "members": dict(sorted(t.members.items())),
            "constraints": list(t.constraints), "state": t.state, "resolved_members": len(outcomes),
            "total_members": len(t.members), "outcomes": outcomes, "first_violation_ms": t.first_violation_ms,
            "learned_ms": max(learned) if learned else None, "exchange_ms": max(closed) if closed else None,
            "first_seen_ms": t.first_seen_ms, "last_in_universe_ms": t.last_in_universe_ms,
            "session_id": self.session_id, "violation": t.violation, "ambiguous": list(t.ambiguous),
            "first_covered_ms": t.first_covered_ms, "resolution_ms": max(resolved) if resolved else None,
        }
        self.store.upsert(TABLE, row)
        self._n["truth_rows"] += 1

    def _load(self) -> None:
        """Restore every relationship's row and the outcomes they hold (a previous run's)."""
        try:
            self.store.flush()
            rows = self.store.query(f"SELECT * FROM {TABLE}")
        except Exception:
            self._error("loading the ground-truth rows")
            return
        owns = getattr(self.store, "owns", None)  # a worker process restores its own relationships' rows
        owns = owns if callable(owns) else None
        for r in rows:
            try:
                members = json.loads(r["members"] or "{}")
                constraints = tuple(json.loads(r["constraints"] or "[]"))
                outcomes = json.loads(r["outcomes"] or "{}")
            except (TypeError, ValueError):
                self._error(f"reading the ground-truth row of {r['rid']}", trace=False)
                continue
            if not isinstance(members, dict) or not isinstance(outcomes, dict):
                continue
            if owns is not None and not owns(str(r["rid"])):  # another worker process's relationship
                continue
            t = self._register(str(r["rid"]), str(r["def_hash"] or ""), {str(a): str(c) for a, c in members.items()},
                               tuple(str(c) for c in constraints), first_seen_ms=r["first_seen_ms"],
                               panel_key=r["panel_key"])
            t.state = str(r["state"])
            t.first_violation_ms = r["first_violation_ms"]
            covered = r["first_covered_ms"]  # (the store adds the column when it opens an older file)
            if covered is not None:
                t.first_covered_ms = int(covered)
                self._covered.setdefault(t.rid, int(covered))
            t.last_in_universe_ms = r["last_in_universe_ms"]
            with contextlib.suppress(TypeError, ValueError):
                v = json.loads(r["violation"]) if r["violation"] else None
                t.violation = v if isinstance(v, dict) else None
            for cid, o in outcomes.items():
                if isinstance(o, dict) and o.get("yes") is not None and o.get("no") is not None:
                    self._final.setdefault(str(cid), (float(o["yes"]), float(o["no"])))
                    if o.get("learned_ms") is not None:
                        self._learned.setdefault(str(cid), int(o["learned_ms"]))
                    if o.get("closed_ms") is not None:
                        self._closed.setdefault(str(cid), int(o["closed_ms"]))
                    if o.get("uma_end_ms") is not None:
                        self._uma_end.setdefault(str(cid), int(o["uma_end_ms"]))
        if rows:
            log.info("ground truth: %d relationship(s) restored from observe.db", len(rows))

    def _error(self, where: str, *, trace: bool = True) -> None:
        self._n["truth_errors"] += 1
        n = int(self._n["truth_errors"])
        if n <= _LOGGED_ERRORS or n % 1000 == 0:
            log.warning("ground truth: %s failed (error %d)", where, n, exc_info=trace)


def _decisive(prices: tuple[float, float]) -> bool:
    yes, no = prices
    return (abs(yes - 1.0) <= _TOL and abs(no) <= _TOL) or (abs(yes) <= _TOL and abs(no - 1.0) <= _TOL)


def _false_constraints(constraints: Iterable[str], known: Mapping[str, tuple[float, float]]) -> list[str]:
    """The constraints already false on the known outcomes (three-valued; may be empty when only
    their conjunction fails)."""
    from apab.logic.dsl import evaluate, parse_constraint  # noqa: PLC0415

    assignment = {a: p[0] >= 0.5 for a, p in known.items()}
    out = []
    for line in constraints:
        try:
            if evaluate(parse_constraint(line), assignment) is False:
                out.append(line)
        except Exception:  # noqa: S112 - a malformed stored constraint is simply not listed
            continue
    return out
