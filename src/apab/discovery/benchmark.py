"""Discovery benchmark: gold sets, offline prompt export, reply scoring, sampling, merging
adjudications and live runs (``apab discover benchmark export|score|sample|merge|run``).

Nothing here touches the relationship database or trades: a benchmark measures how well a
proposer configuration (model, effort, prompt notes, runs) finds the relationships of a fixed
set of candidate groups, how often it claims something wrong, and what it costs.

Gold file (JSON, ``GOLD_FORMAT`` version ``GOLD_VERSION``)::

    {"format": "apab-discovery-gold", "version": 1, "name", "created", "as_of", "notes",
     "groups": [{"id", "kind", "markets": [Market as dict], "events": [Event as dict],
                 "gold": [ITEM], "traps": [ITEM], "unknown": [ITEM], ...}]}

The order of a group's ``markets`` defines its refs ``M1..Mn`` (``prompts.market_refs``), which
items and replies use. Markets and events round-trip exactly (``market_from_dict`` /
``event_from_dict``: JSON lists become the dataclasses' tuples again; an unknown field is an
error, a missing optional one takes its default). ``as_of`` is when the market data was taken
(the catalog snapshot): the prompts' "Current time" (the "live_now" note) and the code ladders'
``now`` default to it, so every export, run and score of one gold file sees the same moment.

An ITEM is ``{"id", "markets": {ALIAS: "M1", ...}, "constraints": [DSL lines], "basis": why it
is in this list, ...}`` (traps also carry a "counterexample"; any other key is kept as is):

* ``gold``: relationships that hold in every world (found = implied by a reply);
* ``traps``: claims known to be WRONG (a reply implying one is a mistake);
* ``unknown``: claims seen but not yet adjudicated (listed, never counted as right or wrong).

Reply files: ``<replies>/<config>/<group>.r<k>.json`` (repeat k = 1, 2, ...) holding
``{"format": "apab-discovery-reply", "version": 1, "group", "config", "repeat", "reply":
{"relationships": [...], "notes": ...}, "usage": {"model", "input_tokens", "output_tokens"} |
[such dicts] (optional)}``; a bare proposer reply (an object with "relationships") is accepted
too. ``"error"`` instead of ``"reply"`` marks a failed call (counted, scored as no proposals).

Scoring (``score``). A proposal is parsed like the pipeline reads it (``parse_proposal``: every
market ref known, every constraint parses, every alias it uses declared; else MALFORMED) and its
aliases are replaced by the refs, so proposals with different aliases compare. Implication:
``P |= g`` iff no assignment of the markets satisfies P and not g (``Premises.implies``:
``apab.logic.states.enumerate_states`` over P's part connected to g plus ``not (g)``, the rest
of P checked for satisfiability on its own; brute force over at most ``BRUTE_FORCE_MAX_VARS``
markets when the enumeration gives up; else UNDECIDED - counted, never silently dropped).

* recall of a repeat: the gold items implied by ALL of that repeat's parsed proposals in the
  group (the union of the relationships a run proposed), over every gold item of the file;
* union@N: the same with the proposals of the first N repeats together;
* precision: each proposal is SUPPORTED (implied by the group's gold), TRAP (it implies a trap,
  or a trap the repeat hits is no longer implied without it), UNKNOWN (neither; "listed" when it
  says the same as an ``unknown`` item: each implies the other) or MALFORMED;
* mistakes: trap hits, the traps implied by a repeat's proposals of the group;
* cost: the reply files' usage priced with ``llm.estimate_cost`` (replies without usage: unpriced,
  counted);
* the code ladders (``ladders.find_ladders`` on each group's markets and events, ``now`` = as_of)
  are scored as config ``CODE_CONFIG``, and every config also united with them.
"""

from __future__ import annotations

import hashlib
import itertools
import json
import logging
import random
import re
import sqlite3
import statistics
import textwrap
import threading
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import asdict, dataclass, field, fields
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from apab.config import PROMPT_NOTES, Settings
from apab.logic.dsl import (
    And,
    DSLError,
    Node,
    Not,
    evaluate,
    parse_constraint,
    strip_comment,
    to_text,
    variables,
)
from apab.logic.dsl import Var as _Var
from apab.logic.states import InfeasibleConstraints, TooManyStates, WorkBudgetExhausted, enumerate_states
from apab.models import Event, Market
from apab.storage.db import Database

log = logging.getLogger(__name__)

GOLD_FORMAT = "apab-discovery-gold"
GOLD_VERSION = 1
REPLY_FORMAT = "apab-discovery-reply"
REPLY_VERSION = 1
EXPORT_FORMAT = "apab-discovery-export"
EXPORT_VERSION = 1
CODE_CONFIG = "code"  # the code ladders, scored like a config
UNION_SEP = "+"  # "a+b": the union of configs a and b
PURPOSE = "benchmark"  # llm_calls.purpose of the calls `run` makes
WRAP_AT = 1500  # export: longer lines are wrapped (as SCRATCH/haiku_test/build_set.py did)
BRUTE_FORCE_MAX_VARS = 16
_MANY_WORLDS = "feasible worlds"  # in enumerate_states' TooManyStates message when the world bound was passed
VERDICTS = ("valid", "invalid", "uncertain")
ITEM_LISTS = ("gold", "traps", "unknown")
SUPPORTED, TRAP, UNKNOWN, MALFORMED = "supported", "trap", "unknown", "malformed"
_REPLY_FILE_RE = re.compile(r"^(?P<group>.+)\.r(?P<repeat>[1-9][0-9]*)\.json$")
_CONFIG_NAME_RE = re.compile(r"^[A-Za-z0-9_][A-Za-z0-9_.-]*$")
LIQUIDITY_BUCKETS = (1_000.0, 10_000.0, 100_000.0)  # sample: < $1k, $1k-10k, $10k-100k, >= $100k
SAMPLE_STRATA = ("intra", "cross", "mixed_same_tag", "mixed_random")
SAMPLE_SHARES = (12, 10, 4, 4)  # per 30 groups, as in the gold v1 test set


class BenchmarkError(ValueError):
    """A malformed gold, reply, adjudication or configuration file (the message says where)."""


# ------------------------------------------------------------------------------------ data


def _tuple_fields(cls: type) -> frozenset[str]:
    return frozenset(f.name for f in fields(cls) if "tuple" in str(f.type))


_MARKET_FIELDS = frozenset(f.name for f in fields(Market))
_EVENT_FIELDS = frozenset(f.name for f in fields(Event))
_MARKET_TUPLES = _tuple_fields(Market)
_EVENT_TUPLES = _tuple_fields(Event)


def _from_dict(cls: type, names: frozenset[str], tuples: frozenset[str], data: Any, what: str) -> Any:
    if not isinstance(data, Mapping):
        raise BenchmarkError(f"{what}: expected an object, got {type(data).__name__}")
    unknown = sorted(set(data) - names)
    if unknown:
        raise BenchmarkError(f"{what}: unknown field(s) {', '.join(unknown)}")
    kwargs = {k: (tuple(v) if k in tuples and isinstance(v, list) else v) for k, v in data.items()}
    try:
        return cls(**kwargs)
    except TypeError as exc:
        raise BenchmarkError(f"{what}: {exc}") from None


# Informational catalog figures (Market.volume ...) that are left out while unknown, so gold files
# written before they existed round-trip exactly.
_MARKET_OPTIONAL = ("volume", "volume_24h", "liquidity")


def market_to_dict(m: Market) -> dict[str, Any]:
    """Every field of ``m`` (tuples become JSON lists), but the :data:`_MARKET_OPTIONAL` ones only
    when known."""
    d = asdict(m)
    for k in _MARKET_OPTIONAL:
        if d.get(k) is None:
            d.pop(k, None)
    return d


def market_from_dict(data: Any, what: str = "market") -> Market:
    """The Market of ``market_to_dict`` (also after a JSON round trip): exact, tuples included."""
    return _from_dict(Market, _MARKET_FIELDS, _MARKET_TUPLES, data, what)


def event_to_dict(e: Event) -> dict[str, Any]:
    return asdict(e)


def event_from_dict(data: Any, what: str = "event") -> Event:
    """The Event of ``event_to_dict`` (also after a JSON round trip): exact, tuples included."""
    return _from_dict(Event, _EVENT_FIELDS, _EVENT_TUPLES, data, what)


@dataclass
class GoldGroup:
    """One group of a gold file. ``gold`` / ``traps`` / ``unknown`` hold the items as dicts
    (see the module docstring); ``extra`` any other key of the group (kept as is)."""

    id: str
    kind: str
    markets: list[Market]
    events: list[Event]
    gold: list[dict[str, Any]] = field(default_factory=list)
    traps: list[dict[str, Any]] = field(default_factory=list)
    unknown: list[dict[str, Any]] = field(default_factory=list)
    extra: dict[str, Any] = field(default_factory=dict)

    @property
    def refs(self) -> dict[str, Market]:
        """``M1..Mn`` -> market, in ``markets`` order (``prompts.market_refs``)."""
        return {f"M{i}": m for i, m in enumerate(self.markets, start=1)}

    @property
    def events_by_id(self) -> dict[str, Event]:
        return {e.event_id: e for e in self.events}

    def items(self, which: str) -> list[dict[str, Any]]:
        return getattr(self, which)


@dataclass
class GoldSet:
    name: str
    created: str
    groups: list[GoldGroup]
    notes: str = ""
    as_of: str | None = None  # when the market data was taken (default "now" of prompts and ladders)
    extra: dict[str, Any] = field(default_factory=dict)

    def group(self, gid: str) -> GoldGroup:
        for g in self.groups:
            if g.id == gid:
                return g
        raise KeyError(gid)

    def counts(self) -> dict[str, int]:
        return {"groups": len(self.groups), "markets": sum(len(g.markets) for g in self.groups),
                **{k: sum(len(g.items(k)) for g in self.groups) for k in ITEM_LISTS}}


_GROUP_KEYS = ("id", "kind", "markets", "events", *ITEM_LISTS)
_GOLD_KEYS = ("format", "version", "name", "created", "as_of", "notes", "groups")


def gold_to_dict(gold: GoldSet) -> dict[str, Any]:
    groups = []
    for g in gold.groups:
        d: dict[str, Any] = {"id": g.id, "kind": g.kind}
        d |= {k: v for k, v in g.extra.items() if k not in _GROUP_KEYS}
        d |= {"markets": [market_to_dict(m) for m in g.markets], "events": [event_to_dict(e) for e in g.events],
              "gold": g.gold, "traps": g.traps, "unknown": g.unknown}
        groups.append(d)
    out: dict[str, Any] = {"format": GOLD_FORMAT, "version": GOLD_VERSION, "name": gold.name,
                           "created": gold.created, "as_of": gold.as_of, "notes": gold.notes}
    out |= {k: v for k, v in gold.extra.items() if k not in _GOLD_KEYS}
    out["groups"] = groups
    return out


def _check_item(item: Any, what: str) -> dict[str, Any]:
    if not isinstance(item, Mapping):
        raise BenchmarkError(f"{what}: expected an object")
    for key in ("id", "markets", "constraints", "basis"):
        if key not in item:
            raise BenchmarkError(f"{what}: missing {key!r}")
    if not isinstance(item["markets"], Mapping) or not all(isinstance(v, str) for v in item["markets"].values()):
        raise BenchmarkError(f"{what}: 'markets' must map aliases to refs")
    if not isinstance(item["constraints"], list) or not all(isinstance(c, str) for c in item["constraints"]):
        raise BenchmarkError(f"{what}: 'constraints' must be a list of strings")
    return dict(item)


def gold_from_dict(data: Any, what: str = "gold file") -> GoldSet:
    """Parse and check a gold file's JSON (format, version, unique ids, every item well formed:
    its refs exist and its constraints parse; see ``check_gold`` for the logical checks)."""
    if not isinstance(data, Mapping) or data.get("format") != GOLD_FORMAT:
        raise BenchmarkError(f"{what}: not an {GOLD_FORMAT} file")
    if data.get("version") != GOLD_VERSION:
        raise BenchmarkError(f"{what}: version {data.get('version')!r} is not supported (expected {GOLD_VERSION})")
    if not isinstance(data.get("groups"), list):
        raise BenchmarkError(f"{what}: 'groups' must be a list")
    groups: list[GoldGroup] = []
    seen_groups: set[str] = set()
    seen_items: set[str] = set()
    for gi, gd in enumerate(data["groups"]):
        where = f"{what}: group #{gi + 1}"
        if not isinstance(gd, Mapping) or not isinstance(gd.get("id"), str) or not gd["id"]:
            raise BenchmarkError(f"{where}: missing id")
        gid = gd["id"]
        where = f"{what}: group {gid}"
        if gid in seen_groups:
            raise BenchmarkError(f"{where}: duplicate group id")
        seen_groups.add(gid)
        markets = [market_from_dict(m, f"{where} market #{i + 1}") for i, m in enumerate(gd.get("markets") or [])]
        events = [event_from_dict(e, f"{where} event #{i + 1}") for i, e in enumerate(gd.get("events") or [])]
        lists: dict[str, list[dict[str, Any]]] = {}
        for key in ITEM_LISTS:
            raw = gd.get(key) or []
            if not isinstance(raw, list):
                raise BenchmarkError(f"{where}: {key!r} must be a list")
            lists[key] = [_check_item(it, f"{where} {key} #{i + 1}") for i, it in enumerate(raw)]
        group = GoldGroup(id=gid, kind=str(gd.get("kind") or ""), markets=markets, events=events, **lists,
                          extra={k: v for k, v in gd.items() if k not in _GROUP_KEYS})
        refs = set(group.refs)
        for key in ITEM_LISTS:
            for it in group.items(key):
                if it["id"] in seen_items:
                    raise BenchmarkError(f"{where}: duplicate item id {it['id']!r}")
                seen_items.add(it["id"])
                claim, problem = parse_claim(it["markets"], it["constraints"], refs)
                if claim is None:
                    raise BenchmarkError(f"{where} {key} item {it['id']}: {problem}")
        groups.append(group)
    return GoldSet(name=str(data.get("name") or ""), created=str(data.get("created") or ""), groups=groups,
                   notes=str(data.get("notes") or ""), as_of=data.get("as_of") or None,
                   extra={k: v for k, v in data.items() if k not in _GOLD_KEYS})


def load_gold(path: str | Path) -> GoldSet:
    try:
        data = json.loads(Path(path).read_text())
    except (OSError, json.JSONDecodeError) as exc:
        raise BenchmarkError(f"cannot read gold file {path}: {exc}") from None
    return gold_from_dict(data, f"gold file {path}")


def save_gold(gold: GoldSet, path: str | Path) -> None:
    """Write ``gold`` (indented JSON, keys in a fixed order, so diffs stay readable)."""
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(gold_to_dict(gold), indent=1, ensure_ascii=False) + "\n")


# ------------------------------------------------------------------------------------ claims


@dataclass(frozen=True)
class Claim:
    """A parsed relationship claim: its constraints with every alias replaced by its market ref
    (so claims with different aliases compare), and the refs they use."""

    nodes: tuple[Node, ...]
    refs: frozenset[str]
    title: str = ""
    raw: Any = None  # the proposal / item it came from

    def text(self) -> list[str]:
        return [to_text(n) for n in self.nodes]


def _rename(node: Node, mapping: Mapping[str, str]) -> Node:
    """``node`` with every variable renamed through ``mapping``."""
    if isinstance(node, _Var):
        return _Var(mapping[node.name])
    kwargs: dict[str, Any] = {}
    for f in fields(node):  # type: ignore[arg-type]
        value = getattr(node, f.name)
        if isinstance(value, Node):
            kwargs[f.name] = _rename(value, mapping)
        elif isinstance(value, tuple):
            kwargs[f.name] = tuple(_rename(v, mapping) if isinstance(v, Node) else v for v in value)
        else:
            kwargs[f.name] = value
    return type(node)(**kwargs)


def _ref_of(ref: Any, refs: Iterable[str]) -> str | None:
    """A reply's market ref as the pipeline reads it (``pipeline.proposal_to_relationship``):
    stripped, exact or upper case."""
    known = set(refs)
    text = str(ref).strip()
    if text in known:
        return text
    return text.upper() if text.upper() in known else None


def parse_claim(markets: Mapping[str, Any], constraints: Sequence[Any], refs: Iterable[str],
                title: str = "", raw: Any = None) -> tuple[Claim | None, str]:
    """(claim, "") or (None, why it is malformed): no markets, an unknown ref, a constraint
    that does not parse, no constraint, or a constraint using an alias not declared in
    ``markets``. Comment-only and blank lines are skipped (as the pipeline does)."""
    refs = set(refs)
    a2r: dict[str, str] = {}
    for alias, ref in markets.items():
        r = _ref_of(ref, refs)
        if r is None:
            return None, f"unknown market ref {ref!r} (alias {alias!r})"
        a2r[str(alias).strip()] = r
    if not a2r:
        return None, "no markets"
    nodes: list[Node] = []
    for c in constraints:
        text = strip_comment(str(c))
        if not text.strip():
            continue
        try:
            nodes.append(parse_constraint(text))
        except DSLError as exc:
            return None, f"constraint {str(c)!r} does not parse: {exc}"
    if not nodes:
        return None, "no constraint"
    used: set[str] = set().union(*(variables(n) for n in nodes))
    undeclared = sorted(used - set(a2r))
    if undeclared:
        return None, f"undeclared alias(es) {', '.join(undeclared)}"
    renamed = tuple(_rename(n, a2r) for n in nodes)
    return Claim(renamed, frozenset(a2r[a] for a in used), title, raw), ""


def parse_proposal(proposal: Any, refs: Iterable[str]) -> tuple[Claim | None, str]:
    """One proposer relationship ({"title", "markets": [{"ref", "alias"}], "constraints", ...})."""
    if not isinstance(proposal, Mapping):
        return None, "not an object"
    markets: dict[str, Any] = {}
    items = proposal.get("markets")
    if not isinstance(items, list):
        return None, "no markets"
    for item in items:
        if not isinstance(item, Mapping) or "ref" not in item or "alias" not in item:
            return None, "a market entry without ref / alias"
        alias = str(item["alias"]).strip()
        if alias in markets:
            return None, f"alias {alias!r} declared twice"
        markets[alias] = item["ref"]
    constraints = proposal.get("constraints")
    if not isinstance(constraints, list):
        return None, "no constraints"
    return parse_claim(markets, constraints, refs, str(proposal.get("title") or ""), proposal)


def item_claim(item: Mapping[str, Any], refs: Iterable[str]) -> Claim:
    """The claim of a gold / trap / unknown item (``gold_from_dict`` checked it parses)."""
    claim, problem = parse_claim(item["markets"], item["constraints"], refs, str(item.get("title") or ""), item)
    if claim is None:
        raise BenchmarkError(f"item {item.get('id')}: {problem}")
    return claim


# ------------------------------------------------------------------------------------ implication


def _brute_force(nodes: Sequence[Node], names: Sequence[str]) -> bool:
    for values in itertools.product((False, True), repeat=len(names)):
        world = dict(zip(names, values, strict=True))
        if all(evaluate(n, world) is True for n in nodes):
            return True
    return False


def satisfiable(nodes: Sequence[Node]) -> bool | None:
    """Whether some assignment satisfies every node: ``enumerate_states``. When it stops because
    it found more worlds than its bound, they are satisfiable; when it gives up for the work it
    did (or anything else), brute force over at most BRUTE_FORCE_MAX_VARS variables; else None
    (undecided - never guessed)."""
    if not nodes:
        return True
    names = sorted(set().union(*(variables(n) for n in nodes)))
    try:
        enumerate_states(names, list(nodes))
        return True
    except InfeasibleConstraints:
        return False
    except TooManyStates as exc:
        if _MANY_WORLDS in str(exc) and not isinstance(exc, WorkBudgetExhausted):
            return True  # "more than N feasible worlds": at least one exists
        if len(names) <= BRUTE_FORCE_MAX_VARS:
            return _brute_force(nodes, names)
        return None


def _negation(goal: Sequence[Node]) -> Node:
    return Not(goal[0]) if len(goal) == 1 else Not(And(tuple(goal)))


class Premises:
    """A set of claims (``P``) to test implications against. ``implies(goal)`` is True when
    no assignment satisfies P and not goal, False when one does, None when undecided.

    Only the part of P connected to the goal's markets (through shared markets) is enumerated
    with the goal; the rest of P is checked for satisfiability on its own (cached), because P
    implies everything when it is unsatisfiable."""

    def __init__(self, claims: Iterable[Claim]):
        self.nodes: list[Node] = [n for c in claims for n in c.nodes]
        self._vars = [variables(n) for n in self.nodes]
        self._component_sat: dict[frozenset[int], bool | None] = {}
        self._components = self._split()

    def _split(self) -> list[frozenset[int]]:
        parent = list(range(len(self.nodes)))

        def find(i: int) -> int:
            while parent[i] != i:
                parent[i] = parent[parent[i]]
                i = parent[i]
            return i

        owner: dict[str, int] = {}
        for i, vs in enumerate(self._vars):
            for v in vs:
                if v in owner:
                    parent[find(i)] = find(owner[v])
                else:
                    owner[v] = i
        comps: dict[int, set[int]] = {}
        for i in range(len(self.nodes)):
            comps.setdefault(find(i), set()).add(i)
        return [frozenset(c) for c in comps.values()]

    def _sat(self, comp: frozenset[int]) -> bool | None:
        if comp not in self._component_sat:
            self._component_sat[comp] = satisfiable([self.nodes[i] for i in sorted(comp)])
        return self._component_sat[comp]

    def consistent(self) -> bool | None:
        """Whether P itself is satisfiable (None: undecided)."""
        results = [self._sat(c) for c in self._components]
        if any(r is False for r in results):
            return False
        return None if any(r is None for r in results) else True

    def implies(self, goal: Claim | Sequence[Node]) -> bool | None:
        nodes = list(goal.nodes if isinstance(goal, Claim) else goal)
        if not nodes:
            return True
        reach: set[str] = set().union(*(variables(n) for n in nodes))
        linked: set[int] = set()
        for comp in self._components:
            if any(self._vars[i] & reach for i in comp):
                linked |= comp
        sat = satisfiable([self.nodes[i] for i in sorted(linked)] + [_negation(nodes)])
        if sat is False:
            return True
        rest = [c for c in self._components if not (c & linked)]
        rest_sat = [self._sat(c) for c in rest]
        if any(r is False for r in rest_sat):
            return True  # P is unsatisfiable: it implies everything
        if sat is None or any(r is None for r in rest_sat):
            return None
        return False


def implies(premises: Iterable[Claim], goal: Claim) -> bool | None:
    """``P |= goal`` (see ``Premises``)."""
    return Premises(premises).implies(goal)


def check_gold(gold: GoldSet) -> list[str]:
    """Logical problems of a gold set: a trap or an unknown item implied by its group's gold
    (the gold would then contain a wrong claim, or the item is already decided), and gold items
    that cannot all hold together. Empty when consistent."""
    problems: list[str] = []
    for g in gold.groups:
        refs = set(g.refs)
        gold_claims = [item_claim(it, refs) for it in g.gold]
        p = Premises(gold_claims)
        if p.consistent() is False:
            problems.append(f"group {g.id}: the gold items contradict each other")
            continue
        for key in ("traps", "unknown"):
            for it in g.items(key):
                if p.implies(item_claim(it, refs)) is True:
                    problems.append(f"group {g.id}: {key[:-1] if key == 'traps' else key} item {it['id']} is "
                                    "implied by the gold")
    return problems


# ------------------------------------------------------------------------------------ replies


@dataclass
class Reply:
    group: str
    config: str
    repeat: int
    proposals: list[Any]  # the reply's "relationships"
    usage: list[dict[str, Any]] = field(default_factory=list)
    error: str | None = None
    path: str = ""


def reply_path(root: str | Path, config: str, group: str, repeat: int) -> Path:
    return Path(root) / config / f"{group}.r{repeat}.json"


def reply_to_dict(group: str, config: str, repeat: int, reply: Mapping[str, Any] | None, *,
                  usage: Sequence[Mapping[str, Any]] | Mapping[str, Any] | None = None, error: str | None = None,
                  **meta: Any) -> dict[str, Any]:
    out: dict[str, Any] = {"format": REPLY_FORMAT, "version": REPLY_VERSION, "group": group, "config": config,
                           "repeat": repeat}
    out |= meta
    if error is not None:
        out["error"] = error
    else:
        out["reply"] = dict(reply or {})
    if usage:
        out["usage"] = [dict(u) for u in usage] if isinstance(usage, Sequence) else dict(usage)
    return out


def write_reply(root: str | Path, config: str, group: str, repeat: int, data: Mapping[str, Any]) -> Path:
    p = reply_path(root, config, group, repeat)
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(data, indent=1, ensure_ascii=False) + "\n")
    tmp.replace(p)
    return p


def _usage_list(raw: Any, what: str) -> list[dict[str, Any]]:
    if raw is None:
        return []
    items = raw if isinstance(raw, list) else [raw]
    out = []
    for u in items:
        if not isinstance(u, Mapping) or not isinstance(u.get("model"), str):
            raise BenchmarkError(f"{what}: usage needs a model")
        try:
            out.append({"model": u["model"], "input_tokens": int(u.get("input_tokens") or 0),
                        "output_tokens": int(u.get("output_tokens") or 0)})
        except (TypeError, ValueError):
            raise BenchmarkError(f"{what}: usage token counts must be integers") from None
    return out


def read_reply(path: str | Path, config: str, group: str, repeat: int) -> Reply:
    what = f"reply file {path}"
    try:
        data = json.loads(Path(path).read_text())
    except (OSError, json.JSONDecodeError) as exc:
        raise BenchmarkError(f"cannot read {what}: {exc}") from None
    if not isinstance(data, Mapping):
        raise BenchmarkError(f"{what}: expected an object")
    if data.get("format") == REPLY_FORMAT:
        if data.get("version") != REPLY_VERSION:
            raise BenchmarkError(f"{what}: version {data.get('version')!r} is not supported")
        usage = _usage_list(data.get("usage"), what)
        if data.get("error") is not None:
            return Reply(group, config, repeat, [], usage, str(data["error"]), str(path))
        body = data.get("reply")
    elif "relationships" in data:
        body, usage = data, _usage_list(data.get("usage"), what)
    else:
        raise BenchmarkError(f"{what}: neither an {REPLY_FORMAT} file nor a proposer reply")
    if not isinstance(body, Mapping) or not isinstance(body.get("relationships", []), list):
        raise BenchmarkError(f"{what}: the reply has no 'relationships' list")
    return Reply(group, config, repeat, list(body.get("relationships") or []), usage, None, str(path))


def load_replies(root: str | Path, gold: GoldSet) -> dict[str, dict[tuple[str, int], Reply]]:
    """config -> {(group, repeat): reply} for every ``<config>/<group>.r<k>.json`` under
    ``root``. A file of an unknown group, a config named ``CODE_CONFIG`` or with ``UNION_SEP``
    in its name, or any other JSON file in a config directory is an error (nothing is ignored
    silently)."""
    root = Path(root)
    if not root.is_dir():
        raise BenchmarkError(f"replies directory {root} does not exist")
    groups = {g.id for g in gold.groups}
    out: dict[str, dict[tuple[str, int], Reply]] = {}
    for cdir in sorted(p for p in root.iterdir() if p.is_dir()):
        config = cdir.name
        if config == CODE_CONFIG or UNION_SEP in config or not _CONFIG_NAME_RE.match(config):
            raise BenchmarkError(f"{cdir}: {config!r} cannot be a config name (reserved or invalid)")
        replies: dict[tuple[str, int], Reply] = {}
        for f in sorted(cdir.iterdir()):
            if f.suffix != ".json":
                continue
            mo = _REPLY_FILE_RE.match(f.name)
            if mo is None:
                raise BenchmarkError(f"{f}: not named <group>.r<k>.json")
            gid, k = mo["group"], int(mo["repeat"])
            if gid not in groups:
                raise BenchmarkError(f"{f}: group {gid!r} is not in the gold file")
            replies[(gid, k)] = read_reply(f, config, gid, k)
        if replies:
            out[config] = replies
    return out


# ------------------------------------------------------------------------------------ scoring


@dataclass
class _Parsed:
    claims: list[Claim]  # the well-formed proposals
    malformed: list[dict[str, Any]]


def _parse_reply(reply: Reply, refs: set[str]) -> _Parsed:
    claims, bad = [], []
    for i, prop in enumerate(reply.proposals):
        claim, problem = parse_proposal(prop, refs)
        if claim is None:
            title = prop.get("title") if isinstance(prop, Mapping) else None
            bad.append({"index": i, "title": title, "problem": problem})
        else:
            claims.append(claim)
    return _Parsed(claims, bad)


@dataclass
class _GroupData:
    group: GoldGroup
    refs: set[str]
    gold: list[Claim]
    traps: list[Claim]
    unknown: list[Claim]
    gold_premises: Premises


def _group_data(gold: GoldSet) -> list[_GroupData]:
    out = []
    for g in gold.groups:
        refs = set(g.refs)
        gc = [item_claim(it, refs) for it in g.gold]
        out.append(_GroupData(g, refs, gc, [item_claim(it, refs) for it in g.traps],
                              [item_claim(it, refs) for it in g.unknown], Premises(gc)))
    return out


def _hits(premises: Premises, goals: Sequence[Claim]) -> tuple[list[int], int]:
    """(indexes of the goals P implies, how many were undecided)."""
    hit, undecided = [], 0
    for i, goal in enumerate(goals):
        r = premises.implies(goal)
        if r is True:
            hit.append(i)
        elif r is None:
            undecided += 1
    return hit, undecided


def _proposal_classes(gd: _GroupData, claims: Sequence[Claim], trap_hits: Sequence[int]) -> tuple[list[str], int]:
    """Class of each well-formed proposal (SUPPORTED / TRAP / UNKNOWN) and the undecided count."""
    undecided = 0
    classes: list[str] = []
    for i, c in enumerate(claims):
        r = gd.gold_premises.implies(c)
        undecided += r is None
        if r is True:
            classes.append(SUPPORTED)
            continue
        own = Premises([c])
        alone = [own.implies(t) for t in gd.traps]
        undecided += sum(x is None for x in alone)
        if any(x is True for x in alone):
            classes.append(TRAP)
            continue
        if trap_hits:
            without = Premises([x for j, x in enumerate(claims) if j != i])
            needed = [without.implies(gd.traps[t]) for t in trap_hits]
            undecided += sum(x is None for x in needed)
            if any(x is False for x in needed):
                classes.append(TRAP)
                continue
        classes.append(UNKNOWN)
    return classes, undecided


def _listed(gd: _GroupData, claim: Claim) -> str | None:
    """The id of the ``unknown`` item saying the same as ``claim`` (each implies the other)."""
    for item, u in zip(gd.group.unknown, gd.unknown, strict=True):
        if implies([claim], u) is True and implies([u], claim) is True:
            return str(item["id"])
    return None


def _cost(replies: Iterable[Reply]) -> dict[str, Any]:
    from apab.discovery.llm import estimate_cost

    usd, priced, unpriced = 0.0, 0, 0
    for r in replies:
        if r.usage:
            priced += 1
            usd += sum(estimate_cost(u["model"], u["input_tokens"], u["output_tokens"]) for u in r.usage)
        else:
            unpriced += 1
    return {"usd": usd, "replies_priced": priced, "replies_unpriced": unpriced}


def _score_claims(data: Sequence[_GroupData], claims_by_group: Mapping[str, list[Claim]]) -> dict[str, Any]:
    """Recall and trap hits of one set of claims per group (a repeat, a union of repeats or configs)."""
    found, total, undecided = 0, 0, 0
    trap_hits: list[dict[str, Any]] = []
    per_group: dict[str, int] = {}
    inconsistent: list[str] = []
    for gd in data:
        claims = claims_by_group.get(gd.group.id, [])
        p = Premises(claims)
        if claims and p.consistent() is False:
            inconsistent.append(gd.group.id)
        hit, und = _hits(p, gd.gold)
        thit, tund = _hits(p, gd.traps)
        undecided += und + tund
        per_group[gd.group.id] = len(hit)
        found += len(hit)
        total += len(gd.gold)
        trap_hits += [{"group": gd.group.id, "trap": gd.group.traps[t]["id"],
                       "title": gd.group.traps[t].get("title", "")} for t in thit]
    return {"found": found, "gold": total, "recall": found / total if total else None, "trap_hits": trap_hits,
            "mistakes": len(trap_hits), "undecided": undecided, "inconsistent": inconsistent, "groups": per_group}


def _code_claims(gold: GoldSet, settings: Settings, now: datetime | None) -> dict[str, list[Claim]]:
    """What the code finds in each group - the code ladders (``ladders.find_ladders``) and, with
    ``discovery.code_price_links``, the price links (``prices.find_price_links``) on its markets
    and events - as claims over its refs."""
    from apab.discovery.ladders import find_ladders  # imported only when needed
    from apab.discovery.numbers import find_number_links
    from apab.discovery.prices import find_price_links

    finders = [find_ladders, *([find_price_links] if settings.discovery.code_price_links else []),
               *([find_number_links] if settings.discovery.code_number_links else [])]
    out: dict[str, list[Claim]] = {}
    for g in gold.groups:
        cid_to_ref = {m.condition_id: ref for ref, m in g.refs.items()}
        claims = []
        for finder in finders:
            for rel in finder(g.markets, g.events_by_id, settings, now=now).relationships:
                markets = {rm.alias: cid_to_ref.get(rm.condition_id, rm.condition_id) for rm in rel.markets}
                claim, problem = parse_claim(markets, rel.constraints, g.refs, rel.title, {"id": rel.id})
                if claim is None:  # cannot happen for a relationship over the group's own markets
                    raise BenchmarkError(f"group {g.id}: code relationship {rel.id} does not map onto the group: "
                                         f"{problem}")
                claims.append(claim)
        out[g.id] = claims
    return out


def parse_time(value: str | None) -> datetime | None:
    """An ISO-8601 time (a trailing Z allowed; naive = UTC), None for None / ""."""
    if not value:
        return None
    try:
        dt = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    except ValueError:
        raise BenchmarkError(f"not an ISO-8601 time: {value!r}") from None
    return dt.astimezone(UTC) if dt.tzinfo else dt.replace(tzinfo=UTC)


def _claims_of(data: Sequence[_GroupData], replies: Mapping[tuple[str, int], Reply], repeats: int,
               ) -> tuple[dict[int, dict[str, list[Claim]]], dict[str, Any]]:
    """The well-formed proposals of every repeat per group, and what was missing, failed or
    malformed."""
    per_repeat: dict[int, dict[str, list[Claim]]] = {}
    extras: dict[str, Any] = {"missing": [], "errors": [], "malformed": [], "malformed_count": 0}
    for k in range(1, repeats + 1):
        by_group: dict[str, list[Claim]] = {}
        for gd in data:
            reply = replies.get((gd.group.id, k))
            if reply is None:
                extras["missing"].append({"group": gd.group.id, "repeat": k})
                continue
            if reply.error is not None:
                extras["errors"].append({"group": gd.group.id, "repeat": k, "error": reply.error})
            parsed = _parse_reply(reply, gd.refs)
            by_group[gd.group.id] = parsed.claims
            extras["malformed"] += [{"group": gd.group.id, "repeat": k, **m} for m in parsed.malformed]
        per_repeat[k] = by_group
    extras["malformed_count"] = len(extras["malformed"])
    return per_repeat, extras


def _trap_indexes(data: Sequence[_GroupData], hits: Sequence[Mapping[str, Any]]) -> dict[str, list[int]]:
    by_id = {gd.group.id: {t["id"]: i for i, t in enumerate(gd.group.traps)} for gd in data}
    out: dict[str, list[int]] = {}
    for h in hits:
        out.setdefault(h["group"], []).append(by_id[h["group"]][h["trap"]])
    return out


def _report(data: Sequence[_GroupData], per_repeat: Mapping[int, Mapping[str, list[Claim]]], repeats: int,
            extras: Mapping[str, Any], cost: Mapping[str, Any]) -> dict[str, Any]:
    """One config's report from its proposals per repeat and group."""
    precision = {"proposals": extras.get("malformed_count", 0), SUPPORTED: 0, TRAP: 0, UNKNOWN: 0,
                 MALFORMED: extras.get("malformed_count", 0), "unknown_listed": 0}
    unknown_items: list[dict[str, Any]] = []
    undecided = 0
    ks = list(range(1, repeats + 1))
    repeat_scores = [_score_claims(data, per_repeat.get(k, {})) for k in ks]
    for k, rs in zip(ks, repeat_scores, strict=True):
        undecided += rs["undecided"]
        hits = _trap_indexes(data, rs["trap_hits"])
        for gd in data:
            claims = per_repeat.get(k, {}).get(gd.group.id, [])
            classes, und = _proposal_classes(gd, claims, hits.get(gd.group.id, []))
            undecided += und
            precision["proposals"] += len(claims)
            for c, cls in zip(claims, classes, strict=True):
                precision[cls] += 1
                if cls == UNKNOWN:
                    listed = _listed(gd, c)
                    precision["unknown_listed"] += listed is not None
                    unknown_items.append({"group": gd.group.id, "repeat": k, "title": c.title,
                                          "constraints": c.text(), "listed": listed})
    total = sum(len(gd.gold) for gd in data)
    found = [rs["found"] for rs in repeat_scores]
    union_at = []
    for n in ks:
        merged = {gd.group.id: [c for k in range(1, n + 1) for c in per_repeat.get(k, {}).get(gd.group.id, [])]
                  for gd in data}
        u = _score_claims(data, merged)
        undecided += u["undecided"]
        union_at.append({"n": n, "found": u["found"], "recall": u["recall"], "mistakes": u["mistakes"]})
    scored = precision[SUPPORTED] + precision[TRAP] + precision[UNKNOWN]

    def share(x: float) -> float | None:
        return x / total if total else None

    return {
        "repeats": repeats,
        "gold": total,
        "found": found,
        "recall": [share(f) for f in found],
        "recall_mean": share(statistics.fmean(found)) if found else None,
        "recall_min": share(min(found)) if found else None,
        "recall_max": share(max(found)) if found else None,
        "found_stdev": statistics.pstdev(found) if found else None,
        "union_at": union_at,
        "precision": precision | {"supported_share": precision[SUPPORTED] / scored if scored else None},
        "mistakes": [rs["mistakes"] for rs in repeat_scores],
        "trap_hits": [{"repeat": k, **h} for k, rs in zip(ks, repeat_scores, strict=True) for h in rs["trap_hits"]],
        "inconsistent": [{"repeat": k, "group": g} for k, rs in zip(ks, repeat_scores, strict=True)
                         for g in rs["inconsistent"]],
        "undecided": undecided,
        "missing": list(extras.get("missing", [])),
        "errors": list(extras.get("errors", [])),
        "malformed": list(extras.get("malformed", [])),
        "unknown_items": unknown_items,
        "cost": dict(cost),
        "groups": {gd.group.id: {"gold": len(gd.gold), "found": [rs["groups"][gd.group.id] for rs in repeat_scores]}
                   for gd in data},
    }


def _union_report(data: Sequence[_GroupData], parts: Mapping[str, dict[int, dict[str, list[Claim]]]],
                  names: Sequence[str]) -> dict[str, Any]:
    merged: dict[str, list[Claim]] = {gd.group.id: [] for gd in data}
    for name in names:
        for by_group in parts[name].values():
            for gid, claims in by_group.items():
                merged[gid] = merged.get(gid, []) + claims
    u = _score_claims(data, merged)
    return {"configs": list(names), "found": u["found"], "gold": u["gold"], "recall": u["recall"],
            "mistakes": u["mistakes"], "trap_hits": u["trap_hits"], "undecided": u["undecided"],
            "inconsistent": u["inconsistent"], "groups": u["groups"]}


def score(gold: GoldSet, replies: Mapping[str, Mapping[tuple[str, int], Reply]], *,
          unions: Sequence[Sequence[str]] = (), settings: Settings | None = None, code: bool = True,
          now: datetime | None = None) -> dict[str, Any]:
    """Score every config's replies against ``gold`` (see the module docstring).

    ``unions``: lists of config names to score together (all their repeats); with ``code`` (and
    the ladders module available) the code ladders are config ``CODE_CONFIG`` and every config is
    also scored united with them ("<config>+code"). ``now``: the code ladders' time (default the
    gold's ``as_of``). Returns {"gold": counts, "configs": {name: report}, "unions": {"a+b":
    report}, "code_error": str | None}; a config's report has per-repeat found/recall, mean /
    min / max, union@N, precision classes, mistakes (trap hits), undecided implications,
    inconsistent replies, missing / failed replies, malformed and unknown proposals, cost."""
    data = _group_data(gold)
    configs: dict[str, Any] = {}
    parts: dict[str, dict[int, dict[str, list[Claim]]]] = {}
    for name in sorted(replies):
        reps = replies[name]
        repeats = max((k for _, k in reps), default=0)
        parts[name], extras = _claims_of(data, reps, repeats)
        configs[name] = _report(data, parts[name], repeats, extras, _cost(reps.values()))
    code_error: str | None = None
    union_specs = [list(u) for u in unions]
    if code:
        try:
            by_group = _code_claims(gold, settings or Settings(), now or parse_time(gold.as_of))
        except ImportError as exc:
            code_error = f"code ladders not available: {exc}"
        else:
            parts[CODE_CONFIG] = {1: by_group}
            configs[CODE_CONFIG] = _report(data, parts[CODE_CONFIG], 1, {},
                                           {"usd": 0.0, "replies_priced": 0, "replies_unpriced": 0})
            union_specs += [[name, CODE_CONFIG] for name in sorted(replies)]
    out_unions: dict[str, Any] = {}
    for spec in union_specs:
        unknown = [n for n in spec if n not in parts]
        if unknown:
            raise BenchmarkError(f"union {UNION_SEP.join(spec)}: unknown config(s) {', '.join(unknown)}")
        out_unions[UNION_SEP.join(spec)] = _union_report(data, parts, spec)
    return {"gold": {"name": gold.name, "as_of": gold.as_of, **gold.counts()}, "configs": configs,
            "unions": out_unions, "code_error": code_error}


# ------------------------------------------------------------------------------------ export


def _wrapped(text: str, width: int = WRAP_AT) -> str:
    """Lines longer than ``width`` wrapped at whitespace (long words broken), so a file reader
    that cuts long lines shows everything; shorter lines are kept as they are."""
    lines: list[str] = []
    for line in text.splitlines():
        if len(line) > width:
            lines += textwrap.wrap(line, width, break_long_words=True, replace_whitespace=False)
        else:
            lines.append(line)
    return "\n".join(lines) + "\n"


def prompt_now(gold: GoldSet, now: datetime | None = None) -> datetime:
    """The moment prompts and code ladders of ``gold`` are made for: ``now``, else the gold's
    ``as_of``, else the current time."""
    return now or parse_time(gold.as_of) or datetime.now(UTC)


def group_prompt(group: GoldGroup, notes: Sequence[str], now: datetime) -> tuple[str, str]:
    """(system text, user message) of the proposer for ``group``, exactly as discovery builds
    them (``prompts.proposer_system`` / ``build_proposer_prompt``; the time line only with the
    "live_now" note)."""
    from apab.discovery.prompts import build_proposer_prompt, prompt_time, proposer_system

    return proposer_system(notes), build_proposer_prompt(group.markets, group.events_by_id,
                                                         now=prompt_time(notes, now))


def export_prompts(gold: GoldSet, out_dir: str | Path, *, notes: Sequence[str] = (),
                   now: datetime | None = None) -> dict[str, Any]:
    """Write one prompt file per group (``<group>.txt``: the system text with ``notes``, the user
    message and the reply's JSON schema, lines wrapped at WRAP_AT) and ``manifest.json``, for
    offline runs (e.g. by subagents) whose replies go to ``<replies>/<config>/<group>.r<k>.json``.
    Returns the manifest."""
    from apab.discovery.prompts import PROPOSAL_SCHEMA, _note_names

    names = _note_names(notes)  # ValueError for an unknown note
    at = prompt_now(gold, now)
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    schema = json.dumps(PROPOSAL_SCHEMA, indent=1)
    entries = []
    system = ""
    for g in gold.groups:
        system, user = group_prompt(g, names, at)
        text = ("=== SYSTEM PROMPT ===\n" + system + "\n=== USER MESSAGE ===\n" + user
                + "\n=== REPLY JSON SCHEMA ===\n" + schema + "\n=== END ===\n")
        path = out / f"{g.id}.txt"
        path.write_text(_wrapped(text))
        entries.append({"id": g.id, "kind": g.kind, "file": path.name, "chars": len(text),
                        "refs": {ref: m.condition_id for ref, m in g.refs.items()},
                        "questions": {ref: m.question for ref, m in g.refs.items()}})
    manifest = {
        "format": EXPORT_FORMAT, "version": EXPORT_VERSION, "gold": gold.name, "notes": names,
        "now": at.isoformat() if any(n == "live_now" for n in names) else None,
        "system_sha1": hashlib.sha1(system.encode()).hexdigest() if entries else None,
        "reply_files": (f"<replies>/<config>/<group>.r<k>.json: {{\"format\": \"{REPLY_FORMAT}\", \"version\": "
                        f"{REPLY_VERSION}, \"group\", \"config\", \"repeat\", \"reply\": <the JSON reply>}} or "
                        "the bare JSON reply"),
        "groups": entries,
    }
    (out / "manifest.json").write_text(json.dumps(manifest, indent=1, ensure_ascii=False) + "\n")
    return manifest


# ------------------------------------------------------------------------------------ catalog


class ReadOnlyCatalog(Database):
    """A catalog database opened read-only (``mode=ro``): every read method of ``Database``, and
    any write fails (sqlite3.OperationalError) instead of changing it. Nothing is created: no
    schema, no migration, no kv row (``Database`` itself does all three on open)."""

    def __init__(self, path: str | Path, *, busy_timeout_ms: int = 5_000,  # noqa: D107 - no super().__init__
                 immutable: bool = False):
        """``immutable``: also ``immutable=1`` - SQLite then creates no -wal / -shm files beside a
        database nothing else writes (a stored snapshot)."""
        p = Path(path)
        if not p.is_file():
            raise BenchmarkError(f"catalog database {p} does not exist")
        self.path = str(p)
        self._lock = threading.RLock()
        self.busy_timeout_ms = self._busy_ms = max(0, int(busy_timeout_ms))
        uri = p.resolve().as_uri() + ("?mode=ro&immutable=1" if immutable else "?mode=ro")
        self.conn = sqlite3.connect(uri, uri=True, timeout=self.busy_timeout_ms / 1000,
                                    check_same_thread=False, isolation_level=None)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute(f"PRAGMA busy_timeout = {self.busy_timeout_ms}")


class _CachedCatalog:
    """The two reads candidate grouping needs (``list_events`` / ``markets_for_event``), cached,
    so grouping and sampling read a large catalog once."""

    def __init__(self, db: Database):
        self.db = db
        self._events: list[Event] | None = None
        self._markets: dict[str, list[Market]] = {}

    def list_events(self, active_only: bool = False, neg_risk: bool | None = None) -> list[Event]:
        if self._events is None:
            self._events = self.db.list_events(active_only=False)
        return [e for e in self._events if (not active_only or (e.active and not e.closed))
                and (neg_risk is None or e.neg_risk == neg_risk)]

    def markets_for_event(self, event_id: str, active_only: bool = False) -> list[Market]:
        if event_id not in self._markets:
            self._markets[event_id] = self.db.markets_for_event(event_id)
        return [m for m in self._markets[event_id] if not active_only or (m.active and not m.closed)]

    def was_seen(self, key: str) -> bool:  # never consulted by ranked_candidate_groups
        return False

    def screen_pairs(self, strength: str | None = None) -> list[dict[str, Any]]:
        return self.db.screen_pairs(strength)


# ------------------------------------------------------------------------------------ sample


def liquidity_bucket(liquidity: float) -> str:
    """"<1k" | "1k-10k" | "10k-100k" | ">=100k" (USD, ``LIQUIDITY_BUCKETS``)."""
    labels = ("<1k", "1k-10k", "10k-100k", ">=100k")
    for bound, label in zip(LIQUIDITY_BUCKETS, labels, strict=False):
        if liquidity < bound:
            return label
    return labels[-1]


def _quotas(n: int) -> dict[str, int]:
    """``n`` groups split over SAMPLE_STRATA in SAMPLE_SHARES proportions (largest remainder,
    ties to the earlier stratum)."""
    total = sum(SAMPLE_SHARES)
    out = [n * s // total for s in SAMPLE_SHARES]
    order = sorted(range(len(out)), key=lambda i: (-(n * SAMPLE_SHARES[i] % total), i))  # exact remainders
    for i in order[: n - sum(out)]:
        out[i] += 1
    return dict(zip(SAMPLE_STRATA, out, strict=True))


def sample_groups(db: Database, settings: Settings, *, groups: int, seed: int, max_markets: int = 12,
                  include_delayed: bool = False, now: datetime | None = None, name: str = "") -> GoldSet:
    """Fresh candidate groups for a new gold file (empty gold / traps / unknown), deterministic
    for the same catalog, ``seed`` and ``now``.

    Strata (``SAMPLE_STRATA``, split by ``SAMPLE_SHARES``): APAB's own intra-event and
    cross-event candidate groups (``candidates.ranked_candidate_groups``, 2..``max_markets``
    markets), and mixed groups - a small intra-event group (2-4 markets) plus up to 3 markets of
    other events, sharing a tag with it (mixed_same_tag) or of random topics (mixed_random).
    Within a stratum the picks rotate over the event-liquidity buckets (``liquidity_bucket`` of
    the group's first event, "<1k" included) and prefer a topic (the first event's first tag) not
    picked yet; no market is in two groups. Taker-delayed markets are left out unless
    ``include_delayed``. A stratum without enough groups gives fewer (``extra["sample"]["shortfall"]``)."""
    from apab.discovery.candidates import candidate_market, ranked_candidate_groups

    d = settings.discovery.model_copy(update={"skip_taker_delayed": not include_delayed})
    s = settings.model_copy(update={"discovery": d})
    at = now or datetime.now(UTC)
    catalog = _CachedCatalog(db)
    ranked = ranked_candidate_groups(catalog, s, now=at)  # type: ignore[arg-type]
    events = {e.event_id: e for e in catalog.list_events()}
    rng = random.Random(seed)
    quotas = _quotas(max(0, groups))
    used: set[str] = set()
    chosen: list[tuple[str, list[str], list[str], int, str]] = []  # stratum, event ids, cids, rank, key

    def bucket(eids: Sequence[str]) -> str:
        ev = events.get(eids[0]) if eids else None
        return liquidity_bucket(ev.liquidity if ev else 0.0)

    def topic(eids: Sequence[str]) -> str:
        ev = events.get(eids[0]) if eids else None
        return (ev.tags[0] if ev and ev.tags else "").lower()

    def pick(pool: list[Any], quota: int) -> list[Any]:
        pool = list(pool)
        rng.shuffle(pool)
        by_bucket: dict[str, list[Any]] = {}
        for g in pool:
            by_bucket.setdefault(bucket(g.event_ids), []).append(g)
        order = sorted(by_bucket)
        out: list[Any] = []
        topics: set[str] = set()
        while len(out) < quota and any(by_bucket.values()):
            for b in order:
                if len(out) >= quota:
                    break
                cands = [g for g in by_bucket[b] if not (set(g.condition_ids) & used)]
                by_bucket[b] = cands
                if not cands:
                    continue
                g = next((x for x in cands if topic(x.event_ids) not in topics), cands[0])
                cands.remove(g)
                topics.add(topic(g.event_ids))
                used.update(g.condition_ids)
                out.append(g)
        return out

    size_ok = [g for g in ranked if 2 <= len(g.condition_ids) <= max_markets]
    for stratum, kind in (("intra", "intra_event"), ("cross", "cross_event")):
        for g in pick([g for g in size_ok if g.kind == kind], quotas[stratum]):
            chosen.append((stratum, list(g.event_ids), list(g.condition_ids), g.rank, g.key))
    # mixed: a small intra-event base plus markets of other events
    extra_n = min(3, max_markets - 2)
    others: dict[str, list[str]] = {}
    for e in sorted(events):
        if events[e].closed:
            continue
        cids = sorted(m.condition_id for m in catalog.markets_for_event(e) if candidate_market(m, s))
        if cids:
            others[e] = cids
    for stratum in ("mixed_same_tag", "mixed_random"):
        if extra_n < 1:
            break
        bases = pick([g for g in size_ok if g.kind == "intra_event" and len(g.condition_ids) <= min(4, max_markets - 1)],
                     quotas[stratum])
        for base in bases:
            tags = set(events[base.event_ids[0]].tags) if base.event_ids[0] in events else set()
            pool = [e for e in others if e not in base.event_ids
                    and (stratum == "mixed_random" or tags & set(events[e].tags))]
            rng.shuffle(pool)
            room = min(extra_n, max_markets - len(base.condition_ids))
            extra_events, extra_cids = [], []
            for e in pool:
                if len(extra_cids) >= room:
                    break
                free = [c for c in others[e] if c not in used]
                if free:
                    c = rng.choice(free)
                    used.add(c)
                    extra_events.append(e)
                    extra_cids.append(c)
            chosen.append((stratum, list(base.event_ids) + extra_events, list(base.condition_ids) + extra_cids,
                           base.rank, base.key))
    out_groups = []
    counts: dict[str, int] = dict.fromkeys(SAMPLE_STRATA, 0)
    for i, (stratum, eids, cids, rank, key) in enumerate(chosen, 1):
        by = db.get_markets(cids)
        markets = [by[c] for c in cids if c in by]
        evs = [events[e] for e in dict.fromkeys(m.event_id for m in markets) if e in events]
        counts[stratum] += 1
        out_groups.append(GoldGroup(
            id=f"s{i:03d}", kind=stratum, markets=markets, events=evs,
            extra={"rank": rank, "group_key": key, "liquidity_bucket": bucket(eids), "topic": topic(eids),
                   "event_liquidity": sum(e.liquidity for e in evs)}))
    shortfall = {k: quotas[k] - counts[k] for k in SAMPLE_STRATA if counts[k] < quotas[k]}
    notes = (f"{len(out_groups)} groups sampled from the catalog at {at.isoformat()} (seed {seed}, at most "
             f"{max_markets} markets per group, taker-delayed markets {'included' if include_delayed else 'excluded'}); "
             "gold, traps and unknown are empty: fill them by adjudication (`apab discover benchmark merge`).")
    return GoldSet(name=name or f"sample_{seed}", created=at.date().isoformat(), groups=out_groups, notes=notes,
                   as_of=at.isoformat(), extra={"sample": {"requested": groups, "seed": seed, "max_markets": max_markets,
                                                           "include_delayed": include_delayed, "quotas": quotas,
                                                           "picked": counts, "shortfall": shortfall,
                                                           "candidate_groups": len(ranked)}})


# ------------------------------------------------------------------------------------ merge


def _same_claim(a: Claim, b: Claim) -> bool:
    return implies([a], b) is True and implies([b], a) is True


def merge_adjudications(gold: GoldSet, adjudications: Sequence[Any]) -> tuple[GoldSet, dict[str, Any]]:
    """Fold adjudicated claims into a copy of ``gold``: verdict "valid" -> gold, "invalid" /
    "uncertain" -> traps (with the counterexample and ``basis`` "adjudicated <verdict> by <by>").

    Each adjudication is ``{"group", "markets": {ALIAS: ref or condition id}, "constraints",
    "verdict", "counterexample", "by", ...}`` ("title", "note" and "id" optional). A claim saying
    the same as an item already in the list it goes to is skipped (duplicate); one saying the
    same as an item of the OTHER list is a conflict; an ``unknown`` item saying the same is
    removed (now decided). Raises BenchmarkError - and changes nothing - for a malformed
    adjudication, a conflict, or a merge that makes ``check_gold`` find a new problem.
    Returns (the merged gold, {"gold", "traps", "duplicates", "resolved_unknown"})."""
    merged = gold_from_dict(json.loads(json.dumps(gold_to_dict(gold))))
    before = set(check_gold(merged))
    report: dict[str, Any] = {"gold": [], "traps": [], "duplicates": [], "resolved_unknown": []}
    groups = {g.id: g for g in merged.groups}
    for n, adj in enumerate(adjudications, 1):
        where = f"adjudication #{n}"
        if not isinstance(adj, Mapping):
            raise BenchmarkError(f"{where}: expected an object")
        g = groups.get(str(adj.get("group")))
        if g is None:
            raise BenchmarkError(f"{where}: unknown group {adj.get('group')!r}")
        verdict = adj.get("verdict")
        if isinstance(verdict, Mapping):  # {"verdict": {"verdict": ..., "counterexample": ...}} (verifier reply)
            adj = {**adj, "counterexample": adj.get("counterexample") or verdict.get("counterexample", ""),
                   "verdict": verdict.get("verdict")}
            verdict = adj["verdict"]
        if verdict not in VERDICTS:
            raise BenchmarkError(f"{where}: verdict must be one of {', '.join(VERDICTS)}")
        markets = adj.get("markets")
        constraints = adj.get("constraints")
        if not isinstance(markets, Mapping) or not isinstance(constraints, list):
            raise BenchmarkError(f"{where}: needs 'markets' (alias -> ref) and 'constraints'")
        cid_to_ref = {m.condition_id: ref for ref, m in g.refs.items()}
        markets = {str(a): cid_to_ref.get(str(r), str(r)) for a, r in markets.items()}
        claim, problem = parse_claim(markets, constraints, g.refs)
        if claim is None:
            raise BenchmarkError(f"{where} (group {g.id}): {problem}")
        target = "gold" if verdict == "valid" else "traps"
        other = "traps" if target == "gold" else "gold"
        refs = set(g.refs)
        if any(_same_claim(claim, item_claim(it, refs)) for it in g.items(other)):
            raise BenchmarkError(f"{where} (group {g.id}): says the same as an item of {other!r} - conflict")
        dup = next((it for it in g.items(target) if _same_claim(claim, item_claim(it, refs))), None)
        if dup is not None:
            report["duplicates"].append({"adjudication": n, "group": g.id, "item": dup["id"]})
            continue
        for it in list(g.unknown):
            if _same_claim(claim, item_claim(it, refs)):
                g.unknown.remove(it)
                report["resolved_unknown"].append(it["id"])
        letter = "g" if target == "gold" else "t"
        taken = {it["id"] for k in ITEM_LISTS for it in g.items(k)}
        k = 1
        while f"{g.id}.{letter}{k}" in taken:
            k += 1
        by = str(adj.get("by") or "unknown")
        item: dict[str, Any] = {"id": f"{g.id}.{letter}{k}", "title": str(adj.get("title") or ""),
                                "markets": dict(markets), "constraints": [str(c) for c in constraints],
                                "basis": f"adjudicated {verdict} by {by}"}
        if adj.get("note"):
            item["note"] = str(adj["note"])
        if target == "traps":
            item["counterexample"] = str(adj.get("counterexample") or "")
        if adj.get("id") is not None:
            item["adjudication"] = str(adj["id"])
        g.items(target).append(item)
        report[target].append(item["id"])
    new = sorted(set(check_gold(merged)) - before)
    if new:
        raise BenchmarkError("the merged gold is inconsistent: " + "; ".join(new))
    return merged, report


# ------------------------------------------------------------------------------------ run


@dataclass(frozen=True)
class RunConfig:
    """One proposer configuration of ``run``: NAME=model[:effort[:notes[:runs]]]."""

    name: str
    model: str
    effort: str = ""
    notes: tuple[str, ...] = ()
    runs: int = 1  # proposer calls per repeat, their proposals unioned (as discovery.proposer_runs)


def parse_run_config(spec: str, default_notes: Sequence[str] = ()) -> RunConfig:
    """``NAME=model[:effort[:notes[:runs]]]``: effort "" or "-" = the model's default; notes
    comma-separated (``config.PROMPT_NOTES``), "-" = none, omitted = ``default_notes``; runs >= 1."""
    from apab.discovery.prompts import _note_names

    name, sep, rest = spec.partition("=")
    name = name.strip()
    if not sep or not name or not rest.strip():
        raise BenchmarkError(f"config {spec!r}: expected NAME=model[:effort[:notes[:runs]]]")
    if name == CODE_CONFIG or UNION_SEP in name or not _CONFIG_NAME_RE.match(name):
        raise BenchmarkError(f"config {spec!r}: {name!r} cannot be a config name (reserved or invalid)")
    parts = rest.split(":")
    if len(parts) > 4:
        raise BenchmarkError(f"config {spec!r}: too many ':' fields")
    model = parts[0].strip()
    if not model:
        raise BenchmarkError(f"config {spec!r}: no model")
    effort = parts[1].strip() if len(parts) > 1 else ""
    effort = "" if effort == "-" else effort
    if len(parts) > 2:
        raw = parts[2].strip()
        notes = [] if raw in ("", "-") else [x.strip() for x in raw.split(",") if x.strip()]
    else:
        notes = list(default_notes)
    unknown = [x for x in notes if x not in PROMPT_NOTES]
    if unknown or len(set(notes)) != len(notes):
        raise BenchmarkError(f"config {spec!r}: notes must be distinct names of {', '.join(PROMPT_NOTES)}")
    runs = 1
    if len(parts) > 3:
        try:
            runs = int(parts[3])
        except ValueError:
            runs = 0
        if runs < 1:
            raise BenchmarkError(f"config {spec!r}: runs must be an integer >= 1")
    return RunConfig(name, model, effort, tuple(_note_names(notes)), runs)


ESTIMATE_SAMPLES = 20  # run: a call's cost is estimated from the model's last benchmark calls


def _call_estimate(db: Database, model: str, fallback: float) -> float:
    """API-equivalent USD of the next benchmark call to ``model``: the mean of its last
    ESTIMATE_SAMPLES successful benchmark calls (as served under that name), else ``fallback``
    (``pipeline.FALLBACK_PROPOSER_TOKENS`` at the model's prices)."""
    from apab.discovery.llm import estimate_cost

    costs = [float(r["api_cost_usd"]) if r["api_cost_usd"] is not None
             else estimate_cost(model, int(r["input_tokens"] or 0), int(r["output_tokens"] or 0))
             for r in db.recent_llm_calls(2000) if r["purpose"] == PURPOSE and r["ok"] and r["model"] == model]
    costs = costs[-ESTIMATE_SAMPLES:]
    return sum(costs) / len(costs) if costs else fallback


@dataclass
class RunReport:
    """What ``run_benchmark`` did. ``stopped``: "" or why it stopped early ("max_cost_usd_per_run",
    "max_cost_usd_per_day", "max_llm_calls_per_run", "usage_limit")."""

    llm_calls: int = 0
    written: int = 0
    skipped_existing: int = 0
    failed: int = 0
    cost_usd: float = 0.0  # API-equivalent USD of this run's calls
    day_cost_usd: float = 0.0  # the UTC day's, all runs
    stopped: str = ""
    errors: list[str] = field(default_factory=list)
    files: list[str] = field(default_factory=list)


async def run_benchmark(gold: GoldSet, configs: Sequence[RunConfig], *, repeats: int, out_dir: str | Path,
                        backend: Any, db: Database, settings: Settings, now: datetime | None = None,
                        group_ids: Sequence[str] | None = None) -> RunReport:
    """Live proposer runs: for repeat k = 1..``repeats``, every config, every group, ``runs``
    proposer calls (prompt as discovery builds it, ``group_prompt``), proposals unioned by
    relationship id (``pipeline.proposal_to_relationship``), written to
    ``<out_dir>/<config>/<group>.r<k>.json`` with each call's usage. An existing reply file is
    kept (a re-run resumes). A failed call writes nothing for that repeat (re-run to retry).

    Every call is recorded in ``db`` (llm_calls, purpose ``PURPOSE``, with its API-equivalent
    cost); the discovery cost caps (``max_cost_usd_per_run`` for this run,
    ``max_cost_usd_per_day`` for the UTC day's calls of all runs) and ``max_llm_calls_per_run``
    are checked before each reply's calls, and a usage limit stops the run."""
    from apab.discovery.llm import UsageLimitReached, estimate_cost
    from apab.discovery.pipeline import (
        FALLBACK_PROPOSER_TOKENS,
        CostTracker,
        call_cost,
        proposal_to_relationship,
    )
    from apab.discovery.prompts import PROPOSAL_SCHEMA

    report = RunReport()
    costs = CostTracker(db, settings)
    budget = max(0, settings.discovery.max_llm_calls_per_run)
    at = prompt_now(gold, now)
    wanted = set(group_ids) if group_ids is not None else None
    groups = [g for g in gold.groups if wanted is None or g.id in wanted]
    if wanted is not None and len(groups) != len(wanted):
        raise BenchmarkError(f"unknown group(s): {', '.join(sorted(wanted - {g.id for g in groups}))}")

    def fail(model: str, exc: BaseException) -> None:
        db.record_llm_call(getattr(backend, "name", "?"), model, PURPOSE, ok=False,
                           error=f"{type(exc).__name__}: {exc}"[:500], api_cost_usd=0.0)

    for k in range(1, max(0, repeats) + 1):
        for cfg in configs:
            for g in groups:
                path = reply_path(out_dir, cfg.name, g.id, k)
                if path.exists():
                    report.skipped_existing += 1
                    continue
                if report.llm_calls + cfg.runs > budget:
                    report.stopped = "max_llm_calls_per_run"
                    report.errors.append(f"LLM call budget of {budget} per run exhausted")
                    break
                estimate = cfg.runs * _call_estimate(db, cfg.model, estimate_cost(cfg.model, *FALLBACK_PROPOSER_TOKENS))
                passed = costs.reached() or costs.would_pass(estimate, "the next benchmark reply")
                if passed is not None:
                    report.stopped = passed[0]
                    report.errors.append(f"cost cap: {passed[1]}")
                    break
                system, prompt = group_prompt(g, cfg.notes, at)
                refs = g.refs
                proposals: list[Any] = []
                seen: set[str] = set()
                usage: list[dict[str, Any]] = []
                per_run: list[int] = []
                served = ""
                error = None
                for _run in range(cfg.runs):
                    report.llm_calls += 1
                    try:
                        res = await backend.complete_json(system=system, prompt=prompt, schema=PROPOSAL_SCHEMA,
                                                          model=cfg.model, effort=cfg.effort, purpose=PURPOSE)
                    except UsageLimitReached as exc:
                        fail(cfg.model, exc)
                        report.stopped = "usage_limit"
                        report.errors.append(f"usage limit reached: {exc}")
                        error = str(exc)
                        break
                    except Exception as exc:  # LLMError or any backend failure: this reply only
                        fail(cfg.model, exc)
                        error = f"{type(exc).__name__}: {exc}"
                        break
                    usd = call_cost(res, PURPOSE)
                    costs.add(usd)
                    db.record_llm_call(res.backend, res.model, PURPOSE, input_tokens=res.input_tokens,
                                       output_tokens=res.output_tokens, cost_usd=res.cost_usd, ok=True,
                                       api_cost_usd=usd)
                    served = res.model
                    usage.append({"model": res.model, "input_tokens": res.input_tokens,
                                  "output_tokens": res.output_tokens, "usage_known": res.usage_known})
                    items = list(res.data.get("relationships") or [])
                    per_run.append(len(items))
                    for prop in items:
                        try:
                            rid = proposal_to_relationship(prop, refs, f"llm:{res.model}")[0].id
                        except Exception:  # malformed: kept, the scorer counts it
                            rid = None
                        if rid is not None and rid in seen:
                            continue
                        if rid is not None:
                            seen.add(rid)
                        proposals.append(prop)
                if error is not None:
                    report.failed += 1
                    report.errors.append(f"{cfg.name} {g.id} r{k}: {error}")
                    if report.stopped:
                        break
                    continue
                data = reply_to_dict(g.id, cfg.name, k, {"relationships": proposals, "notes": ""}, usage=usage,
                                     model=served, requested_model=cfg.model, effort=cfg.effort,
                                     notes=list(cfg.notes), runs=cfg.runs, per_run_proposals=per_run,
                                     now=at.isoformat(), created=datetime.now(UTC).isoformat())
                report.files.append(str(write_reply(out_dir, cfg.name, g.id, k, data)))
                report.written += 1
            if report.stopped:
                break
        if report.stopped:
            break
    report.cost_usd = costs.run_usd
    report.day_cost_usd = costs.day_usd()
    return report
