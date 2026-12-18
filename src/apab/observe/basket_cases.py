"""What a window's own basket pays in each of the judge's cases (pure, no I/O).

The judge rules on a relationship's whole constraint set; a window buys one basket, which relies
on one side of it. A *case* (the judge's answer lists them under the verifier note ``cases``;
``docs/study_judge.md`` shows how they are used) is a way the markets' rules allow outcomes that the claimed constraints forbid: ``outcomes`` (alias -> YES / NO
/ HALF for the markets it fixes), ``breaks``, ``reach`` (remote / plausible), ``why`` and, set by
the code, ``checked``. This module answers, for a basket (legs: alias, outcome YES/NO, shares):

* :func:`payout_in_case`: the least the basket can pay over every resolution that agrees with the
  case's outcomes, where the markets the case does not fix resolve YES or NO in any way that keeps
  every constraint of the relationship the case's own outcomes do not already contradict;
* :func:`basket_class`: ``valid_basket`` (no case checked ``breaks`` pays the basket less than its
  guaranteed payout), ``valid_remote`` (some do, every one of them ``reach`` remote) or
  ``invalid`` (one of them plausible; a reach other than remote counts as plausible).

The method (no blind 2^n): the case's YES / NO outcomes are fixed; a constraint that mentions a
market resolved HALF is dropped (a 50-50 market is neither world of the DSL; dropping can only lower
the least payout), one the fixed outcomes make false is dropped (it is what the case breaks), one
they make true is met. The markets not fixed split into independent components (two markets are in
one component when a kept constraint names both); a basket's least payout is the fixed legs' payout
plus, per component, the least over that component's worlds (``logic.states.enumerate_states`` with
the fixed outcomes forced, three-valued pruning), and a market no kept constraint names is free.
Where a component cannot be enumerated (more than ``CASE_MAX_STATES`` worlds or work, or no world
at all: the kept constraints contradict each other once the case's outcomes are fixed), its markets
are taken as free: the answer is then only cautious (lower or equal), never higher than the truth.
The guaranteed payout under the claimed relationship is the same computation with no case.
"""

from __future__ import annotations

import math
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

import numpy as np

from apab.logic.dsl import DSLError, Node, evaluate, strip_comment, to_text, validate_constraints, variables
from apab.logic.states import StateSpaceError, enumerate_states

BASKET_CLASSES = ("valid_basket", "valid_remote", "invalid")
REACHES = ("remote", "plausible")
BREAKS = "breaks"  # the ``checked`` value of a case that is one
HALF = "HALF"
TOLERANCE = 1e-4  # a cent per 100 USDC of payout
CASE_MAX_STATES = 4096  # worlds per component; beyond (or more work than it allows): the component is free


@dataclass(frozen=True, slots=True)
class Leg:
    alias: str
    yes: bool  # the leg holds the YES token (else NO)
    shares: float


def legs_of(legs: Any) -> list[Leg] | None:
    """The legs of a basket from a window's columnar ``traits["legs"]`` (``alias``, ``outcome``,
    ``shares``), a whole ``traits`` dict, a sequence of (alias, outcome, shares) or of :class:`Leg`.
    None when there is none or one is unreadable (a window without legs keeps its class)."""
    if isinstance(legs, Mapping) and "legs" in legs and "alias" not in legs:
        legs = legs.get("legs")
    if isinstance(legs, Mapping):
        rows: Iterable[Any] = zip(legs.get("alias") or (), legs.get("outcome") or (), legs.get("shares") or (),
                                  strict=False)
    elif isinstance(legs, Sequence) and not isinstance(legs, str):
        rows = legs
    else:
        return None
    out: list[Leg] = []
    for row in rows:
        if isinstance(row, Leg):
            out.append(row)
            continue
        try:
            alias, outcome, shares = row
            sh = float(shares)
        except (TypeError, ValueError):
            return None
        side = str(outcome).strip().upper()
        if side not in ("YES", "NO") or not math.isfinite(sh) or alias is None:
            return None
        out.append(Leg(str(alias), side == "YES", sh))
    return out or None


def _relationship(rel: Any) -> tuple[list[str], list[str]]:
    """(aliases, constraint lines) of a ``models.Relationship``, a mapping {aliases, constraints}
    or a pair."""
    if isinstance(rel, Mapping):
        return [str(a) for a in rel["aliases"]], [str(c) for c in rel["constraints"]]
    if isinstance(rel, tuple):
        return [str(a) for a in rel[0]], [str(c) for c in rel[1]]
    aliases = rel.aliases() if callable(getattr(rel, "aliases", None)) else rel.aliases
    return [str(a) for a in aliases], [str(c) for c in rel.constraints]


def case_outcomes(case: Mapping[str, Any] | None) -> dict[str, str]:
    """alias -> YES / NO / HALF of a case (a case dict with ``outcomes``, or the outcomes alone)."""
    if not case:
        return {}
    o = case.get("outcomes") if isinstance(case.get("outcomes"), Mapping) else case
    out: dict[str, str] = {}
    for a, v in o.items():
        x = str(v).strip().upper()
        if x in ("YES", "NO", HALF):
            out[str(a)] = x
    return out


@dataclass
class CaseSpace:
    """The worlds a case leaves a relationship, in independent pieces (see the module docstring)."""
    aliases: tuple[str, ...]
    fixed: dict[str, bool]
    half: frozenset[str]
    nodes: list[Node]  # the kept constraints (each names at least one market not fixed)
    comp_of: dict[str, int]  # market not fixed -> its component (markets no kept constraint names: absent)
    comps: list[list[str]] = field(default_factory=list)
    _worlds: dict[int, tuple[tuple[str, ...], np.ndarray] | None] = field(default_factory=dict)
    cautious: set[int] = field(default_factory=set)  # components taken as free

    def worlds(self, k: int) -> tuple[tuple[str, ...], np.ndarray] | None:
        """(markets, distinct worlds as a boolean matrix) of component k; None: taken as free."""
        if k in self._worlds:
            return self._worlds[k]
        members = self.comps[k]
        mine = [n for n in self.nodes if variables(n) & set(members)]
        named = sorted({v for n in mine for v in variables(n)} - set(members))
        lines = [to_text(n) for n in mine] + [a if self.fixed[a] else f"not {a}" for a in named]
        got: tuple[tuple[str, ...], np.ndarray] | None
        try:
            space = enumerate_states([*members, *named], lines, max_states=CASE_MAX_STATES)
        except (StateSpaceError, DSLError):
            got = None
            self.cautious.add(k)
        else:
            m = np.unique(space.matrix[:, : len(members)], axis=0)
            got = (tuple(members), m)
        self._worlds[k] = got
        return got

    def least(self, legs: Sequence[Leg]) -> float:
        """The least the basket pays over the worlds of this space."""
        total = 0.0
        free: dict[str, list[float]] = {}  # alias -> [pays if NO, pays if YES]
        by_comp: dict[int, list[Leg]] = {}
        for leg in legs:
            if leg.alias in self.half:
                total += 0.5 * leg.shares
            elif leg.alias in self.fixed:
                total += leg.shares if self.fixed[leg.alias] == leg.yes else 0.0
            elif leg.alias in self.comp_of:
                by_comp.setdefault(self.comp_of[leg.alias], []).append(leg)
            else:
                x = free.setdefault(leg.alias, [0.0, 0.0])
                x[1 if leg.yes else 0] += leg.shares
        for k, ls in by_comp.items():
            w = self.worlds(k)
            if w is None:
                for leg in ls:
                    x = free.setdefault(leg.alias, [0.0, 0.0])
                    x[1 if leg.yes else 0] += leg.shares
                continue
            members, m = w
            pay = np.zeros(m.shape[0])
            for leg in ls:
                col = m[:, members.index(leg.alias)]
                pay += leg.shares * (col if leg.yes else ~col)
            total += float(pay.min()) if pay.size else 0.0
        total += sum(min(x) for x in free.values())
        return total

    @property
    def exact(self) -> bool:
        """No component evaluated so far was taken as free."""
        return not self.cautious


def case_space(case: Mapping[str, Any] | None, relationship: Any) -> CaseSpace:
    """The :class:`CaseSpace` of a case (None or {}: the claimed relationship, every constraint
    kept). Raises ``DSLError`` when the relationship's constraints do not parse."""
    aliases, lines = _relationship(relationship)
    lines = [c for c in (strip_comment(x).strip() for x in lines) if c]
    nodes = validate_constraints(lines, aliases) if lines else []
    known = set(aliases)
    outs = {a: v for a, v in case_outcomes(case).items() if a in known}
    fixed = {a: v == "YES" for a, v in outs.items() if v != HALF}
    half = frozenset(a for a, v in outs.items() if v == HALF)
    kept: list[Node] = []
    for n in nodes:
        vs = variables(n)
        if vs & half:
            continue  # a 50-50 market is neither world: dropped (cautious)
        if evaluate(n, fixed) is not None:
            continue  # false: what the case breaks; true: met
        kept.append(n)
    parent: dict[str, str] = {}

    def find(a: str) -> str:
        while parent[a] != a:
            parent[a] = parent[parent[a]]
            a = parent[a]
        return a

    for n in kept:
        free = sorted(v for v in variables(n) if v not in fixed)
        for v in free:
            parent.setdefault(v, v)
        for v in free[1:]:
            ra, rb = find(free[0]), find(v)
            if ra != rb:
                parent[rb] = ra
    roots: dict[str, int] = {}
    comps: list[list[str]] = []
    comp_of: dict[str, int] = {}
    for a in aliases:  # in the relationship's order: components and their markets are deterministic
        if a not in parent:
            continue
        r = find(a)
        if r not in roots:
            roots[r] = len(comps)
            comps.append([])
        comps[roots[r]].append(a)
        comp_of[a] = roots[r]
    return CaseSpace(tuple(aliases), fixed, half, kept, comp_of, comps)


def payout_in_case(legs: Any, case: Mapping[str, Any] | None, relationship: Any) -> float:
    """The least the basket ``legs`` pays over every resolution that agrees with the case's
    outcomes (a market resolved HALF pays half a unit per share whatever the side); the markets
    the case does not fix keep every constraint the case's own outcomes do not contradict. A
    case of None / {}: the guaranteed payout under the claimed relationship."""
    ls = legs_of(legs)
    if ls is None:
        raise ValueError("no legs")
    return case_space(case, relationship).least(ls)


def _usable(cases: Iterable[Mapping[str, Any]] | None) -> list[Mapping[str, Any]]:
    return [c for c in cases or () if isinstance(c, Mapping) and c.get("checked") == BREAKS]


def reach_of(case: Mapping[str, Any]) -> str:
    """``remote`` only when the case says so; anything else is plausible (in doubt: plausible)."""
    return "remote" if str(case.get("reach") or "").strip().lower() == "remote" else "plausible"


@dataclass(frozen=True, slots=True)
class BasketVerdict:
    cls: str
    guaranteed: float
    hurting: tuple[int, ...]  # indexes (into the usable cases) of the cases that pay less
    least: tuple[float, ...]  # per usable case its least payout
    cautious: bool  # some component was taken as free


class RelationshipCases:
    """The usable cases of one relationship, their spaces built once (a study classes many
    windows of the same relationship)."""

    def __init__(self, relationship: Any, cases: Iterable[Mapping[str, Any]] | None):
        self.cases = _usable(cases)
        self.claimed = case_space(None, relationship)
        self.spaces = [case_space(c, relationship) for c in self.cases]
        self._memo: dict[tuple[tuple[str, bool, float], ...], BasketVerdict] = {}

    def verdict(self, legs: Sequence[Leg], guaranteed: float | None = None) -> BasketVerdict:
        key = tuple(sorted((x.alias, x.yes, round(x.shares, 6)) for x in legs))
        if guaranteed is None and key in self._memo:
            return self._memo[key]
        g = self.claimed.least(legs) if guaranteed is None else float(guaranteed)
        tol = TOLERANCE * max(abs(g), 0.0) + 1e-9
        least = tuple(s.least(legs) for s in self.spaces)
        hurting = tuple(i for i, x in enumerate(least) if x < g - tol)
        if not hurting:
            cls = "valid_basket"
        elif all(reach_of(self.cases[i]) == "remote" for i in hurting):
            cls = "valid_remote"
        else:
            cls = "invalid"
        out = BasketVerdict(cls, g, hurting, least, any(not s.exact for s in (self.claimed, *self.spaces)))
        if guaranteed is None:
            self._memo[key] = out
        return out


def basket_class(legs: Any, guaranteed_payout: float | None, cases: Iterable[Mapping[str, Any]] | None,
                 relationship: Any) -> str:
    """``valid_basket`` / ``valid_remote`` / ``invalid`` of a basket against the cases checked
    ``breaks`` (the others are ignored), with a tolerance of a cent per 100 USDC of payout.
    ``guaranteed_payout`` None: computed under the claimed relationship."""
    ls = legs_of(legs)
    if ls is None:
        raise ValueError("no legs")
    return RelationshipCases(relationship, cases).verdict(ls, guaranteed_payout).cls
