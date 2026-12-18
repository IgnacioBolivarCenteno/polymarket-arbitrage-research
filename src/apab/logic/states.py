"""Enumerate the feasible worlds of a relationship.

A *world* (state) assigns True/False ("resolves YES"/"resolves NO") to every alias such that
every constraint holds. The arbitrage solver evaluates a candidate portfolio's payout in every
world; a portfolio is risk-free only if its payout covers its cost in all of them.

Top-level ``exactly_one`` / ``at_most_one`` constraints over plain aliases are enumerated as
categorical choices (n or n+1 options instead of 2^n combinations); every other alias is a
free boolean. A depth-first search with three-valued pruning visits only consistent partial
assignments.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from functools import cached_property

import numpy as np

from apab.logic.dsl import (
    Node,
    evaluate,
    node_count,
    partition_members,
    to_text,
    validate_constraints,
    variables,
)
from apab.models import Outcome

# Work the search may do per world ``max_states`` allows, in constraint nodes evaluated (see
# ``enumerate_states``). The cap on worlds alone does not bound the search: constraints that are
# decided only once every alias is set (a parity chain and its negation) make it try all 2^n
# assignments while finding no world at all.
WORK_PER_STATE = 2_500
DEFAULT_MAX_STATES = 20_000  # ``enumerate_states``' default (``strategy.max_states`` defaults to it too)
# The worlds of most relationships repeat exactly (every partition of n members has the same n or n
# + 1 worlds, every implication pair the same 3): one tuple per distinct set of worlds is shared by
# every StateSpace that has it, and one boolean matrix too (read-only). 8,522 relationships of the
# whole catalog: 208 MB of worlds before, 5 MB after (182 distinct sets). At most this many sets.
SHARED_STATES_MAX = 20_000
_SHARED_STATES: dict[tuple[tuple[bool, ...], ...], tuple[tuple[bool, ...], ...]] = {}
_SHARED_MATRICES: dict[tuple[tuple[bool, ...], ...], np.ndarray] = {}


def shared_states(states: Sequence[tuple[bool, ...]]) -> tuple[tuple[bool, ...], ...]:
    """The one tuple of ``states`` (same worlds, same order) every StateSpace shares."""
    t = tuple(states)
    got = _SHARED_STATES.get(t)
    if got is not None:
        return got
    if len(_SHARED_STATES) < SHARED_STATES_MAX:
        _SHARED_STATES[t] = t
    return t


class StateSpaceError(ValueError):
    pass


class TooManyStates(StateSpaceError):
    pass


class WorkBudgetExhausted(TooManyStates):
    """The ``WorkBudget`` shared with other enumerations ran out before this one finished: the
    relationship was not judged (its own bound was not reached)."""


@dataclass
class WorkBudget:
    """Work, in ``enumerate_states`` units, that several enumerations share (each one charges
    what it did, also when it fails): a bound on a batch of them, such as the proposals of one
    reply, on top of each one's own bound."""

    remaining: int


class InfeasibleConstraints(StateSpaceError):
    pass


@dataclass(frozen=True)
class StateSpace:
    aliases: tuple[str, ...]
    states: tuple[tuple[bool, ...], ...]  # each tuple is aligned with ``aliases``
    constraints: tuple[str, ...] = field(default=())

    @property
    def n_states(self) -> int:
        return len(self.states)

    def index(self, alias: str) -> int:
        try:
            return self.aliases.index(alias)
        except ValueError:
            raise KeyError(alias) from None

    @cached_property
    def matrix(self) -> np.ndarray:
        """Boolean array of shape (n_states, n_aliases)."""
        if not self.states:
            return np.zeros((0, len(self.aliases)), dtype=bool)
        shared = _SHARED_STATES.get(self.states) is self.states
        m = _SHARED_MATRICES.get(self.states) if shared else None
        if m is None:
            m = np.array(self.states, dtype=bool)
            if shared:  # (one per shared set of worlds: never written to)
                m.flags.writeable = False
                _SHARED_MATRICES[self.states] = m
        return m

    def payoff_vector(self, alias: str, outcome: Outcome) -> np.ndarray:
        """Payout (0.0 / 1.0) of one share of ``alias``'s ``outcome`` token in every world."""
        col = self.matrix[:, self.index(alias)]
        vec = col if outcome is Outcome.YES else ~col
        return vec.astype(float)

    def forced(self) -> dict[str, bool]:
        """Aliases whose value is the same in every feasible world (usually a modelling bug,
        or a market whose outcome the constraints claim is already decided)."""
        m = self.matrix
        out: dict[str, bool] = {}
        for j, a in enumerate(self.aliases):
            col = m[:, j]
            if col.all():
                out[a] = True
            elif not col.any():
                out[a] = False
        return out

    def is_unconstrained(self) -> bool:
        """True when every combination is feasible - then no cross-market arbitrage exists."""
        return self.n_states == 2 ** len(self.aliases)

    def describe(self, limit: int = 20) -> str:
        lines = [f"{self.n_states} feasible world(s) over {len(self.aliases)} market(s)"]
        for st in self.states[:limit]:
            yes = [a for a, v in zip(self.aliases, st, strict=True) if v]
            lines.append("  YES: " + (", ".join(yes) if yes else "(none)"))
        if self.n_states > limit:
            lines.append(f"  ... {self.n_states - limit} more")
        return "\n".join(lines)


@dataclass
class _Step:
    # A decision step assigns either one categorical group or one free alias.
    aliases: list[str]
    choices: list[dict[str, bool]]


def enumerate_states(
    aliases: Sequence[str],
    constraints: Sequence[str] | Sequence[Node],
    max_states: int = DEFAULT_MAX_STATES,
    *,
    shared: WorkBudget | None = None,
) -> StateSpace:
    """Return every assignment of the aliases that satisfies all constraints.

    With ``shared``, the search also stops when that budget runs out, and charges it with the
    work it did (also when it fails).

    Raises:
        DSLError: malformed constraints or aliases.
        InfeasibleConstraints: no world satisfies the constraints (contradiction).
        TooManyStates: more than ``max_states`` worlds, or the search would take more than
            ``WORK_PER_STATE * max_states`` units of work (each choice tried costs the nodes of
            the constraints it re-checks, each complete assignment the nodes of all of them).
            The budget is deterministic - no clock - so every caller with the same
            ``max_states`` gets the same answer for the same relationship. Also raised when the
            search is deeper than Python's recursion limit (around a thousand markets).
        WorkBudgetExhausted (a TooManyStates): ``shared`` ran out first - no answer for this
            relationship, which may be fine.
    """
    aliases = list(aliases)
    if constraints and isinstance(constraints[0], str):
        nodes = validate_constraints(constraints, aliases)  # type: ignore[arg-type]
    else:
        nodes = list(constraints)  # type: ignore[arg-type]
        validate_constraints([to_text(n) for n in nodes], aliases)
    texts = tuple(to_text(n) for n in nodes)

    # 1. categorical groups from top-level exactly_one / at_most_one over plain aliases
    groups: list[tuple[str, list[str]]] = []
    for node in nodes:
        pm = partition_members(node)
        if pm:
            groups.append(pm)
    groups.sort(key=lambda g: -len(g[1]))
    grouped: set[str] = set()
    steps: list[_Step] = []
    for kind, members in groups:
        if grouped.intersection(members):
            continue  # overlapping group: left to the generic constraint check
        grouped.update(members)
        choices = [{m: (m == chosen) for m in members} for chosen in members]
        if kind == "at_most_one":
            choices.append(dict.fromkeys(members, False))
        steps.append(_Step(members, choices))
    for a in aliases:
        if a not in grouped:
            steps.append(_Step([a], [{a: False}, {a: True}]))

    # 2. which constraints to re-check after each step (those touching its aliases)
    node_vars = [variables(n) for n in nodes]
    checks_after: list[list[int]] = []
    for st in steps:
        s = set(st.aliases)
        checks_after.append([i for i, vs in enumerate(node_vars) if vs & s or not vs])

    # 3. depth-first search with three-valued pruning, within a work budget (``node_count`` bounds
    # the nodes one ``evaluate`` visits)
    sizes = [node_count(n) for n in nodes]
    cost = [1 + sum(sizes[i] for i in idx) for idx in checks_after]  # per choice tried at each step
    leaf_cost = 1 + sum(sizes)
    own = WORK_PER_STATE * max(1, max_states)
    budget = own if shared is None else min(own, max(0, shared.remaining))
    work = 0
    assignment: dict[str, bool | None] = {}
    found: list[tuple[bool, ...]] = []

    def spend(units: int) -> None:
        nonlocal work
        work += units
        if work > budget:
            if budget < own:
                raise WorkBudgetExhausted("the work budget shared with other relationships ran out before this one "
                                          "was enumerated")
            raise TooManyStates("the constraints take too long to enumerate; simplify the relationship")

    def dfs(k: int) -> None:
        if k == len(steps):
            spend(leaf_cost)
            if all(evaluate(n, assignment) is True for n in nodes):
                found.append(tuple(bool(assignment[a]) for a in aliases))
                if len(found) > max_states:
                    raise TooManyStates(f"more than {max_states} feasible worlds; tighten the relationship")
            return
        step = steps[k]
        for choice in step.choices:
            spend(cost[k])
            assignment.update(choice)
            if all(evaluate(nodes[i], assignment) is not False for i in checks_after[k]):
                dfs(k + 1)
        for a in step.aliases:
            assignment.pop(a, None)

    try:
        dfs(0)
    except RecursionError:  # one level per step (and per nesting level of a constraint)
        raise TooManyStates("the relationship has too many markets to enumerate; simplify it") from None
    finally:
        if shared is not None:
            shared.remaining -= min(work, budget)  # never more than it was allowed (its last step overshoots)
    if not found:
        raise InfeasibleConstraints("no world satisfies all constraints: " + "; ".join(texts))
    return StateSpace(aliases=tuple(aliases), states=shared_states(found), constraints=texts)
