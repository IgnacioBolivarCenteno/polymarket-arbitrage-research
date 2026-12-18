"""Which worker process follows which relationship (``observe.workers`` >= 2; apab.observe.workers).

Pure functions, no I/O. Rules:

* relationships that share a token are in the same worker: every book lives in exactly one
  process. So the unit of assignment is a connected component of the token graph
  (:func:`components`); a component too big for one worker stays whole (it sets the floor of K);
* a component's load is the sum of its relationships' load estimates (:func:`estimate_loads`: the
  measured cost, book updates plus weighted evaluations, :func:`relationship_cost`);
* a component's SIZE is the sum of its relationships' sizes (1 each by default; ``plan(sizes=...)``):
  a worker's memory goes with its number of relationships (about 0.2 MB each on the observation machine), not with
  its work, so a worker balanced on work alone can hold three times the relationships of another
  (measured: 4,619 against 14,532);
* STICKY: a component whose relationships were all with one worker stays with it, whatever the
  balance; FRESH components (and only they: not sticky ones, not ones a ``hint`` sends back) are
  placed so that neither share runs away: with ``L`` and ``S`` the total load and size of all
  components, in descending order of their dominant share ``max(load/L, size/S)``, each on the
  worker whose ``max((load_w + load)/L, (size_w + size)/S)`` is smallest afterwards (ties: lower
  load, then lower index). At a fresh start this guarantees every worker's load share AND size share
  at most ``(2 - d)/k + d`` <= ``2/k + (1 - 1/k) d_max`` (``d``: the dominant share of the last
  component placed on it; :func:`share_bound`): the worker chosen had ``max(L_w, S_w) <= L_w + S_w``
  at most the mean of that sum, ``(2 - d)/k``. In practice (many small components) both shares stay
  within a few % of ``1/k``; a component too big for one worker sets the floor;
* a JOIN: a new relationship (or a changed one) connects components that were in different
  workers. The joined component stays with the worker that held the largest share of its load;
  the relationships of the others MOVE (:attr:`Plan.moved`), and the caller restarts the workers
  concerned (their windows and coverage end with a reason that says so: censoring, not an end).
"""

from __future__ import annotations

import statistics
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field

NO_TOKEN = "rel:"  # component key prefix of a relationship without a token (its own component)


def components(rel_tokens: Mapping[str, Iterable[str]]) -> dict[str, str]:
    """relationship id -> its component's key (the smallest token of the component; a
    relationship without a token is a component of its own, ``"rel:<id>"``). Deterministic."""
    parent: dict[str, str] = {}

    def find(x: str) -> str:
        root = x
        while parent[root] != root:
            root = parent[root]
        while parent[x] != root:  # path compression
            parent[x], x = root, parent[x]
        return root

    def union(a: str, b: str) -> None:
        ra, rb = find(a), find(b)
        if ra != rb:
            lo, hi = (ra, rb) if ra < rb else (rb, ra)
            parent[hi] = lo  # the smaller token is the root: the key is the component's minimum

    toks: dict[str, list[str]] = {}
    for rid, tokens in rel_tokens.items():
        ts = sorted({str(t) for t in tokens})
        toks[rid] = ts
        for t in ts:
            parent.setdefault(t, t)
        for t in ts[1:]:
            union(ts[0], t)
    return {rid: (find(ts[0]) if ts else NO_TOKEN + rid) for rid, ts in toks.items()}


# The cost model of a relationship (fitted on a live test, 9 workers of K = 2, 3 and 4 on the
# same machine: CPU % of a core = 0.317 x book updates + 7.45 x evaluations, both in millions per
# hour, + 3.95 per process; largest error 15%): an evaluation costs as much as this many book
# updates. Only the ratio matters for the balance (the per-process part is the same in every worker).
EVAL_WEIGHT = 23.5


def relationship_cost(updates_per_h: float, evaluations_per_h: float) -> float:
    """What a relationship costs a worker, in book updates per hour (:data:`EVAL_WEIGHT`)."""
    return max(0.0, float(updates_per_h)) + EVAL_WEIGHT * max(0.0, float(evaluations_per_h))


def estimate_loads(rel_tokens: Mapping[str, Iterable[str]],
                   measured: Mapping[str, float | tuple[float, float]] | None = None) -> dict[str, float]:
    """A load estimate per relationship: its measured cost when there is one (``measured[rid]``:
    ``(book updates, evaluations)`` per usable hour from the previous sessions' ``obs_landscape``,
    weighed by :func:`relationship_cost`; a plain number is taken as the cost itself), else its
    number of tokens x the median measured cost per token (x 1 without any measurement). Only the
    ratios matter. A relationship without a token weighs a small constant (it costs a slot, not
    books)."""
    costs: dict[str, float] = {}
    for r, v in (measured or {}).items():
        if v is None:
            continue
        c = relationship_cost(*v) if isinstance(v, tuple | list) else float(v)
        if c >= 0.0:
            costs[r] = c
    per_token = [costs[r] / n for r, ts in rel_tokens.items() if r in costs and (n := len(set(ts))) > 0]
    unit = statistics.median(per_token) if per_token else 1.0
    unit = unit if unit > 0 else 1.0
    out: dict[str, float] = {}
    for rid, ts in rel_tokens.items():
        n = len(set(ts))
        out[rid] = costs[rid] if rid in costs else (unit * n if n else 0.01 * unit)
    return out


@dataclass
class Plan:
    """The assignment after a (re)load and how it changed from the previous one."""

    worker_of: dict[str, int]  # relationship -> worker
    component_of: dict[str, str]  # relationship -> component key
    component_load: dict[str, float]
    loads: list[float]  # per worker
    new: dict[str, int] = field(default_factory=dict)  # not assigned before -> worker
    moved: dict[str, tuple[int, int]] = field(default_factory=dict)  # (old worker, new worker)
    left: dict[str, int] = field(default_factory=dict)  # assigned before, not now -> its old worker
    component_size: dict[str, float] = field(default_factory=dict)  # sum of its relationships' sizes
    sizes: list[float] = field(default_factory=list)  # per worker (relationships, by default)

    def of(self, worker: int) -> set[str]:
        return {rid for rid, w in self.worker_of.items() if w == worker}

    def touched(self) -> set[int]:
        """The workers whose relationships change (new, moved in or out, left)."""
        out = set(self.new.values()) | set(self.left.values())
        for a, b in self.moved.values():
            out |= {a, b}
        return out

    def counts(self) -> list[int]:
        """Relationships per worker."""
        out = [0] * len(self.loads)
        for w in self.worker_of.values():
            out[w] += 1
        return out

    def load_shares(self) -> list[float]:
        """Each worker's share of the whole load (sums to 1; all 0 without load)."""
        return _shares(self.loads)

    def size_shares(self) -> list[float]:
        """Each worker's share of the whole size (sums to 1; all 0 without size)."""
        return _shares(self.sizes)


def _shares(xs: list[float]) -> list[float]:
    total = sum(xs)
    return [x / total if total > 0 else 0.0 for x in xs]


def plan(rel_tokens: Mapping[str, Iterable[str]], k: int, *, previous: Mapping[str, int] | None = None,
         loads: Mapping[str, float] | None = None, hint: Mapping[str, int] | None = None,
         sizes: Mapping[str, float] | None = None) -> Plan:
    """Assign every relationship of ``rel_tokens`` (rid -> its tokens) to one of ``k`` workers,
    keeping ``previous`` (rid -> worker, the assignment in force) where the rules allow (module
    docstring). ``loads``: rid -> load estimate (default :func:`estimate_loads` without
    measurements). ``hint``: rid -> the worker that followed it last (it left the universe since):
    a new component holding such relationships goes back there (its state of the hour is there).
    ``sizes``: rid -> its size (what its memory costs; default 1 each, also for a missing rid)."""
    if k < 1:
        raise ValueError("k must be at least 1")
    previous = {r: int(w) for r, w in (previous or {}).items() if 0 <= int(w) < k}
    rel_tokens = {r: list(ts) for r, ts in rel_tokens.items()}
    est = dict(loads) if loads is not None else estimate_loads(rel_tokens)
    size_of = dict(sizes or {})
    comp_of = components(rel_tokens)
    members: dict[str, list[str]] = {}
    for rid in sorted(comp_of):
        members.setdefault(comp_of[rid], []).append(rid)
    comp_load = {c: sum(float(est.get(r, 1.0)) for r in rids) for c, rids in members.items()}
    comp_size = {c: sum(max(0.0, float(size_of.get(r, 1.0))) for r in rids) for c, rids in members.items()}
    worker_load = [0.0] * k
    worker_size = [0.0] * k
    worker_of: dict[str, int] = {}
    fresh: list[str] = []

    def put(c: str, w: int) -> None:
        for rid in members[c]:
            worker_of[rid] = w
        worker_load[w] += comp_load[c]
        worker_size[w] += comp_size[c]

    for c in sorted(members):
        share: dict[int, float] = {}
        for rid in members[c]:
            w = previous.get(rid)
            if w is not None:
                share[w] = share.get(w, 0.0) + float(est.get(rid, 1.0)) + 1e-12  # a weightless one still counts
        if not share:
            fresh.append(c)
            continue
        put(c, min(share, key=lambda w: (-share[w], w)))  # the largest share stays; the others move to it
    hint = {r: int(w) for r, w in (hint or {}).items() if 0 <= int(w) < k}
    placed: list[str] = []
    for c in fresh:  # a component going back to the worker holding its state: not free to place
        back = sorted({hint[r] for r in members[c] if r in hint})
        if back:
            put(c, back[0])
        else:
            placed.append(c)
    total_load, total_size = sum(comp_load.values()), sum(comp_size.values())
    inv_l = 1.0 / total_load if total_load > 0 else 0.0
    inv_s = 1.0 / total_size if total_size > 0 else 0.0

    def dominant(c: str) -> float:
        return max(comp_load[c] * inv_l, comp_size[c] * inv_s)

    for c in sorted(placed, key=lambda c: (-dominant(c), -comp_load[c], c)):
        lc, sc = comp_load[c], comp_size[c]
        put(c, min(range(k), key=lambda i: (max((worker_load[i] + lc) * inv_l, (worker_size[i] + sc) * inv_s),
                                            worker_load[i], i)))
    new = {r: w for r, w in worker_of.items() if r not in previous}
    moved = {r: (previous[r], w) for r, w in worker_of.items() if r in previous and previous[r] != w}
    left = {r: w for r, w in previous.items() if r not in worker_of}
    return Plan(worker_of, comp_of, comp_load, worker_load, new, moved, left, comp_size, worker_size)


def share_bound(p: Plan, k: int) -> float:
    """The guarantee of the placement at a fresh start (no sticky or hinted component), as a share:
    every worker's load share and size share is at most ``2/k + (1 - 1/k) d_max`` (``d_max``: the
    largest dominant share ``max(load/L, size/S)`` of a component; module docstring)."""
    total_l, total_s = sum(p.component_load.values()), sum(p.component_size.values())
    d_max = max((max(p.component_load[c] / total_l if total_l > 0 else 0.0,
                     p.component_size.get(c, 0.0) / total_s if total_s > 0 else 0.0) for c in p.component_load),
                default=0.0)
    return 2.0 / k + (1.0 - 1.0 / k) * d_max


def balance_bound(p: Plan, k: int) -> float:
    """The guarantee at a fresh start in load units: the most loaded worker carries at most
    :func:`share_bound` x the total load (the same share bounds the size: :func:`size_bound`)."""
    return share_bound(p, k) * sum(p.component_load.values())


def size_bound(p: Plan, k: int) -> float:
    """The twin of :func:`balance_bound` for the size: the largest worker holds at most
    :func:`share_bound` x the total size."""
    return share_bound(p, k) * sum(p.component_size.values())
