"""Distance to profit (the "gap") of any relationship at the top of the book.

For a relationship with feasible worlds W, let ``a_t`` be the lowest cost per share of token t
over the ask levels the solver may use - price plus the taker fee per share at that price
(``FeeSchedule.taker_fee_per_share``, what ``ladders.ask_ladder`` charges), over the valid levels
priced at most ``strategy.max_price`` - and +inf for a token that cannot be bought (its market is
not tradeable or delays taker orders, its fee schedule is unusable, it has no fresh book, no
such ask). The gap is the optimum of the linear program

    c* = min a.x   subject to   A x >= 1 (one row per feasible world),  x >= 0,

minus 1, where ``A[w, t]`` is what one share of token t pays in world w (0 or 1): the cost of the
cheapest basket that pays at least 1 USDC in every feasible world. ``gap < 0`` means a basket is
profitable at the top of the book; ``+inf`` means no buyable basket covers every world.

Exactness (property-tested against ``scipy.optimize.linprog``): the optimum is computed per shape,
chosen once per relationship from its enumerated worlds:

* ``partition`` (``exactly_one`` / ``at_most_one`` over every alias, worlds = the unit vectors,
  plus the empty world): closed form from the dual. With YES costs ``a_j``, NO costs ``b_j`` and
  the finite ``b`` sorted ascending with prefix sums ``B_m``: ``c* = min(sum_j a_j (exactly_one
  only), min_j (a_j + b_j), min_{m >= 2} B_m / (m - 1))``. (Dual: maximise ``S = sum pi_w`` over
  ``pi >= 0`` with ``pi_j <= a_j`` and ``S - pi_j <= b_j``; such ``pi`` exists iff ``S <= a_j +
  b_j``, ``S <= sum a_j`` (exactly_one) and ``sum_j max(0, S - b_j) <= S``, a convex condition
  equal to ``(|M| - 1) S <= B_M`` for every member set M.) The NO basket of the m cheapest NO
  tokens holds ``1 / (m - 1)`` share of each.
* ``chain`` (an order of the worlds exists in which every market's value is monotone: threshold
  ladders, implications, any chain of nested events, single markets): every token pays on a
  prefix or a suffix of that order, so A is an interval matrix, totally unimodular, and the LP has
  an integral optimum: the cheapest prefix + suffix cover, ``O(worlds + tokens)``.
* ``vertices`` (any other small shape, e.g. odd world sets over 2-4 markets): the polyhedron
  ``{x >= 0 : A x >= 1}`` does not depend on the books, so its vertices are enumerated once per
  distinct A (cached) and ``c* = min over vertices of a.v`` (a >= 0 and the recession cone is the
  positive orthant, so a vertex is optimal).
* ``lp`` (large awkward shapes): a warm-started simplex kept per relationship (:class:`WarmLP`,
  ``observe.gap_lp = "simplex"``) or HiGHS through scipy from scratch (``"highs"``, about 10x the
  CPU); the same optimum (the value may differ in its last bits, an optimal basket among equal-cost
  ones may differ); the result memoised for identical costs.

Soundness as a solver pre-check ("bound >= 0: skip the solver"): every ask level the solver may
use for token t costs at least ``a_t`` per share, so any buy-only basket x costs at least a.x; its
guaranteed payout is ``m = min_w (A x)_w``; if ``m > 0``, ``x / m`` is feasible above, so
``a.x >= m c*`` and the guaranteed profit is at most ``m - a.x <= -m gap <= 0``; if ``m <= 0`` it is
at most ``-a.x <= 0``. The relaxed solver (``find_entry``) only ever BUYS (no sells; MERGE and
CONVERT only classify how the payout of a bought basket is realised, they add no action) and
returns a plan only with a guaranteed book profit of at least ``min_profit_usd > 0`` (limit prices,
size steps, minimum sizes, depth and the budget only make it costlier or smaller). Tokens without
a usable book are +inf here and absent there; markets whose books contradict each other are
skipped by the solver (a smaller token set: the bound still holds) but the evaluation reports
them (``inconsistent``) so the solver path still marks them dirty. Hence ``gap >= 0`` proves that
the solver finds nothing, for every relationship shape and settlement. Floating-point error of the
exact shapes is ~1e-15 (a plan hidden by it would need a payout above 1e12 USDC); the ``lp`` shape
adds a margin of :data:`LP_MARGIN` to its skip test (HiGHS tolerances).

Hot path: costs come from a per-relationship memo like the quick filter's (markets resolved once
per evaluator, fee schedules rebuilt when their fields change, each book side rescanned only when
the store hands out a new level tuple). Tradeability and taker delay are read at every evaluation,
exactly as ``ladders.build_token_inputs`` does.

What the gap reads of a book (``GapFunction.unchanged``): per token the lowest valid ask, its cost
and size, the best valid bid. When the cost per share ``p + fee(p)`` is non-decreasing in ``p``
(:func:`cost_nondecreasing`: every usual fee schedule) the cheapest cost is the lowest ask's, so
a change below the top of the book (``OrderBookStore.top_versions`` unchanged) cannot change the
gap; with another schedule a deeper level can be cheaper and the gap reads the depth.

The compiled core (``observe.core_eval``): with the compiled book store
(``apab.polymarket.books_core.CoreBookStore``) and the setting at ``"rust"`` / ``"auto"``,
:meth:`GapFunction._costs_view` and :meth:`GapFunction.unchanged` run in ``apab_core.GapEval``
(``rust/apab_core/src/py_eval.rs``): the same statements in the same order, the member memo and
the book reads on the core's side, one call per evaluation; the ``partition`` and ``chain``
optima are computed there too (the same floating-point operations in the same order). Every
value is the same double (``tests/test_core_eval_parity.py``). The view's cache gets the
snapshots the store has already built and, for the others, :data:`LAZY_BOOK`, which
``FreshBooks`` resolves with ``store.get(token)`` when someone reads it (the same content: the
books do not change between the evaluation and the reads of its view). The Python code below is
the reference and runs whenever the setting is ``"python"`` (the default) or the store is Python's.
"""

from __future__ import annotations

import copy
import itertools
import math
import weakref
from collections import OrderedDict
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Any, NamedTuple

import numpy as np

from apab.arb.detector import RelationshipEvaluator
from apab.arb.fees import FeeSchedule
from apab.models import BookSnapshot, Level, Market, Outcome
from apab.observe.quickfilter import _best_bid, _inconsistent
from apab.polymarket.books import OrderBookStore

INF = math.inf
LP_MARGIN = 1e-6  # the "lp" shape skips the solver only when its gap is at least this
VERTEX_COMBOS_MAX = 60_000  # vertex enumeration tries at most this many (support, rows) pairs
_VERTEX_CACHE_MAX = 4096
LP_METHODS = ("simplex", "highs")  # observe.gap_lp: how the "lp" shape is solved (see WarmLP)
_LP_STATES_MAX = 8  # warm-start bases kept per relationship (one per set of tokens with a cost)
_LP_MAX_PIVOTS = 5000  # past this (never seen) the call falls back to HiGHS
_LP_TOL = 1e-9  # pivoting tolerance (the matrices are 0/1, the bases small)
_LP_TIE = 1e-12
_LP_DANTZIG_PIVOTS = 200  # primal pivots by the steepest reduced cost before Bland's rule takes over
_LP_SNAP = 720720.0  # lcm(1..16): coordinates within 1e-12 of a multiple of 1 / this are taken as that
_LP_FLOAT_BYTES = 128_000_000  # the float matrices of the WarmLPs in use (all relationships together)
LP_FLOAT_BYTES_DEFAULT = _LP_FLOAT_BYTES  # one process; a worker process of K: its share (set_float_cache_bytes)
_FLOAT_CACHE: OrderedDict[int, tuple[Any, np.ndarray]] = OrderedDict()  # id(WarmLP) -> (weakref, floats)
_float_bytes = 0
_LP_REFACTOR = 32  # B^-1 is recomputed from scratch after this many rank-one updates
_VERTEX_CACHE: OrderedDict[bytes, tuple[np.ndarray, np.ndarray]] = OrderedDict()

FreshBook = Callable[[str], BookSnapshot | None]

CORE_EVAL_SETTINGS = ("python", "rust", "auto")  # observe.core_eval
# The test setup only (tests/conftest.py, APAB_TEST_CORE_EVAL): "rust" makes every setting mean
# "auto" (the core's evaluation wherever the store is the core's), "python" makes it "python".
FORCE_CORE_EVAL: str | None = None
LAST_CORE_EVAL: str | None = None  # observe.core_eval of the last check_core_eval (status)


class _LazyBook:
    """The view's entry for a fresh book whose snapshot the compiled evaluation did not build:
    ``FreshBooks`` replaces it with ``store.get(token)`` at the first read (module docstring)."""

    __slots__ = ()

    def __repr__(self) -> str:
        return "LAZY_BOOK"


LAZY_BOOK: Any = _LazyBook()
LAZY_STATS = [0]  # lazy entries resolved by FreshBooks (status feed.core.eval.lazy_resolved)


_RESOLVED: list[Any] = []  # [CoreBookStore, apab_core with GapEval or None], looked up once


def _resolved() -> list[Any]:
    if not _RESOLVED:
        from apab.polymarket import books_core  # noqa: PLC0415

        mod = books_core._core
        _RESOLVED.extend((books_core.CoreBookStore, mod if mod is not None and hasattr(mod, "GapEval") else None))
    return _RESOLVED


def _core_module() -> Any:
    """``apab_core`` when it is installed and has the compiled evaluation (0.3.0), else None."""
    return _resolved()[1]


def core_eval_available() -> bool:
    """Whether the installed core has the compiled evaluation (doctor)."""
    return _core_module() is not None


def core_eval_choice(setting: Any) -> str:
    """``observe.core_eval`` as this process applies it (the test setup may force it)."""
    choice = str(setting or "python").lower()
    if choice not in CORE_EVAL_SETTINGS:
        raise ValueError(f"observe.core_eval must be one of {', '.join(CORE_EVAL_SETTINGS)}, not {setting!r}")
    if FORCE_CORE_EVAL is not None and choice != FORCE_CORE_EVAL:
        choice = "auto" if FORCE_CORE_EVAL == "rust" else str(FORCE_CORE_EVAL)
    return choice


def _core_store(store: Any) -> Any:
    """The core (``apab_core.Core``) of a compiled book store, or None."""
    return store._c if isinstance(store, _resolved()[0]) else None


def _eval_core(store: Any) -> Any:
    """The core to evaluate on: the store's when it is compiled and the core has the evaluation."""
    cls, mod = _RESOLVED or _resolved()
    return store._c if mod is not None and isinstance(store, cls) else None


def check_core_eval(setting: Any, store: Any) -> str:
    """At the observer's start: ``"rust"`` or ``"python"``, what the evaluations will use;
    RuntimeError for ``"rust"`` when the store is not the core's or the core has no compiled
    evaluation (``"auto"`` then means Python, one log line says why)."""
    global LAST_CORE_EVAL
    LAST_CORE_EVAL = str(setting)
    choice = core_eval_choice(setting)
    if choice == "python":
        return "python"
    why = None
    if _core_store(store) is None:
        why = "observe.core does not resolve to the compiled core (the book store is Python's)"
    elif _core_module() is None:
        why = "the compiled core has no evaluation (apab_core 0.3.0 or later is needed)"
    if why is not None:
        if choice == "rust":
            raise RuntimeError(f"observe.core_eval = \"rust\" but {why}; set observe.core_eval = \"python\"")
        import logging  # noqa: PLC0415

        logging.getLogger(__name__).info("observe.core_eval = auto: the evaluation runs in Python: %s", why)
        return "python"
    return "rust"


def core_eval_info(store: Any) -> dict[str, Any]:
    """The status's ``feed.core.eval``: ``kind`` (whether the evaluations run in the core),
    ``setting``, and the core's counters (module docstring of ``py_eval.rs``)."""
    setting = LAST_CORE_EVAL
    kind = "python"
    try:
        if setting is not None and core_eval_choice(setting) != "python" and _core_store(store) is not None \
                and _core_module() is not None:
            kind = "rust"
    except ValueError:
        pass
    out: dict[str, Any] = {"kind": kind, "setting": setting}
    mod = _core_module()
    if mod is not None and kind == "rust":
        calls, unchanged, reads, lazy, reused, solved = mod.gap_eval_stats()
        out.update(calls=calls, unchanged_calls=unchanged, books_read=reads, lazy=lazy, lazy_resolved=LAZY_STATS[0],
                   members_reused=reused, solved=solved)
    return out


@dataclass(frozen=True, slots=True)
class Gap:
    """``value``: cost at top of book (fees included) of the cheapest basket that pays at least
    1 USDC in every feasible world, minus 1 (negative = profitable at the top of the book; +inf =
    no buyable basket covers every world). ``basket``: its token ids. ``size``: how many USDC of
    payout the top-of-book levels it is priced at can supply, the whole basket together
    (``min over legs of level size / shares per unit``; shares when every leg holds one share)."""

    value: float
    basket: tuple[str, ...]
    size: float


class GapResult(NamedTuple):
    gap: Gap | None  # None: a needed book (of a buyable market) is not usable
    bound: float  # the gap over the tokens that have usable books (= gap.value when gap is not None)
    inconsistent: bool  # a market's YES/NO books contradict each other (the solver path marks them dirty)
    margin: float  # what the skip test adds to the threshold (LP tolerance)

    def may_have_plan(self, threshold: float = 0.0) -> bool:
        """False only when the relaxed solver provably finds no plan (see the module docstring);
        ``threshold`` must be >= 0 for that guarantee."""
        if self.inconsistent:
            return True
        return not self.bound >= max(0.0, threshold) + self.margin  # (NaN: may)


def cost_nondecreasing(fees: FeeSchedule) -> bool:
    """Whether ``p + fees.taker_fee_per_share(p)`` is non-decreasing on (0, 1), with a margin for
    rounding: then the cheapest valid ask is the lowest one and nothing deeper in the book can
    change :func:`_ask_cost`. With ``fee = r (p (1 - p))^e`` the slope is ``1 + r e (p (1 -
    p))^(e - 1) (1 - 2 p) >= 1 - r e 4^(1 - e)`` for ``e >= 1``; ``e = 0`` is a constant fee; for
    ``0 < e < 1`` the slope goes to -inf as ``p -> 1`` (False)."""
    r, e = float(fees.rate), float(fees.exponent)
    if r == 0.0 or e == 0.0:
        return True
    if e < 1.0:
        return False
    return r * e * 0.25 ** (e - 1.0) <= 0.5


def _ask_cost(levels: Sequence[Level], fees: FeeSchedule, max_price: float) -> tuple[float, float, float]:
    """(lowest valid ask price, lowest price + taker fee per share among valid asks priced at
    most ``max_price``, the size of that level); +inf / 0 without one. Valid as in
    ``ladders._valid_levels``. ``levels`` ascending (``BookSnapshot.asks``, best first): from the
    first price at or above the best cost on nothing can improve, the scan stops there."""
    raw = eff = INF
    size = 0.0
    for lv in levels:
        p = lv.price
        if p >= eff:  # cost >= price >= eff, and every later price is higher
            break
        if not p < eff:  # NaN
            continue
        s = lv.size
        if not (0.0 < p < 1.0 and s > 0.0 and math.isfinite(s)):
            continue
        if p < raw:
            raw = p
        if p <= max_price + 1e-12:
            unit = p + fees.taker_fee_per_share(p)
            if unit < eff:
                eff, size = unit, s
    return raw, eff, size


# ------------------------------------------------------------------------------------ shapes


def _partition_kind(space: Any, aliases: Sequence[str]) -> bool | None:
    """True: exactly_one, False: at_most_one over every alias (from the worlds); None: neither."""
    k = len(space.aliases)
    if k == 0 or len(space.states) not in (k, k + 1) or set(space.aliases) != set(aliases):
        return None
    states = set(space.states)
    units = {tuple(i == j for i in range(k)) for j in range(k)}
    if states == units:
        return True
    if states == units | {(False,) * k}:
        return False
    return None


def _chain_order(states: Sequence[tuple[bool, ...]]) -> list[int] | None:
    """World indices in an order along which every coordinate is monotone, or None. Any such
    order, XOR-ed with its first world, is a strictly increasing chain of sets, so trying each
    world as the start finds it if it exists."""
    n_w = len(states)
    if n_w == 0:
        return None
    k = len(states[0])
    if n_w > k + 1:
        return None
    masks = [sum(1 << i for i, v in enumerate(st) if v) for st in states]
    for start in masks:
        flipped = sorted(range(n_w), key=lambda w: bin(masks[w] ^ start).count("1"))
        prev = 0
        ok = True
        for pos, w in enumerate(flipped):
            cur = masks[w] ^ start
            if pos and (cur & prev != prev or cur == prev):
                ok = False
                break
            prev = cur
        if ok:
            return flipped
    return None


def _vertices(a_matrix: np.ndarray) -> tuple[np.ndarray, np.ndarray] | None:
    """Every vertex of ``{x >= 0 : A x >= 1}`` (rows of the first array; the second is their
    support mask), None when the enumeration would be too large. Cached by ``A``."""
    a_matrix = np.unique(a_matrix.astype(float), axis=0)
    key = a_matrix.shape[1].to_bytes(4, "little") + a_matrix.tobytes()
    hit = _VERTEX_CACHE.get(key)
    if hit is not None:
        _VERTEX_CACHE.move_to_end(key)
        return hit
    n_w, n_t = a_matrix.shape
    if math.comb(n_w + n_t, n_t) > VERTEX_COMBOS_MAX:
        return None
    found: dict[tuple[float, ...], np.ndarray] = {}
    for s in range(1, min(n_w, n_t) + 1):
        supports = list(itertools.combinations(range(n_t), s))
        rows = list(itertools.combinations(range(n_w), s))
        for sup in supports:
            sub = a_matrix[:, sup]  # (W, s)
            mats = np.stack([sub[list(r), :] for r in rows])  # (R, s, s)
            dets = np.linalg.det(mats)
            good = np.abs(dets) > 0.5  # integer matrices: nonsingular means |det| >= 1
            if not good.any():
                continue
            xs = np.linalg.solve(mats[good], np.ones((int(good.sum()), s, 1)))[:, :, 0]  # (G, s)
            xs[np.abs(xs) < 1e-12] = 0.0
            pos = (xs > 1e-12).all(axis=1)
            if not pos.any():
                continue
            xs = xs[pos]
            cover = sub @ xs.T  # (W, G)
            feasible = (cover >= 1.0 - 1e-9).all(axis=0)
            for x in xs[feasible]:
                v = np.zeros(n_t)
                v[list(sup)] = x
                found.setdefault(tuple(np.round(v, 9)), v)
    if not found:
        return None
    verts = np.array(list(found.values()))
    out = (verts, (verts > 0).astype(float))
    _VERTEX_CACHE[key] = out
    while len(_VERTEX_CACHE) > _VERTEX_CACHE_MAX:
        _VERTEX_CACHE.popitem(last=False)
    return out


# ------------------------------------------------------------------------------------ gap function


class GapFunction:
    """The gap of one relationship, built once from its evaluator (use the relaxed twin the
    observer plans with: its ``max_price`` applies). ``shape`` says how it is computed (module
    docstring). Calling it with a fresh-book view returns a :class:`Gap`, or None when a book of
    a buyable market is not usable; :meth:`evaluate` also returns the skip bound."""

    __slots__ = ("ev", "shape", "_aliases", "_members", "_tokens", "_fees", "_asks", "_max_price",
                 "_exact", "_chain", "_n_w", "_cols", "_verts", "_vmask", "_lp_a", "_lp_memo", "_margin",
                 "_lp_method", "_lp_states", "_inc", "_inc_epoch", "_pairs", "_active", "_inc_age",
                 "_core_eval", "_ce", "_ce_core", "_inc_core", "_js")

    def __init__(self, ev: RelationshipEvaluator):
        self.ev = ev
        space = ev.space
        self._aliases: tuple[str, ...] = tuple(space.aliases)
        cids = {rm.alias: rm.condition_id for rm in ev.rel.markets}
        # per alias (space order): the market if it was buyable when the evaluator was built (the
        # evaluator never plans other markets: ``token_ids`` is fixed then), else None
        self._members: list[Market | None] = []
        self._tokens: list[str] = []  # token per index 2*j (YES) / 2*j+1 (NO); "" when not buyable
        for alias in self._aliases:
            m = ev.markets.get(cids.get(alias, ""))
            if m is not None and m.yes_token_id in ev.token_ids:
                self._members.append(m)
                self._tokens.extend((m.yes_token_id, m.no_token_id))
            else:
                self._members.append(None)
                self._tokens.extend(("", ""))
        # per member: (fee fields, schedule, its cost per share is non-decreasing in the price)
        self._fees: list[tuple[tuple, FeeSchedule | None, bool]] = [((), None, True)] * len(self._members)
        # token -> (ask levels, fees, lowest ask, its cost, its size, bid levels, best bid): see _top
        self._asks: dict[str, tuple[Any, FeeSchedule, float, float, float, Any, float | None]] = {}
        self._max_price = float(ev.settings.strategy.max_price)
        self._margin = 0.0
        self._exact: bool | None = None
        self._chain: list[tuple[int, int, int]] = []  # (token index, first, last position it pays at)
        self._n_w = 0
        self._cols: list[int] = []
        self._verts = self._vmask = self._lp_a = None
        self._lp_memo: tuple[tuple[float, ...], tuple[float, list[tuple[int, float]]]] | None = None
        method = getattr(getattr(ev.settings, "observe", None), "gap_lp", "simplex")
        self._lp_method = method if method in LP_METHODS else "simplex"
        # observe.core_eval: False, or True to evaluate on the core wherever the store is the core's
        setting = getattr(getattr(ev.settings, "observe", None), "core_eval", "python")
        self._core_eval = core_eval_choice(setting if setting in CORE_EVAL_SETTINGS else "python") != "python"
        self._ce: Any = None  # the core's evaluator (apab_core.GapEval), made at the first such evaluation
        self._ce_core: Any = None  # ... and the core it reads
        self._inc_core = False  # the last view evaluation ran in the core (its memo is there)
        self._lp_states: dict[tuple[int, ...], WarmLP] = {}
        self._inc: dict[int, tuple] = {}  # member -> what _costs_view read for it last time
        self._pairs: list[tuple[int, Market, str, str]] = []  # (member, market, YES, NO) of the buyable ones
        self._inc_epoch = -1
        self._inc_age = 0.0
        # the members the last evaluation read (None: it read some book another way, or not all
        # of them were fresh with a sign of life): what :meth:`unchanged` compares
        self._active: tuple[int, ...] | None = None
        self._pairs = [(j, m, self._tokens[2 * j], self._tokens[2 * j + 1]) for j, m in enumerate(self._members)
                       if m is not None]
        buyable = [i for i, t in enumerate(self._tokens) if t]
        pay = self._payoffs(buyable)
        kind = _partition_kind(space, ev.rel.aliases())
        if kind is not None:
            self.shape = "partition"
            self._exact = kind
            return
        order = _chain_order(space.states)
        if order is not None:
            self.shape = "chain"
            pos = {w: p for p, w in enumerate(order)}
            n_w = len(order)
            intervals: list[tuple[int, int, int]] = []
            for col, i in enumerate(buyable):
                where = sorted(pos[w] for w in np.nonzero(pay[:, col])[0])
                if where:  # contiguous by construction: a prefix or a suffix (or everything)
                    intervals.append((i, where[0], where[-1]))
            self._chain = intervals
            self._n_w = n_w
            return
        self._cols = buyable
        verts = _vertices(pay) if buyable else None
        if verts is not None:
            self.shape = "vertices"
            self._verts, self._vmask = verts
            return
        self.shape = "lp"
        self._margin = LP_MARGIN
        # 0/1 kept as bytes (a float copy of a 12,289-world LP is 2.75 MB; WarmLP holds its own)
        self._lp_a = np.unique(pay, axis=0).astype(np.uint8) if buyable else None

    def rebound(self, ev: RelationshipEvaluator) -> GapFunction | None:
        """This gap function for ``ev``, an evaluator of the same relationship rebuilt by a
        universe reload (new Market objects, the same worlds and buyable tokens): the shape and
        everything computed from the worlds are kept (no rebuild on the event loop), the members
        point to the new markets. None when ``ev`` differs in anything the shape depends on."""
        old = self.ev
        if (ev.space is not old.space or ev.token_ids != old.token_ids or ev.rel.id != old.rel.id
                or [(m.alias, m.condition_id) for m in ev.rel.markets] != [(m.alias, m.condition_id) for m in old.rel.markets]
                or float(ev.settings.strategy.max_price) != self._max_price):
            return None
        cids = {rm.alias: rm.condition_id for rm in ev.rel.markets}
        members: list[Market | None] = []
        for alias, member in zip(self._aliases, self._members, strict=True):
            m = ev.markets.get(cids.get(alias, ""))
            if (member is None) != (m is None or m.yes_token_id not in ev.token_ids):
                return None
            members.append(None if member is None else m)
        new = copy.copy(self)
        new.ev = ev
        new._members = members
        new._pairs = [(j, m, self._tokens[2 * j], self._tokens[2 * j + 1]) for j, m in enumerate(members)
                      if m is not None]
        new._fees = list(self._fees)
        return new

    def _payoffs(self, idx: Sequence[int]) -> np.ndarray:
        space = self.ev.space
        cols = [space.payoff_vector(self._aliases[i // 2], Outcome.YES if i % 2 == 0 else Outcome.NO) for i in idx]
        return np.column_stack(cols) if cols else np.zeros((space.n_states, 0))

    # ------------------------------------------------------------------ evaluation
    def __call__(self, books: Any) -> Gap | None:
        """The gap on ``books``: a fresh-book view (token id -> fresh snapshot or None) or an
        ``OrderBookStore``-like object (read with ``get_fresh`` and the evaluator's
        ``max_book_age_ms``)."""
        return self.evaluate(books).gap

    def evaluate(self, books: Any) -> GapResult:
        fresh: FreshBook
        self._active = None
        if callable(books):
            costs, sizes, complete, inconsistent = self._costs(books)
        elif (isinstance(getattr(books, "_cache", None), dict)
              and (getattr(type(getattr(books, "store", None)), "get_fresh", None) is OrderBookStore.get_fresh
                   or getattr(type(getattr(books, "store", None)), "plain_reads", False))):
            if self._core_eval and (core := _eval_core(books.store)) is not None:
                costs, sizes, complete, inconsistent, solved = self._costs_core(books, core)  # the same, in the core
                if solved is not None:
                    value, weights = solved
                else:
                    value, weights = self._solve(costs)
                return self._result(value, weights, sizes, complete, inconsistent)
            costs, sizes, complete, inconsistent = self._costs_view(books)  # the observer's view of a plain store
            self._inc_core = False
        else:
            age = self.ev.settings.strategy.max_book_age_ms
            fresh = lambda t: books.get_fresh(t, age)  # noqa: E731
            costs, sizes, complete, inconsistent = self._costs(fresh)
        value, weights = self._solve(costs)
        return self._result(value, weights, sizes, complete, inconsistent)

    def _result(self, value: float, weights: list[tuple[int, float]], sizes: list[float], complete: bool,
                inconsistent: bool) -> GapResult:
        bound = value - 1.0
        if not complete:
            return GapResult(None, bound, inconsistent, self._margin)
        if not value < INF:
            return GapResult(Gap(INF, (), 0.0), INF, inconsistent, self._margin)
        size = INF
        for i, w in weights:
            if w > 0:
                size = min(size, sizes[i] / w)
        basket = tuple(self._tokens[i] for i, w in weights if w > 0)
        return GapResult(Gap(bound, basket, size if size < INF else 0.0), bound, inconsistent, self._margin)

    def _costs(self, fresh: FreshBook) -> tuple[list[float], list[float], bool, bool]:
        """Per token index: top-of-book cost (+inf: not buyable now), the size there; whether
        every needed book was usable; whether some market's books are inconsistent."""
        n = len(self._tokens)
        costs = [INF] * n
        sizes = [0.0] * n
        complete = True
        inconsistent = False
        max_price = self._max_price
        for j, m in enumerate(self._members):
            if m is None or not m.tradeable or m.taker_delay_ms != 0:
                continue  # exactly the markets build_token_inputs skips at this moment
            fees = self._fees_of(m, j)
            if fees is None:
                continue
            yt, nt = self._tokens[2 * j], self._tokens[2 * j + 1]
            yes, no = fresh(yt), fresh(nt)
            ya = na = INF
            yb = nb = None
            if yes is None:
                complete = False
            else:
                ya, costs[2 * j], sizes[2 * j], yb = self._top(yt, yes, fees, max_price)
            if no is None:
                complete = False
            else:
                na, costs[2 * j + 1], sizes[2 * j + 1], nb = self._top(nt, no, fees, max_price)
            if _inconsistent(ya, yb, na, nb, yes is not None and no is not None):
                inconsistent = True
        return costs, sizes, complete, inconsistent

    def _costs_view(self, view: Any) -> tuple[list[float], list[float], bool, bool]:
        """:meth:`_costs` on the observer's fresh-book view, re-reading only the members whose
        books may have changed since this relationship's previous evaluation: a market whose
        two tokens kept their ``OrderBookStore.versions`` entry (same epoch, same fee schedule)
        and were fresh by a sign of life still within the freshness limit has the same books, so
        its results are reused and its snapshots handed to the view (the quick filter and the
        solver read them there). Gives exactly what :meth:`_costs` gives."""
        store = view.store
        if store.epoch != self._inc_epoch:
            self._inc.clear()
            self._inc_epoch = store.epoch
        cache = view._cache
        max_age = view.max_age_ms
        self._inc_age = max_age
        entry = store.fresh_entry
        version = store.versions.get
        top_version = store.top_versions.get
        active: list[int] | None = []
        now = store.now()
        inc = self._inc
        n = len(self._tokens)
        costs = [INF] * n
        sizes = [0.0] * n
        complete = True
        inconsistent = False
        max_price = self._max_price
        fees_of = self._fees_of
        for j, m, yt, nt in self._pairs:
            if not m.tradeable or m.taker_delay_ms != 0:
                continue  # exactly the markets build_token_inputs skips at this moment
            fees = fees_of(m, j)
            if fees is None:
                continue
            if active is not None:
                active.append(j)
            c = inc.get(j)
            if (c is not None and c[0] is fees and version(yt) == c[1] and version(nt) == c[2]
                    and (now - c[3]) * 1000.0 <= max_age and (now - c[4]) * 1000.0 <= max_age
                    and yt not in cache and nt not in cache):
                cache[yt], cache[nt] = c[5], c[6]
                costs[2 * j], sizes[2 * j], costs[2 * j + 1], sizes[2 * j + 1] = c[7], c[8], c[9], c[10]
                if c[11]:
                    inconsistent = True
                continue
            vy, vn = version(yt), version(nt)
            if yt in cache:
                yes, y_alive = cache[yt], None
            else:
                yes, y_alive = entry(yt, max_age)
                cache[yt] = yes
            if nt in cache:
                no, n_alive = cache[nt], None
            else:
                no, n_alive = entry(nt, max_age)
                cache[nt] = no
            ya = na = INF
            yb = nb = None
            if yes is None:
                complete = False
            else:
                ya, costs[2 * j], sizes[2 * j], yb = self._top(yt, yes, fees, max_price)
            if no is None:
                complete = False
            else:
                na, costs[2 * j + 1], sizes[2 * j + 1], nb = self._top(nt, no, fees, max_price)
            bad = _inconsistent(ya, yb, na, nb, yes is not None and no is not None)
            if bad:
                inconsistent = True
            if yes is not None and no is not None and y_alive is not None and n_alive is not None:
                inc[j] = (fees, vy, vn, y_alive, n_alive, yes, no, costs[2 * j], sizes[2 * j], costs[2 * j + 1],
                          sizes[2 * j + 1], bad, top_version(yt), top_version(nt))
            else:
                inc.pop(j, None)
                active = None
        self._active = None if active is None else tuple(active)
        return costs, sizes, complete, inconsistent

    def _costs_core(self, view: Any, core: Any) -> tuple[list[float], list[float], bool, bool, Any]:
        """:meth:`_costs_view` (and, for the partition and chain shapes, :meth:`_solve`) in the
        compiled core (module docstring): the same values, statement by statement."""
        ce = self._ce
        if ce is None or self._ce_core is not core:
            ce = self._ce = self._new_core_eval(core)
            self._ce_core = core
            self._js = [j for j, _m, _y, _n in self._pairs]
        store = view.store
        if store.epoch != self._inc_epoch:
            ce.clear()
            self._inc_epoch = store.epoch
        max_age = view.max_age_ms
        self._inc_age = max_age
        fees_of = self._fees_of
        # what the Python loop decides first for each member, in its order (pure reads, then the
        # fee schedule, which neither reads the clock nor the store: the core's reads follow)
        fees = [None if not m.tradeable or m.taker_delay_ms != 0 else fees_of(m, j) for j, m, _y, _n in self._pairs]
        costs, sizes, complete, inconsistent, active, solved = ce.costs(view._cache, self._js, fees, float(max_age))
        self._active = active
        self._inc_core = True
        return costs, sizes, complete, inconsistent, solved

    def _new_core_eval(self, core: Any) -> Any:
        import sys  # noqa: PLC0415

        from apab.arb.ladders import MIRROR_TOL  # noqa: PLC0415

        ce = _core_module().GapEval(core, list(self._tokens), self._max_price, float(MIRROR_TOL), LAZY_BOOK,
                                    sys.version_info >= (3, 12))
        if self.shape == "partition":  # (its quick filter reads every snapshot: built at once)
            ce.set_shape("partition", exact=bool(self._exact), k=len(self._members), eager=True)
        elif self.shape == "chain":
            ce.set_shape("chain", n_w=self._n_w, intervals=list(self._chain))
        return ce

    def unchanged(self, store: Any) -> bool:
        """True when :meth:`evaluate` on ``store`` now would give exactly the result of the last
        evaluation (an observer's view of this store): every member read then is still read
        (tradeable, the same fee schedule, one whose cost is non-decreasing in the price), its
        two tokens kept their ``top_versions`` entry (no change at or above the top of the book,
        no change of state), the store its epoch, and each was fresh by a sign of life still
        within the limit; no other member became readable. False whenever in doubt (the caller
        evaluates)."""
        active = self._active
        if active is None or store.epoch != self._inc_epoch:
            return False
        if self._inc_core:  # the last evaluation ran in the core: its memo is there
            now = store.now()
            skips = [not m.tradeable or m.taker_delay_ms != 0 for _j, m, _y, _n in self._pairs]
            return self._ce.unchanged(self._pairs, skips, self._fees_of, self._fees, list(active), now,
                                      float(self._inc_age))
        top_version = store.top_versions.get
        inc = self._inc
        max_age = self._inc_age
        now = store.now()
        fees_of = self._fees_of
        k = 0
        n = len(active)
        for j, m, yt, nt in self._pairs:
            read = k < n and active[k] == j
            if not m.tradeable or m.taker_delay_ms != 0:
                if read:
                    return False
                continue
            fees = fees_of(m, j)
            if fees is None:
                if read:
                    return False
                continue
            if not read or not self._fees[j][2]:
                return False
            k += 1
            c = inc.get(j)
            if (c is None or c[0] is not fees or top_version(yt) != c[12] or top_version(nt) != c[13]
                    or (now - c[3]) * 1000.0 > max_age or (now - c[4]) * 1000.0 > max_age):
                return False
        return k == n

    def _fees_of(self, m: Market, j: int) -> FeeSchedule | None:
        key = (m.fees_enabled, m.fee_rate, m.fee_exponent, m.fee_taker_only)
        cached = self._fees[j]
        if cached[0] == key:
            return cached[1]
        try:
            fees: FeeSchedule | None = FeeSchedule.for_market(m)
        except ValueError:  # build_token_inputs skips such a market
            fees = None
        self._fees[j] = (key, fees, fees is not None and cost_nondecreasing(fees))
        return fees

    def _top(self, token: str, book: BookSnapshot, fees: FeeSchedule, max_price: float
             ) -> tuple[float, float, float, float | None]:
        """(lowest valid ask, its cost with the fee and size: :func:`_ask_cost`; best valid bid),
        each side rescanned only when the store hands out a new level tuple (one cache entry per
        token: every token of every evaluation comes here)."""
        asks, bids = book.asks, book.bids
        c = self._asks.get(token)
        if c is not None and c[0] is asks and c[1] is fees:
            if c[5] is bids:
                return c[2], c[3], c[4], c[6]
            raw, eff, size = c[2], c[3], c[4]
        else:
            raw, eff, size = _ask_cost(asks, fees, max_price)
        best = c[6] if c is not None and c[5] is bids else _best_bid(bids)
        if type(asks) is tuple and type(bids) is tuple:  # immutable: their identity stands for their content
            self._asks[token] = (asks, fees, raw, eff, size, bids, best)
        else:
            self._asks.pop(token, None)
        return raw, eff, size, best

    # ------------------------------------------------------------------ the LP per shape
    def _solve(self, costs: list[float]) -> tuple[float, list[tuple[int, float]]]:
        """(c*, the optimal basket as (token index, shares per unit of payout))."""
        if self.shape == "partition":
            return self._solve_partition(costs)
        if self.shape == "chain":
            return self._solve_chain(costs)
        if self.shape == "vertices":
            return self._solve_vertices(costs)
        return self._solve_lp(costs)

    def _solve_partition(self, costs: list[float]) -> tuple[float, list[tuple[int, float]]]:
        k = len(self._members)
        best = INF
        basket: list[tuple[int, float]] = []
        if self._exact:
            total = sum(costs[0::2])
            if total < best:
                best, basket = total, [(2 * j, 1.0) for j in range(k)]
        for j in range(k):
            pair = costs[2 * j] + costs[2 * j + 1]
            if pair < best:
                best, basket = pair, [(2 * j, 1.0), (2 * j + 1, 1.0)]
        nos = sorted((costs[2 * j + 1], j) for j in range(k) if costs[2 * j + 1] < INF)
        acc = 0.0
        best_m = 0
        for m, (b, _j) in enumerate(nos, 1):
            acc += b
            if m >= 2 and acc / (m - 1) < best:
                best, best_m = acc / (m - 1), m
        if best_m:
            basket = [(2 * j + 1, 1.0 / (best_m - 1)) for _b, j in nos[:best_m]]
        return best, basket

    def _solve_chain(self, costs: list[float]) -> tuple[float, list[tuple[int, float]]]:
        n_w = self._n_w
        # best_p[q]: cheapest token paying on a prefix that covers positions 0..q-1 (q >= 1);
        # best_s[q]: cheapest token paying on a suffix that covers q..n_w-1 (q <= n_w - 1)
        best_p: list[tuple[float, int]] = [(INF, -1)] * (n_w + 1)
        best_s: list[tuple[float, int]] = [(INF, -1)] * (n_w + 1)
        best_p[0] = best_s[n_w] = (0.0, -1)
        for i, lo, hi in self._chain:
            c = costs[i]
            if not c < INF:
                continue
            if lo == 0 and c < best_p[hi + 1][0]:
                best_p[hi + 1] = (c, i)
            if hi == n_w - 1 and c < best_s[lo][0]:
                best_s[lo] = (c, i)
        for q in range(n_w - 1, 0, -1):  # a prefix covering more also covers less
            if best_p[q + 1][0] < best_p[q][0]:
                best_p[q] = best_p[q + 1]
        for q in range(1, n_w):  # a suffix starting earlier also covers a later start
            if best_s[q - 1][0] < best_s[q][0]:
                best_s[q] = best_s[q - 1]
        best = INF
        pick: tuple[int, int] = (-1, -1)
        for q in range(n_w + 1):
            v = best_p[q][0] + best_s[q][0]
            if v < best:
                best, pick = v, (best_p[q][1], best_s[q][1])
        basket = [(i, 1.0) for i in dict.fromkeys(pick) if i >= 0]
        return best, basket

    def _solve_vertices(self, costs: list[float]) -> tuple[float, list[tuple[int, float]]]:
        cols = self._cols
        c = np.array([costs[i] for i in cols])
        bad = ~np.isfinite(c)
        if bad.all():
            return INF, []
        c[bad] = 0.0
        vals = self._verts @ c
        if bad.any():
            vals[(self._vmask @ bad.astype(float)) > 0] = INF
        best = int(np.argmin(vals))
        value = float(vals[best])
        if not value < INF:
            return INF, []
        v = self._verts[best]
        return value, [(cols[t], float(v[t])) for t in np.nonzero(v)[0]]

    def _solve_lp(self, costs: list[float]) -> tuple[float, list[tuple[int, float]]]:
        cols = self._cols
        key = tuple(costs[i] for i in cols)
        memo = self._lp_memo
        if memo is not None and memo[0] == key:
            return memo[1]
        avail = tuple(t for t, c in enumerate(key) if c < INF)
        out: tuple[float, list[tuple[int, float]]] = (INF, [])
        if avail and self._lp_a is not None:
            out = self._highs(key, avail) if self._lp_method == "highs" else self._simplex(key, avail)
        self._lp_memo = (key, out)
        return out

    def _simplex(self, key: tuple[float, ...], avail: tuple[int, ...]) -> tuple[float, list[tuple[int, float]]]:
        """:class:`WarmLP` over the tokens that have a cost now, one warm basis kept per such set
        (the last :data:`_LP_STATES_MAX`: books come and go, a set seen before starts warm)."""
        lp = self._lp_states.pop(avail, None)
        if lp is None:
            if len(self._lp_states) >= _LP_STATES_MAX:
                del self._lp_states[next(iter(self._lp_states))]
            assert self._lp_a is not None
            pay = self._lp_a
            lp = WarmLP(pay if len(avail) == pay.shape[1] else pay[:, list(avail)])
        self._lp_states[avail] = lp  # most recently used last
        try:
            found = lp.solve([key[t] for t in avail])
        except (np.linalg.LinAlgError, FloatingPointError):  # a singular basis (never seen)
            found = None
        if found is None or not math.isfinite(found[0]) and found[1]:
            self._lp_states.pop(avail, None)  # the next call starts from the slack basis again
            return self._highs(key, avail)  # the iteration cap or a broken basis (never seen): HiGHS decides
        return found[0], [(self._cols[avail[t]], w) for t, w in found[1]]

    def _highs(self, key: tuple[float, ...], avail: tuple[int, ...]) -> tuple[float, list[tuple[int, float]]]:
        from scipy.optimize import linprog  # noqa: PLC0415 - only the rare large awkward shapes need it

        from apab.arb.solver import highs_options  # noqa: PLC0415

        assert self._lp_a is not None
        sel = list(avail)
        res = linprog(np.array([key[t] for t in sel]), A_ub=-self._lp_a[:, sel].astype(float),
                      b_ub=-np.ones(self._lp_a.shape[0]), bounds=(0, None), method="highs",
                      options=highs_options() or None)  # observe.solver_threads
        if res.status == 0:
            return float(res.fun), [(self._cols[avail[t]], float(x)) for t, x in enumerate(res.x) if x > 1e-12]
        return INF, []


def set_float_cache_bytes(n: float) -> None:
    """The bound of the WarmLPs' float matrices in this process (a cache: only the CPU depends on
    it). A worker process of K follows about 1/K of the relationships: 1/K of the one process's
    bound keeps the same share of them warm, and K processes together the same total."""
    global _LP_FLOAT_BYTES
    _LP_FLOAT_BYTES = max(1, int(n))


class WarmLP:
    """``min c.x  s.t.  A x >= 1, x >= 0`` for one fixed 0/1 matrix ``A`` (worlds x tokens) and
    changing costs ``c > 0``, by a revised simplex on its dual ``max 1.y  s.t.  A^T y + s = c,
    y, s >= 0`` (``n`` = tokens rows, so the basis is n x n however many worlds there are).

    Warm start: the basis of the previous call is kept. A new ``c`` changes only the dual's
    right-hand side, so that basis stays dual feasible (its reduced costs do not depend on ``c``)
    and a few dual-simplex pivots make it primal feasible again (often none: the optimal basket is
    unchanged and the call costs one n x n product). The first call starts from the slack basis
    (``y = 0``, feasible since ``c > 0``) with primal-simplex pivots (Dantzig's rule for the
    first :data:`_LP_DANTZIG_PIVOTS`, then Bland's). Bland's rule (smallest index) otherwise, so
    degenerate pivots cannot cycle. B^-1 and the reduced costs are updated per pivot
    (one product with ``A`` each) and recomputed from scratch every :data:`_LP_REFACTOR` pivots and
    at every optimum reached by pivoting, so the answer depends only on the final basis. The
    primal optimum ``x`` is minus the simplex multipliers; the value is ``c.x``. A world no token
    pays in makes the dual unbounded: the primal is infeasible (``+inf``, as HiGHS reports it)."""

    __slots__ = ("a8", "m", "n", "basis", "fb", "binv", "d_y", "d_s", "_x", "_empty_row", "_updates", "__weakref__")

    def __init__(self, a: np.ndarray):
        self.a8 = np.ascontiguousarray(a, dtype=np.uint8)  # (m worlds, n tokens), 0/1, as bytes
        self.m, self.n = self.a8.shape
        self.basis = list(range(self.m, self.m + self.n))  # the slacks
        self.fb = np.zeros(self.n)  # objective of the basic variables: -1 for a y column, 0 for a slack
        self.binv = np.eye(self.n)
        self.d_y = np.full(self.m, -1.0)  # reduced costs of the y columns (0 when basic)
        self.d_s = np.zeros(self.n)  # ... and of the slacks
        self._updates = 0  # pivots since B^-1 was last computed from scratch
        self._x: np.ndarray | None = None  # primal solution of the current basis (cached)
        self._empty_row = bool(self.m) and not bool(self.a8.any(axis=1).all())

    def _af(self) -> np.ndarray:
        """The matrix as floats (what the products need), from a cache of bounded size shared by
        every WarmLP (:data:`_LP_FLOAT_BYTES`): the bytes are kept, the floats only while used."""
        key = id(self)
        a = _FLOAT_CACHE.get(key)
        if a is not None and a[0]() is self:
            _FLOAT_CACHE.move_to_end(key)
            return a[1]
        f = self.a8.astype(float)
        _FLOAT_CACHE[key] = (weakref.ref(self), f)
        global _float_bytes
        _float_bytes += f.nbytes
        while _float_bytes > _LP_FLOAT_BYTES and len(_FLOAT_CACHE) > 1:
            _k, (_ref, old) = _FLOAT_CACHE.popitem(last=False)
            _float_bytes -= old.nbytes
        return f

    def _column(self, j: int) -> np.ndarray:
        if j < self.m:
            return self.a8[j].astype(float)
        col = np.zeros(self.n)
        col[j - self.m] = 1.0
        return col

    def _pivot(self, i: int, j: int, u: np.ndarray, r_y: np.ndarray) -> None:
        """Column ``j`` replaces basic row ``i`` (``u = B^-1 a_j``, ``r_y = A (B^-1)_i``, the
        pivot row over the y columns): rank-one updates of B^-1 and of the reduced costs."""
        row = self.binv[i]
        theta = (self.d_y[j] if j < self.m else self.d_s[j - self.m]) / u[i]
        self.d_y -= theta * r_y
        self.d_s -= theta * row
        self.basis[i] = j
        self.fb[i] = -1.0 if j < self.m else 0.0
        self._updates += 1
        self._x = None
        if self._updates >= _LP_REFACTOR:
            self._refactor()
            return
        binv = self.binv
        new_row = row / u[i]
        binv -= np.outer(u, new_row)
        binv[i] = new_row

    def _refactor(self) -> None:
        self.binv = np.linalg.inv(np.column_stack([self._column(k) for k in self.basis]))
        pi = self.fb @ self.binv
        self.d_y = -1.0 - self._af() @ pi
        self.d_s = -pi
        for k in self.basis:  # basic: exactly 0
            if k < self.m:
                self.d_y[k] = 0.0
            else:
                self.d_s[k - self.m] = 0.0
        self._updates = 0

    def solve(self, costs: Sequence[float]) -> tuple[float, list[tuple[int, float]]] | None:
        """(c*, [(token index, x_t > 0)]) or ``(inf, [])`` when no basket covers every world;
        None when the iteration cap was reached (the caller falls back)."""
        if self._empty_row or self.n == 0:
            return INF, []
        c = np.asarray(costs, dtype=float)
        m, basis = self.m, self.basis  # (the float matrix only when pivoting: most calls do not)
        for it in range(_LP_MAX_PIVOTS):
            bland = it >= _LP_DANTZIG_PIVOTS
            xb = self.binv @ c
            neg = np.nonzero(xb < -_LP_TOL)[0]
            if len(neg):  # dual simplex: the leaving row with the smallest variable index
                i = min((int(r) for r in neg), key=basis.__getitem__)
                row = self.binv[i]
                r_y = self._af() @ row
                best_j, best = -1, INF
                cand = np.nonzero(r_y < -_LP_TOL)[0]
                if len(cand):
                    ratios = self.d_y[cand] / -r_y[cand]
                    best = float(ratios.min())
                    best_j = int(cand[np.nonzero(ratios <= best + _LP_TIE)[0][0]])
                for t in np.nonzero(row < -_LP_TOL)[0]:
                    ratio = float(self.d_s[t] / -row[t])
                    if ratio < best - _LP_TIE or (ratio <= best + _LP_TIE and m + int(t) < best_j):
                        best_j, best = m + int(t), ratio
                if best_j < 0:
                    return None  # dual infeasible: cannot happen with c > 0
                self._pivot(i, best_j, self.binv @ self._column(best_j), r_y)
                continue
            enter = np.nonzero(self.d_y < -_LP_TOL)[0]
            if len(enter):  # the most negative reduced cost first; the smallest index once pivots run long
                j = int(enter[0]) if bland else int(enter[np.argmin(self.d_y[enter])])
            else:
                slack = np.nonzero(self.d_s < -_LP_TOL)[0]
                if not len(slack):
                    if self._updates:  # reached by pivoting: B^-1 and x from scratch
                        self._refactor()
                        if (self.d_y < -_LP_TOL).any() or (self.d_s < -_LP_TOL).any():
                            continue  # the updates had drifted: go on from the exact basis
                    return self._optimum(c)
                j = m + int(slack[0])
            u = self.binv @ self._column(j)
            leave, best = -1, INF
            for i in np.nonzero(u > _LP_TOL)[0]:
                ratio = float(xb[i] / u[i])
                if ratio < best - _LP_TIE or (ratio <= best + _LP_TIE and basis[i] < basis[leave]):
                    leave, best = int(i), ratio
            if leave < 0:
                return INF, []  # the dual is unbounded: no basket covers every world
            self._pivot(leave, j, u, self._af() @ self.binv[leave])
        return None

    def _optimum(self, c: np.ndarray) -> tuple[float, list[tuple[int, float]]]:
        x = self._x
        if x is None:
            x = -(self.fb @ self.binv)
            snapped = np.round(x * _LP_SNAP) / _LP_SNAP  # a vertex is rational: 1.0, not 1.0000000000000002
            close = np.abs(x - snapped) < 1e-12
            x[close] = snapped[close]
            self._x = x
        weights = [(int(t), float(x[t])) for t in np.nonzero(x > 1e-12)[0]]
        return float(sum(c[t] * w for t, w in weights)), weights
