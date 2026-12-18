"""Worst-case-optimal trading over a relationship's feasible worlds.

One optimisation serves three purposes:

* **entry** - with no holdings, find the basket whose guaranteed payout exceeds its cost
  by the most (an arbitrage), respecting order-book depth, fees, budget and minimum sizes;
* **recovery** - after a failed leg, given what we actually hold, find the buys/sells that
  maximise the worst-case final value (complete the basket, or unwind, or a mix);
* **exit** - given a held basket, sell early when the books pay more than holding does.

Limit safety
------------
Each leg is sent as ONE limit order priced at the deepest ladder level it touches (a FOK BUY /
FAK SELL). Such an order may legally fill every share at that limit - e.g. when a competitor
takes the cheap top level first - so a plan is only safe if it still meets its threshold when
every leg is valued at its limit: ``worst_case_payout + sum(sell shares * (L - fee(L))) -
sum(buy shares * limit_value(L)) - baseline >= min_improvement``. A FOK BUY is signed for
``shares * L`` USDC and one that fills below its limit may spend all of it on more shares (taker
price improvement), each charged a fee at a price between the best ask ``b`` and ``L``; so a
buy's per-share worst case is ``limit_value(L) = L + max fee over [b, L] * L / b``
(``ladders.worst_buy_cost``; ``L + fee(L)`` for the best level, ``L`` on a fee-free market), which
grows with ``L``. A sell's is ``L - fee(L)``. ``LadderLevel.limit_value`` carries a buy's (NaN:
its ``unit_value``), and a running max/min over the ladder guards odd schedules. The MILP models
this exactly with one-hot "deepest level" binaries per order: the deepest level fixes ``L``, so
the per-share coefficient is a constant of each segment.

Formulation (shares / USDC). Each token has at most one BUY and one SELL order ("side"). An
order fills best price first, so an order whose deepest level is ``l`` has a size between
``depth[l-1]`` (all shallower levels) and ``depth[l]``; on that segment its book value, notional
and value at the limit are linear in the size::

    variables  d[s,l] in {0,1}     side s's order has deepest level l   (sum_l d[s,l] <= 1)
               q[s,l]              its size if so, else 0: lo[s,l]*d[s,l] <= q[s,l] <= depth[l]*d[s,l]
               z                   worst-case payout of the final holdings
    size[s]  = sum_l q[s,l];   final[t] = hold[t] + size(BUY of t) - size(SELL of t)
    book[s]  = sum_l unit_value[l]*q[s,l] + offset[l]*d[s,l]   (exact walked value)
    limit[s] = sum_l limit_unit[l]*q[s,l]                      (every share at the limit)
    maximise   z - sum_buys book + sum_sells book
    subject to z <= sum_t payoff[w,t] * final[t]                  for every distinct world w
               sum_buys limit <= budget                             (worst-case spend)
               z + sum_sells limit - sum_buys limit >= baseline + min_improvement
               a SELL of a token excludes a BUY of the other outcome of its market (YES bids and
                   NO asks are the SAME resting orders - research R1-4) and of the token itself
               entry only: z >= (1+min_roi)*cost and (1-min_edge)*z >= cost

``lo[s,l]`` is the largest of ``depth[l-1]``, the minimum order size and the size reaching the
minimum notional, rounded up to the size step. ``unit_value`` is USDC per share *paid* (asks,
fees included) or *received* (bids, fees deducted). Book costs are convex along a ladder, so
the LP relaxation is exact for them; the solve starts from it (see :func:`_solve`). The plan is
rounded down to the exchange size step and re-priced by walking the ladders best price first,
and the rounded plan is re-checked against every threshold.
"""

from __future__ import annotations

import math
import time
import warnings
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field

import numpy as np
from scipy import sparse
from scipy.optimize import Bounds, LinearConstraint, milp

from apab.logic.states import StateSpace
from apab.models import Level, Outcome

EPS = 1e-9
_BUDGET_TOL = 1e-6  # USDC
_SOLVER_NOISE = 1e-7  # shares; HiGHS returns sizes within its feasibility tolerance
# Rounding a plan down to the size step can push it a hair under its limit-price threshold;
# the MILP is then re-solved once with the threshold raised by the shortfall.
_ROUNDING_RETRIES = 1
_RATIO_MARGIN = 1e-6  # USDC
_MIP_REL_GAP = 1e-3  # relative optimality gap: 0.1% of the plan value is not worth more solver time
_SCALE_CUTS = (0.001, 0.003, 0.01, 0.03, 0.1, 0.3)  # buy scale-downs tried by _scaled_incumbent
_SCALE_BISECTIONS = 6
# What the MILP solves cost in this process, for the observer's CPU ledger (process.cpu.plan):
# [LP relaxations, their seconds, branch-and-bound runs, their seconds, rounding re-solves], every
# caller of :func:`_solve` (perf counter around each HiGHS call; nothing here changes a result).
SOLVE_STATS: list[float] = [0, 0.0, 0, 0.0, 0]

# HiGHS' threads in this process (observe.solver_threads): 0 = HiGHS' own choice (its global task
# scheduler starts worker threads at the first run; today's behaviour, no option passed), 1 = one
# thread (``threads=1`` passed to every HiGHS call of this module and of the gap function's
# ``gap_lp = "highs"``). HiGHS fixes its scheduler at the first run in a process: set it before.
HIGHS_THREADS = 0
FORCE_HIGHS_THREADS: int | None = None  # the test setup only (tests/conftest.py, APAB_TEST_SOLVER_THREADS)
SOLVER_THREADS = (0, 1)
# scipy passes an option it does not know (threads) to HiGHS verbatim, with this warning (milp:
# RuntimeWarning, linprog: OptimizeWarning): silenced once, when the setting is applied
_THREADS_WARNING = r"Unrecognized options detected: \{'threads'(: \d+)?\}\. These will be passed to HiGHS verbatim\."


def highs_options() -> dict[str, int]:
    """The HiGHS options of :data:`HIGHS_THREADS` for a scipy call ({} = none: today's call)."""
    return {"threads": HIGHS_THREADS} if HIGHS_THREADS else {}


def set_highs_threads(n: int) -> int:
    """Apply observe.solver_threads to this process (:data:`FORCE_HIGHS_THREADS` wins when set);
    returns the value in force. 1: one probe solve with the option checks that this scipy passes it
    to HiGHS (raises RuntimeError otherwise: the observer does not start) and the option's warning
    is silenced from then on. Setting 0 after 1 stops passing the option; the scheduler HiGHS
    already started keeps its one thread until the process ends."""
    global HIGHS_THREADS
    n = int(FORCE_HIGHS_THREADS if FORCE_HIGHS_THREADS is not None else n)
    if n not in SOLVER_THREADS:
        raise ValueError(f"observe.solver_threads must be one of {SOLVER_THREADS}, not {n}")
    if n == HIGHS_THREADS:
        return n
    if n:
        from scipy.optimize import OptimizeWarning  # noqa: PLC0415

        problem = highs_threads_problem(n)
        if problem:
            raise RuntimeError(f"observe.solver_threads = {n}: {problem}; set it to 0")
        for category in (RuntimeWarning, OptimizeWarning):
            warnings.filterwarnings("ignore", message=_THREADS_WARNING, category=category)
    HIGHS_THREADS = n
    return n


def highs_threads_problem(n: int) -> str | None:
    """None when this scipy passes ``threads=n`` to HiGHS (one tiny MILP with the option: it runs
    HiGHS, so in a fresh process it also fixes the scheduler at ``n``), else why not."""
    with warnings.catch_warnings(record=True) as seen:
        warnings.simplefilter("always")
        try:
            res = milp(c=np.array([-1.0]), integrality=np.array([1]), bounds=Bounds([0.0], [1.0]),
                       options={"disp": False, "threads": int(n)})
        except Exception as exc:  # a scipy that refuses the option
            return f"this scipy refuses HiGHS' threads option ({type(exc).__name__}: {exc})"
    dropped = [str(w.message) for w in seen if "threads" in str(w.message) and "verbatim" not in str(w.message)]
    if dropped:
        return f"this scipy does not pass HiGHS' threads option ({dropped[0]})"
    if res.status != 0:
        return f"a test solve with the option ended with status {res.status}"
    return None


@dataclass(frozen=True, slots=True)
class LadderLevel:
    price: float  # book price of the level (what a limit order must cross)
    size: float  # shares available at this level (shares we receive / deliver)
    unit_value: float  # USDC per share: paid incl. fees (asks) or received net of fees (bids)
    # USDC per share an order limited at this level's price may pay (asks) / receive (bids) in
    # the worst case, every share filled within the limit (see "Limit safety"). NaN: unit_value.
    limit_value: float = math.nan


@dataclass(slots=True)
class TokenInput:
    token_id: str
    alias: str
    outcome: Outcome
    condition_id: str = ""
    asks: Sequence[LadderLevel] = ()  # ascending price
    bids: Sequence[LadderLevel] = ()  # descending price
    min_order_size: float = 0.0  # shares; applies to buys and sells
    size_step: float = 0.01
    max_buy_shares: float | None = None
    min_buy_notional: float = 0.0  # USDC; marketable BUY orders below this are rejected (~$1)


@dataclass(slots=True)
class TradeLeg:
    token: TokenInput
    side: str  # "BUY" | "SELL"
    shares: float
    value: float  # USDC paid (BUY, incl. fees) or received (SELL, net of fees) walking the book
    limit_price: float  # worst price touched = the order's limit price
    levels: list[Level] = field(default_factory=list)  # (price, shares) taken per level
    # USDC paid (BUY, incl. fees) / received (SELL, net of fees) in the worst case of an order
    # limited at ``limit_price`` (every share there; a BUY's price-improvement fee included, see
    # "Limit safety") - what a FOK BUY / FAK SELL limited there may legally do. NaN = unknown.
    worst_value: float = math.nan


@dataclass(slots=True)
class Plan:
    legs: list[TradeLeg]
    cost: float  # USDC paid for buys
    proceeds: float  # USDC received for sells
    final_holdings: dict[str, float]  # token_id -> shares after the plan
    worst_case_payout: float  # min over worlds of the final holdings' payout
    best_case_payout: float
    worst_case_value: float  # worst_case_payout + proceeds - cost
    baseline_value: float  # worst-case payout of current holdings if we do nothing
    improvement: float  # worst_case_value - baseline_value
    payout_by_world: np.ndarray
    solver_status: str

    @property
    def buys(self) -> list[TradeLeg]:
        return [leg for leg in self.legs if leg.side == "BUY"]

    @property
    def sells(self) -> list[TradeLeg]:
        return [leg for leg in self.legs if leg.side == "SELL"]

    @property
    def cost_at_limits(self) -> float:
        """The most USDC the buys can cost, each leg filled within its limit price (fees incl., a
        price-improved FOK BUY's extra shares and their fees too: see "Limit safety")."""
        return float(sum(leg.worst_value for leg in self.buys))

    @property
    def proceeds_at_limits(self) -> float:
        """USDC received for the sells if every share fills at its leg's limit price."""
        return float(sum(leg.worst_value for leg in self.sells))

    @property
    def worst_case_value_at_limits(self) -> float:
        """``worst_case_value`` with every leg filled entirely at its limit price: what the plan
        guarantees whatever prices (within its limits) its orders actually fill at."""
        return self.worst_case_payout + self.proceeds_at_limits - self.cost_at_limits


def _payoff_matrix(space: StateSpace, tokens: Sequence[TokenInput]) -> np.ndarray:
    """(n_worlds, n_tokens) payout per share."""
    if not tokens:
        return np.zeros((space.n_states, 0))
    return np.column_stack([space.payoff_vector(t.alias, t.outcome) for t in tokens])


def walk_ladder(levels: Sequence[LadderLevel], shares: float) -> tuple[float, float, list[Level]]:
    """Take ``shares`` from a ladder best-first. Returns (USDC value, worst price, levels).

    Raises ValueError if the ladder is too shallow.
    """
    remaining = shares
    value = 0.0
    worst = 0.0
    taken: list[Level] = []
    for lv in levels:
        if remaining <= EPS:
            break
        q = min(lv.size, remaining)
        if q <= EPS:
            continue
        value += q * lv.unit_value
        worst = lv.price
        taken.append(Level(lv.price, q))
        remaining -= q
    if remaining > 1e-7:
        raise ValueError(f"ladder too shallow: {remaining:.6f} shares short")
    return value, worst, taken


def limit_unit_values(levels: Sequence[LadderLevel], *, buy: bool) -> list[float]:
    """Per-share worst value of an order limited at each level's price (ladder best-first):
    USDC paid per share (asks) or received per share (bids) whatever prices within the limit
    the order fills at.

    That is each level's ``limit_value`` (asks: covers the fee of a price-improved FOK BUY, see
    "Limit safety"), or its ``unit_value`` when the level has none; the running max (asks) / min
    (bids) also covers a ladder whose fee-adjusted values are not monotone.
    """
    out: list[float] = []
    acc = -math.inf if buy else math.inf
    for lv in levels:
        worst = lv.unit_value
        if not math.isnan(lv.limit_value):
            worst = max(worst, lv.limit_value) if buy else min(worst, lv.limit_value)
        acc = max(acc, worst) if buy else min(acc, worst)
        out.append(acc)
    return out


def _floor_step(x: float, step: float) -> float:
    if x <= 0:
        return 0.0
    n = math.floor(x / step + 1e-6)
    return round(n * step, 8)


def _ceil_step(x: float, step: float) -> float:
    if x <= 0:
        return 0.0
    return round(math.ceil(x / step - 1e-6) * step, 8)


def evaluate_holdings(space: StateSpace, tokens: Sequence[TokenInput], holdings: Mapping[str, float]) -> np.ndarray:
    """Payout of ``holdings`` (token_id -> shares) in every feasible world."""
    pay = _payoff_matrix(space, tokens)
    h = np.array([holdings.get(t.token_id, 0.0) for t in tokens], dtype=float)
    return pay @ h if len(tokens) else np.zeros(space.n_states)


# ------------------------------------------------------------------------------- MILP model


class _Model:
    """A sparse MILP under construction (minimisation, solved by HiGHS through scipy)."""

    def __init__(self) -> None:
        self.c: list[float] = []
        self.lb: list[float] = []
        self.ub: list[float] = []
        self.integrality: list[int] = []
        self.rlo: list[float] = []
        self.rhi: list[float] = []
        self._ri: list[int] = []
        self._ci: list[int] = []
        self._v: list[float] = []
        self._blocks: list[tuple[np.ndarray, np.ndarray, np.ndarray]] = []  # from rows()
        self._nnz = 0
        self._a: tuple[tuple[int, int, int], sparse.csr_array] | None = None  # cached matrix
        self._block: tuple[tuple[int, ...], sparse.csr_array] | None = None  # cached rows

    def var(self, lb: float, ub: float, cost: float = 0.0, *, binary: bool = False) -> int:
        self.c.append(cost)
        self.lb.append(lb)
        self.ub.append(ub)
        self.integrality.append(1 if binary else 0)
        return len(self.c) - 1

    def row(self, terms: Iterable[tuple[int, float]], lo: float = -math.inf, hi: float = math.inf) -> int:
        r = len(self.rlo)
        for col, val in terms:
            self._ri.append(r)
            self._ci.append(col)
            self._v.append(val)
            self._nnz += 1
        self.rlo.append(lo)
        self.rhi.append(hi)
        return r

    def rows(self, ri: np.ndarray, ci: np.ndarray, v: np.ndarray, lo: np.ndarray, hi: np.ndarray) -> range:
        """Add ``len(lo)`` rows at once from triplets (``ri`` counts from the first new row)."""
        start = len(self.rlo)
        self._blocks.append((ri + start, ci, v))
        self._nnz += len(v)
        self.rlo.extend(lo.tolist())
        self.rhi.extend(hi.tolist())
        return range(start, len(self.rlo))

    def _key(self) -> tuple[int, int, int]:
        return (self._nnz, len(self.rlo), len(self.c))

    def matrix(self) -> sparse.csr_array:
        if self._a is None or self._a[0] != self._key():
            ri = np.concatenate([np.array(self._ri, dtype=np.int64)] + [b[0] for b in self._blocks])
            ci = np.concatenate([np.array(self._ci, dtype=np.int64)] + [b[1] for b in self._blocks])
            v = np.concatenate([np.array(self._v, dtype=float)] + [b[2] for b in self._blocks])
            a = sparse.csr_array((v, (ri, ci)), shape=(len(self.rlo), len(self.c)))
            self._a = (self._key(), a)
        return self._a[1]

    def block(self, rows: range) -> sparse.csr_array:
        """The matrix rows ``rows`` (cached while the model is unchanged)."""
        key = (rows.start, rows.stop, *self._key())
        if self._block is None or self._block[0] != key:
            self._block = (key, self.matrix()[rows.start:rows.stop])
        return self._block[1]

    def objective(self, x: np.ndarray) -> float:
        return float(np.dot(self.c, x))

    def satisfied_by(self, x: np.ndarray, tol: float = 1e-7) -> bool:
        """True if ``x`` meets every bound and row (within ``tol``)."""
        ax = self.matrix() @ x
        return bool(
            np.all(x >= np.array(self.lb) - tol) and np.all(x <= np.array(self.ub) + tol)
            and np.all(ax >= np.array(self.rlo) - tol) and np.all(ax <= np.array(self.rhi) + tol)
        )

    def milp(self, time_limit_s: float, *, relax: bool = False):  # -> scipy OptimizeResult
        return milp(
            c=np.array(self.c),
            constraints=[LinearConstraint(self.matrix(), np.array(self.rlo), np.array(self.rhi))],
            integrality=np.zeros(len(self.c)) if relax else np.array(self.integrality),
            bounds=Bounds(np.array(self.lb), np.array(self.ub)),
            options={"time_limit": max(time_limit_s, 1e-3), "disp": False, "mip_rel_gap": _MIP_REL_GAP,
                     **highs_options()},
        )


@dataclass
class _Side:
    """MILP columns of one token's buys or sells: ONE order, filled best price first.

    One-hot binaries ``d[i]`` pick the order's deepest level; ``q[i]`` is the order size when
    candidate ``i`` is the deepest level (else 0), so it lies between the depth of the shallower
    levels and the depth including that level. On that segment the order's book value
    (``unit*q + offset``), its notional and its value at the limit price (``limit_unit*q``)
    are all linear, which keeps the LP relaxation tight.
    """

    ti: int  # token index
    buy: bool
    levels: list[LadderLevel] = field(default_factory=list)  # ladder prefix the order may walk
    level_limit_units: list[float] = field(default_factory=list)  # per level of ``levels``
    d: list[int] = field(default_factory=list)  # per candidate deepest level: binary
    q: list[int] = field(default_factory=list)  # per candidate: order size, or 0
    unit: list[float] = field(default_factory=list)  # per candidate: the level's unit_value
    offset: list[float] = field(default_factory=list)  # per candidate: book-value intercept
    limit_unit: list[float] = field(default_factory=list)  # per candidate: value/share at limit
    lo: list[float] = field(default_factory=list)  # per candidate: smallest order size
    hi: list[float] = field(default_factory=list)  # per candidate: largest order size

    def trades(self) -> list[tuple[int, float]]:
        """Terms of the 0/1 expression "this side sends an order"."""
        return [(c, 1.0) for c in self.d]

    def book_value(self, coef: float = 1.0) -> list[tuple[int, float]]:
        """USDC paid (buys) / received (sells) walking the book."""
        return [(c, coef * u) for c, u in zip(self.q, self.unit, strict=True)] + [
            (c, coef * o) for c, o in zip(self.d, self.offset, strict=True)
        ]

    def value_at_limit(self, coef: float = 1.0) -> list[tuple[int, float]]:
        """USDC paid / received if every share fills at the order's limit price."""
        return [(c, coef * u) for c, u in zip(self.q, self.limit_unit, strict=True)]


def _add_side(
    m: _Model, ti: int, tok: TokenInput, *, buy: bool, max_shares: float, budget: float
) -> _Side | None:
    """Add the columns and rows of one token side; None if it cannot trade at all."""
    ladder = [lv for lv in (tok.asks if buy else tok.bids) if lv.size > EPS]
    sign = 1.0 if buy else -1.0  # objective: minimise cost, maximise proceeds
    side = _Side(ti, buy)
    depth = value = notional = 0.0  # of the levels shallower than the current one
    for lv, limit_unit in zip(ladder, limit_unit_values(ladder, buy=buy), strict=True):
        if depth >= max_shares - EPS:
            break  # shallower levels already hold every share this side may trade
        if buy and depth * limit_unit >= budget:
            break  # an order reaching this level would cost more than the budget at its limit
        hi = min(depth + lv.size, max_shares)
        # minimums rounded up to the size step, so flooring the order to the step keeps them
        lo = max(depth, _ceil_step(tok.min_order_size, tok.size_step))
        need = tok.min_buy_notional - notional if buy else 0.0
        if need > EPS:  # notional of q shares reaching this level: notional + price*(q - depth)
            lo = max(lo, _ceil_step(depth + need / lv.price, tok.size_step)) if lv.price > 0 else math.inf
        if lo <= hi + EPS:  # an order may end at this level
            offset = value - lv.unit_value * depth
            d = m.var(0.0, 1.0, sign * offset, binary=True)
            q = m.var(0.0, hi, sign * lv.unit_value)
            m.row([(q, 1.0), (d, -hi)], hi=0.0)
            if lo > EPS:
                m.row([(q, 1.0), (d, -min(lo, hi))], lo=0.0)
            side.d.append(d)
            side.q.append(q)
            side.unit.append(lv.unit_value)
            side.offset.append(offset)
            side.limit_unit.append(limit_unit)
            side.lo.append(min(lo, hi))
            side.hi.append(hi)
        side.levels.append(lv)
        side.level_limit_units.append(limit_unit)
        depth += lv.size
        value += lv.size * lv.unit_value
        notional += lv.size * lv.price
    if not side.d:
        return None
    m.row(side.trades(), hi=1.0)  # one order per side
    return side


def _round_relaxed(x: np.ndarray, sides: Sequence[_Side], buy_scale: float = 1.0) -> np.ndarray | None:
    """Integral point with the LP solution's order sizes (buys scaled by ``buy_scale``): every
    order on the shallowest segment (deepest level) containing its size; None if some size
    fits no segment. The z column is left as it is.

    Book costs are convex and proceeds concave along a ladder, so at equal order sizes this
    point costs no more (receives no less) than the LP's mix of segments: with ``buy_scale``
    1 and every row satisfied it is an optimal MILP solution.
    """
    y = x.copy()
    for s in sides:
        size = float(sum(x[c] for c in s.q)) * (buy_scale if s.buy else 1.0)
        y[s.d] = 0.0
        y[s.q] = 0.0
        if size <= EPS:
            continue
        for d, q, lo, hi in zip(s.d, s.q, s.lo, s.hi, strict=True):
            if lo - EPS <= size <= hi + EPS:
                y[d] = 1.0
                y[q] = min(max(size, lo), hi)
                break
        else:
            return None
    return y


def _with_best_z(m: _Model, y: np.ndarray, z: int, worlds: range) -> np.ndarray:
    """``y`` with z set to the worst-case payout of its holdings (the tightest world row)."""
    y = y.copy()
    y[z] = 0.0
    y[z] = float(np.min(np.array(m.rhi[worlds.start:worlds.stop]) - m.block(worlds) @ y))
    return y


def _scaled_incumbent(m: _Model, x: np.ndarray, sides: Sequence[_Side], z: int, worlds: range) -> np.ndarray | None:
    """A feasible point near the LP solution: its order sizes with every BUY scaled down by
    the smallest step (then bisected) that makes the rounded point feasible. The LP's mix of
    segments understates the spend at limit prices, so the rounded point typically breaks the
    budget or limit-safety row by a few percent; scaling the buys restores them."""

    def point(scale: float) -> np.ndarray | None:
        y = _round_relaxed(x, sides, scale)
        if y is None:
            return None
        y = _with_best_z(m, y, z, worlds)
        return y if m.satisfied_by(y) else None

    bad = 1.0
    for cut in _SCALE_CUTS:
        best = point(1.0 - cut)
        if best is not None:
            good = 1.0 - cut
            for _ in range(_SCALE_BISECTIONS):
                mid = (good + bad) / 2
                y = point(mid)
                if y is None:
                    bad = mid
                else:
                    best, good = y, mid
            return best
        bad = 1.0 - cut
    return None


def _solve(m: _Model, sides: Sequence[_Side], z: int, worlds: range, time_limit_s: float
           ) -> tuple[np.ndarray | None, str]:
    """(solution, status) of the MILP; the solution is None when no feasible point was found.

    1. The LP relaxation: when it is infeasible so is the MILP - the common "no arbitrage"
       case is settled by one LP.
    2. Its order sizes, each on the shallowest segment containing it (:func:`_round_relaxed`):
       when that point is feasible it is optimal.
    3. Otherwise :func:`_scaled_incumbent` gives a feasible point, accepted when it is within
       HiGHS' default optimality gap of the LP bound.
    4. Otherwise HiGHS branches and bounds within the remaining time; the better of its answer
       and the incumbent wins (status "time_limit" / "heuristic": best found, not proven).
    """
    start = time.monotonic()
    t0 = time.perf_counter()
    lp = m.milp(time_limit_s, relax=True)
    stats = SOLVE_STATS
    stats[0] += 1
    stats[1] += time.perf_counter() - t0
    if lp.x is None:
        return None, "infeasible" if lp.status == 2 else f"status_{lp.status}"
    incumbent = None
    if lp.status == 0:
        y = _round_relaxed(lp.x, sides)
        if y is not None:
            y = _with_best_z(m, y, z, worlds)
            if m.satisfied_by(y):
                if m.objective(y) <= lp.fun + 1e-9 * (1.0 + abs(lp.fun)):
                    return y, "optimal"
                incumbent = y  # (only a non-monotone fee-adjusted ladder gets here)
        if incumbent is None:
            incumbent = _scaled_incumbent(m, lp.x, sides, z, worlds)
        if incumbent is not None:
            obj = m.objective(incumbent)
            if obj - lp.fun <= _MIP_REL_GAP * abs(obj) + 1e-9:
                return incumbent, "optimal"
    t0 = time.perf_counter()
    res = m.milp(time_limit_s - (time.monotonic() - start))
    stats[2] += 1
    stats[3] += time.perf_counter() - t0
    if res.x is not None and (incumbent is None or m.objective(res.x) <= m.objective(incumbent)):
        return res.x, {0: "optimal", 1: "time_limit"}.get(res.status, f"status_{res.status}")
    if incumbent is not None:
        return incumbent, "heuristic"
    return None, "infeasible" if res.status == 2 else f"status_{res.status}"


def _add_world_rows(m: _Model, z: int, sides: Sequence[_Side], pay: np.ndarray, hold: np.ndarray) -> range:
    """z <= payout of the final holdings in every world, one row per distinct payoff row
    (built with numpy: relationships can have thousands of worlds)."""
    rows, first = np.unique(pay, axis=0, return_index=True)  # (U, T)
    n_u = rows.shape[0]
    ri, ci, v = [np.arange(n_u)], [np.full(n_u, z)], [np.ones(n_u)]
    for s in sides:
        col = rows[:, s.ti]
        nz = np.nonzero(col)[0]
        k = len(s.q)
        ri.append(np.repeat(nz, k))
        ci.append(np.tile(np.array(s.q, dtype=np.int64), nz.size))
        v.append(np.repeat(col[nz] * (-1.0 if s.buy else 1.0), k))
    return m.rows(
        np.concatenate(ri), np.concatenate(ci), np.concatenate(v),
        np.full(n_u, -math.inf), pay[first] @ hold,
    )


def _add_dominance_rows(m: _Model, sides: Sequence[_Side], pay: np.ndarray, min_improvement: float) -> range:
    """In every distinct world, the plan's value at limit prices minus that of the current
    holdings is at least ``min_improvement``: per order, (sell: limit value - payoff; buy:
    payoff - limit value) per share, summed, one row per distinct payoff row."""
    rows = np.unique(pay, axis=0)  # (U, T)
    n_u = rows.shape[0]
    ri, ci, v = [], [], []
    for s in sides:
        sign = 1.0 if s.buy else -1.0
        coef = sign * (rows[:, s.ti][:, None] - np.array(s.limit_unit, dtype=float)[None, :])  # (U, K)
        k = len(s.q)
        ri.append(np.repeat(np.arange(n_u), k))
        ci.append(np.tile(np.array(s.q, dtype=np.int64), n_u))
        v.append(coef.reshape(-1))
    return m.rows(np.concatenate(ri), np.concatenate(ci), np.concatenate(v),
                  np.full(n_u, float(min_improvement)), np.full(n_u, math.inf))


def _dominance_shortfall(plan: Plan, pay: np.ndarray, hold: np.ndarray, min_improvement: float) -> float:
    """How far the plan (every leg at its limit price) falls short of beating the holdings by
    ``min_improvement`` in its worst world for that (<= 0: it beats them in every world)."""
    gain = plan.payout_by_world + plan.proceeds_at_limits - plan.cost_at_limits - pay @ hold
    return float(min_improvement - gain.min()) if gain.size else 0.0


def _exclusive_pairs(tokens: Sequence[TokenInput]) -> list[tuple[int, int]]:
    """(seller, buyer) token index pairs that must not trade in one plan.

    * selling one outcome of a market and buying the other outcome of the same market (alias)
      would take the same resting orders twice: a YES bid at p IS the NO ask at 1-p
      (research R1-4), so the second order would find that liquidity gone;
    * selling and buying the same token only pays the spread twice on a consistent book (and
      "earns" it on a crossed, stale one).
    """
    pairs: list[tuple[int, int]] = []
    for i, a in enumerate(tokens):
        for j, b in enumerate(tokens):
            if i == j or (a.alias == b.alias and a.outcome is not b.outcome):
                pairs.append((i, j))
    return pairs


# ------------------------------------------------------------------------------- optimisation


def optimize(
    space: StateSpace,
    tokens: Sequence[TokenInput],
    holdings: Mapping[str, float] | None = None,
    budget: float = 0.0,
    allow_buys: bool = True,
    allow_sells: bool = False,
    time_limit_s: float = 0.2,
    min_improvement: float = 1e-6,
    *,
    min_roi: float = 0.0,
    min_edge: float = 0.0,
    dominate: bool = False,
) -> Plan | None:
    """Return the plan maximising worst-case final value, or None if nothing improves the
    baseline by at least ``min_improvement`` USDC.

    The returned plan meets ``min_improvement`` both at the walked book prices
    (``improvement``) and with every leg filled entirely at its limit price
    (``worst_case_value_at_limits - baseline_value``); its buys cost at most ``budget`` even
    at their limit prices. It never sells one outcome of a market while buying the other.

    ``min_roi`` / ``min_edge`` (entry only: no holdings, no sells) additionally require
    ``worst_case_payout >= (1 + min_roi) * cost`` and ``(1 - min_edge) * worst_case_payout >=
    cost``, so the solver returns the most profitable plan that passes those ratio gates
    rather than a larger one diluted by thin-edge depth.

    ``dominate`` additionally requires the plan, every leg filled at its limit price, to beat the
    current holdings by ``min_improvement`` in EVERY world, not only in the worst one: for an
    exit while a member's resolution may already have ruled worlds out unseen, any world may be
    the real one.
    """
    holdings = dict(holdings or {})
    if len({t.token_id for t in tokens}) != len(tokens):
        raise ValueError("duplicate token ids in solver input")
    pay = _payoff_matrix(space, tokens)  # (W, T)
    n_w, n_t = pay.shape
    hold = np.array([max(0.0, holdings.get(t.token_id, 0.0)) for t in tokens], dtype=float)
    baseline = float((pay @ hold).min()) if n_t else 0.0
    ratios = min_roi > 0 or min_edge > 0
    if ratios and (allow_sells or bool((hold > EPS).any())):
        raise ValueError("min_roi / min_edge apply to entry plans only (no holdings, no sells)")
    if not (math.isfinite(min_roi) and math.isfinite(min_edge) and min_edge < 1):
        raise ValueError(f"invalid ratio constraints min_roi={min_roi!r} min_edge={min_edge!r}")

    m = _Model()
    sides: list[_Side] = []
    for ti, tok in enumerate(tokens):
        if allow_buys and budget > EPS:
            cap = math.inf if tok.max_buy_shares is None else float(tok.max_buy_shares)
            side = _add_side(m, ti, tok, buy=True, max_shares=cap, budget=budget)
            if side is not None:
                sides.append(side)
        if allow_sells and hold[ti] > EPS:
            side = _add_side(m, ti, tok, buy=False, max_shares=float(hold[ti]), budget=math.inf)
            if side is not None:
                sides.append(side)
    if not sides:
        return None
    buys = [s for s in sides if s.buy]
    sells = [s for s in sides if not s.buy]
    z = m.var(-math.inf, math.inf, -1.0)

    worlds = _add_world_rows(m, z, sides, pay, hold)
    if buys:  # the budget holds even if every buy fills at its limit price
        m.row([t for s in buys for t in s.value_at_limit()], hi=budget)
    # the improvement holds even if every leg fills at its limit price
    limit_row = m.row(
        [(z, 1.0)] + [t for s in sells for t in s.value_at_limit()] + [t for s in buys for t in s.value_at_limit(-1.0)],
        lo=baseline + min_improvement,
    )
    dominance = _add_dominance_rows(m, sides, pay, min_improvement) if dominate else None
    by_index = {(s.ti, s.buy): s for s in sides}
    for seller, buyer in _exclusive_pairs(tokens):
        s_side, b_side = by_index.get((seller, False)), by_index.get((buyer, True))
        if s_side is not None and b_side is not None:
            m.row(s_side.trades() + b_side.trades(), hi=1.0)
    if ratios:  # (a margin above HiGHS' feasibility tolerance: the gates re-check these ratios)
        cost_terms = [t for s in buys for t in s.book_value()]
        if min_roi > 0:
            m.row([(z, 1.0)] + [(c, -(1.0 + min_roi) * v) for c, v in cost_terms], lo=_RATIO_MARGIN)
        if min_edge > 0:
            m.row([(z, 1.0 - min_edge)] + [(c, -v) for c, v in cost_terms], lo=_RATIO_MARGIN)

    threshold = baseline + min_improvement
    for attempt in range(_ROUNDING_RETRIES + 1):
        if attempt:
            SOLVE_STATS[4] += 1
        x, status = _solve(m, sides, z, worlds, time_limit_s)
        if x is None:
            return None
        plan = _extract_plan(x, tokens, sides, pay, hold, baseline, status)
        if plan is None or plan.improvement < min_improvement:
            return None
        if plan.cost_at_limits > budget + _BUDGET_TOL and plan.buys:
            return None  # cannot happen (rounding only shrinks orders); fail closed regardless
        shortfall = threshold - plan.worst_case_value_at_limits
        behind = 0.0 if dominance is None else _dominance_shortfall(plan, pay, hold, min_improvement)
        if shortfall <= 0 and behind <= 0:
            return plan
        # rounding cost a hair of safety margin: tighten
        if shortfall > 0:
            m.rlo[limit_row] += shortfall + 1e-9
        if behind > 0 and dominance is not None:
            for r in dominance:
                m.rlo[r] += behind + 1e-9
    return None


def _extract_plan(
    x: np.ndarray,
    tokens: Sequence[TokenInput],
    sides: Sequence[_Side],
    pay: np.ndarray,
    hold: np.ndarray,
    baseline: float,
    status: str,
) -> Plan | None:
    """Round the MILP solution down to the size step and re-price it by walking the ladders."""
    legs: list[TradeLeg] = []
    final = hold.copy()
    total_cost = 0.0
    total_proceeds = 0.0
    for side in sorted(sides, key=lambda s: (s.ti, not s.buy)):  # per token: BUY then SELL
        tok = tokens[side.ti]
        # + _SOLVER_NOISE: a size the MILP put exactly on a step must not floor to the step below
        qty = _floor_step(float(sum(x[c] for c in side.q)) + _SOLVER_NOISE, tok.size_step)
        if not side.buy:
            qty = min(qty, _floor_step(float(hold[side.ti]), tok.size_step))
        if qty <= 0 or qty + EPS < tok.min_order_size:
            continue
        value, limit, taken = walk_ladder(side.levels, qty)
        worst_value = qty * side.level_limit_units[len(taken) - 1]
        if side.buy:
            if sum(lv.price * lv.size for lv in taken) + 1e-9 < tok.min_buy_notional:
                return None  # rounding pushed a leg under the minimum notional: refuse the plan
            legs.append(TradeLeg(tok, "BUY", qty, value, limit, taken, worst_value))
            total_cost += value
            final[side.ti] += qty
        else:
            legs.append(TradeLeg(tok, "SELL", qty, value, limit, taken, worst_value))
            total_proceeds += value
            final[side.ti] -= qty
    if not legs:
        return None
    n_w, n_t = pay.shape
    payout = pay @ final if n_t else np.zeros(n_w)
    worst = float(payout.min())
    value = worst + total_proceeds - total_cost
    return Plan(
        legs=legs,
        cost=total_cost,
        proceeds=total_proceeds,
        final_holdings={t.token_id: float(final[i]) for i, t in enumerate(tokens) if final[i] > EPS},
        worst_case_payout=worst,
        best_case_payout=float(payout.max()),
        worst_case_value=value,
        baseline_value=baseline,
        improvement=value - baseline,
        payout_by_world=payout,
        solver_status=status,
    )


def find_entry(
    space: StateSpace,
    tokens: Sequence[TokenInput],
    budget: float,
    time_limit_s: float = 0.2,
    min_profit: float = 1e-6,
    *,
    min_roi: float = 0.0,
    min_edge: float = 0.0,
) -> Plan | None:
    """Best arbitrage basket from scratch: maximise guaranteed payout minus cost, subject to
    a guaranteed profit of at least ``min_profit`` even if every leg fills at its limit price
    (and to the optional ``min_roi`` / ``min_edge`` ratio gates, see :func:`optimize`)."""
    return optimize(space, tokens, None, budget, allow_buys=True, allow_sells=False,
                    time_limit_s=time_limit_s, min_improvement=min_profit,
                    min_roi=min_roi, min_edge=min_edge)


def void_stress(space: StateSpace, tokens: Sequence[TokenInput], holdings: Mapping[str, float]) -> float:
    """Worst payout if any single market resolves 50-50 (both its tokens pay 0.5) while the
    others follow a feasible world. A heuristic stress metric, not a guarantee."""
    pay = _payoff_matrix(space, tokens)
    h = np.array([holdings.get(t.token_id, 0.0) for t in tokens], dtype=float)
    worst = float((pay @ h).min()) if len(tokens) else 0.0
    for alias in {t.alias for t in tokens}:
        p = pay.copy()
        for i, t in enumerate(tokens):
            if t.alias == alias:
                p[:, i] = 0.5
        worst = min(worst, float((p @ h).min()))
    return worst
