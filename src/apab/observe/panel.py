"""The core panel: a probability sample of relationships that is followed without interruption.

Rates ("x% of relationships of type T show an opportunity per week") can only be estimated without
bias from a set chosen at random with KNOWN probabilities. The panel is a stratified Poisson
sample with a deterministic hash:

* stratum = shape (``partition`` / ``ladder`` / ``pair`` / ``other``) x provenance group
  (``code``, ``code+llm``, ``llm_4of4``, ``llm_2-3of4``, ``llm_1of4``, ``import:<name>``,
  ``unknown``; run 2 adds ``llm_wide_only``: found only by ``discovery.wide_models``) x liquidity tier of the relationship's LEAST liquid event (``<1k``, ``1k-10k``,
  ``10k+``), e.g. ``"pair|llm_4of4|10k+"``;
* ``u(r)`` = the first 52 bits of ``sha256(panel_seed + ":" + panel_key(r))`` / 2**52, exactly
  representable, uniform on [0, 1). The key is stable where relationship ids are not
  (:func:`panel_key`): a partition whose event gains a question (new id) or an LLM relationship
  re-proposed with other wording (new id) keeps its draw, and its stratum, through the key;
* r is a member iff ``u(r) < pi[stratum]`` (``observe.panel_rates``, wildcards allowed).

A key's stratum is decided the first time the KEY is seen and stored in ``observe.db``
(``obs_panel``): liquidity moves, provenance labels get refined, but the stratum - and so the
membership - of a relationship never changes after that. Membership is therefore stable across
restarts and catalog changes, a new relationship gets the same rule, raising a rate only ADDS
members (``u < p`` implies ``u < p'`` for ``p' > p``) and lowering one would drop members mid-test:
it is refused (:class:`PanelRatesLowered`) unless forced (``apab panel rates --force``). The
inclusion probability in force is stored with every decision.

Outside the panel, a :class:`TrackerPolicy` chooses what else is tracked when capacity allows;
the default :class:`StickyFillPolicy` fills by ascending cost (new tokens needed) and keeps what
it chose while it fits (no periodic re-ranking).
"""

from __future__ import annotations

import fnmatch
import hashlib
import math
import re
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Protocol

SHAPES = ("partition", "ladder", "pair", "other")
# llm_wide_only: found only by a model of discovery.wide_models (run 2's Opus pass); never with the
# setting empty, so run 1's strata are unchanged
WIDE_ONLY_GROUP = "llm_wide_only"
PROVENANCE_GROUPS = ("code", "code+llm", "llm_4of4", "llm_2-3of4", "llm_1of4", WIDE_ONLY_GROUP, "import:*",
                     "unknown")
TIERS = ("<1k", "1k-10k", "10k+")
DEFAULT_KEY = "default"  # observe.panel_rates key used for strata no other key matches
U_BITS = 52
DEFAULT_SEED = "apab-panel-v1"

_LLM_VOTES = re.compile(r"^llm[_:\-]?(\d+)[_\- ]?of[_\- ]?(\d+)$")


# ------------------------------------------------------------------------------- strata


def shape_of(kind: Any, source: str, verification: Any, n_markets: int) -> str:
    """``partition`` (negRisk partitions), ``ladder`` (code ladders / ladder templates),
    ``pair`` (two member markets), ``other``."""
    if str(kind) == "negrisk_partition":
        return "partition"
    src = (source or "").lower()
    ver = verification if isinstance(verification, Mapping) else {}
    if src.startswith("code:ladder") or ver.get("ladder") or str(ver.get("template_kind", "")).startswith("ladder"):
        return "ladder"
    return "pair" if n_markets == 2 else "other"


def provenance_group(label: Any) -> str:
    """Group a provenance label (``Database.provenance_summary()``'s ``label``, or one derived
    from ``relationships.source``) into the panel's provenance groups. ``llm_k_of_n``: all runs
    -> ``llm_4of4``, one -> ``llm_1of4``, otherwise ``llm_2-3of4`` (named after the four-run
    protocol; other run counts are grouped by the same rule). ``llm_wide_only`` stays itself."""
    if not isinstance(label, str) or not label.strip():
        return "unknown"
    lab = label.strip()
    low = lab.lower()
    if low in ("code", "code+llm", "llm_4of4", "llm_2-3of4", "llm_1of4", WIDE_ONLY_GROUP, "unknown"):
        return low
    if low.startswith("import:") and len(lab) > len("import:"):
        return "import:" + lab[len("import:"):]
    m = _LLM_VOTES.match(low)
    if m:
        k, n = int(m.group(1)), int(m.group(2))
        if n <= 0 or k <= 0:
            return "unknown"
        if k >= n:
            return "llm_4of4"
        return "llm_1of4" if k == 1 else "llm_2-3of4"
    return "unknown"


def provenance_from_source(source: str) -> str:
    """The fallback label from ``relationships.source`` (the first finder only): code finders
    -> ``code``, ``import:<name>`` kept; an LLM source alone does not say how many runs
    proposed it -> ``unknown``."""
    src = (source or "").strip()
    if src.startswith(("code:", "auto:")):
        return "code"
    if src.startswith("import:"):
        return src
    return "unknown"


def summary_label(summary: Mapping[str, Any] | None, rid: str, source: str) -> str:
    """The provenance group of ``rid``: from ``Database.provenance_summary()`` when it has the
    relationship, else from its source. An imported relationship (``imports`` not empty) stays in
    its ``import:<name>`` group when a code source or a proposer finds it again: the label would
    become ``code+llm`` / ``llm_k_of_n``, and the import set must stay sampled as one group."""
    if summary:
        entry = summary.get(rid)
        imports = entry.get("imports") if isinstance(entry, Mapping) else None
        if isinstance(imports, list | tuple) and imports and isinstance(imports[0], str):
            return provenance_group(imports[0])
        label = entry.get("label") if isinstance(entry, Mapping) else entry
        if isinstance(label, str) and label:
            return provenance_group(label)
    return provenance_group(provenance_from_source(source))


def liquidity_tier(liquidity: float | None) -> str:
    v = liquidity if isinstance(liquidity, int | float) and math.isfinite(liquidity) else 0.0
    if v < 1_000:
        return "<1k"
    return "1k-10k" if v < 10_000 else "10k+"


def stratum_key(shape: str, provenance: str, tier: str) -> str:
    return f"{shape}|{provenance}|{tier}"


def panel_key(kind: Any, event_id: str | None, condition_ids: Iterable[str]) -> str:
    """The key the panel draw is hashed on: ``event:<event id>`` for a negRisk partition (one per
    event, whatever its member set), else ``<kind>:<sorted member condition ids>`` (re-wordings
    and re-splits of one market set share a draw; each relationship still has probability pi)."""
    if str(kind) == "negrisk_partition" and event_id:
        return f"event:{event_id}"
    return f"{kind}:" + ",".join(sorted(set(condition_ids)))


def panel_u(seed: str, key: str) -> float:
    """u in [0, 1) of a panel key: an exact multiple of 2**-52 (so ``u < pi`` has no rounding)."""
    digest = hashlib.sha256(f"{seed}:{key}".encode()).hexdigest()
    return int(digest[:13], 16) / float(1 << U_BITS)


# ------------------------------------------------------------------------------- rates


def check_rate_key(key: str) -> str:
    """A valid ``observe.panel_rates`` key (raises ValueError otherwise)."""
    if key == DEFAULT_KEY:
        return key
    parts = key.split("|")
    if not key or len(parts) > 3 or any(not p for p in parts):
        raise ValueError(f"observe.panel_rates key {key!r}: expected 'shape|provenance|tier' (each part a value or a "
                         f"glob such as '*'), or '{DEFAULT_KEY}'")
    return key


class PanelRates:
    """``observe.panel_rates`` resolved per stratum: an exact key first, then the first
    matching pattern IN CONFIG ORDER (globs per part, ``pair|*|*``, ``*|import:*|*``; missing
    trailing parts are ``*``), then ``default``, else 0 (no member)."""

    def __init__(self, rates: Mapping[str, float]):
        self.exact: dict[str, float] = {}
        self.patterns: list[tuple[str, tuple[str, ...], float]] = []
        self.default = 0.0
        for key, value in rates.items():
            pi = float(value)
            if not (math.isfinite(pi) and 0.0 <= pi <= 1.0):
                raise ValueError(f"observe.panel_rates[{key!r}] = {value!r}: a probability in [0, 1] is expected")
            check_rate_key(key)
            if key == DEFAULT_KEY:
                self.default = pi
                continue
            parts = tuple(key.split("|")) + ("*",) * (3 - len(key.split("|")))
            if any(ch in key for ch in "*?["):
                self.patterns.append((key, parts, pi))
            else:
                self.exact["|".join(parts)] = pi

    def rate(self, stratum: str) -> float:
        if stratum in self.exact:
            return self.exact[stratum]
        parts = stratum.split("|")
        for _key, pattern, pi in self.patterns:
            if len(parts) == 3 and all(fnmatch.fnmatchcase(p, q) for p, q in zip(parts, pattern, strict=True)):
                return pi
        return self.default


class PanelRatesLowered(ValueError):
    """The configured rates would lower a stored stratum rate (or change the seed): members
    would leave the panel mid-test."""

    def __init__(self, lowered: Sequence[tuple[str, float, float]], seed_change: tuple[str, str] | None = None):
        self.lowered = list(lowered)
        self.seed_change = seed_change
        parts = [f"{s}: {old:g} -> {new:g}" for s, old, new in self.lowered[:20]]
        if len(self.lowered) > 20:
            parts.append(f"... ({len(self.lowered)} strata)")
        if seed_change is not None:
            parts.insert(0, f"panel_seed {seed_change[0]!r} -> {seed_change[1]!r}")
        super().__init__("observe.panel_rates would drop panel members recorded in observe.db (" + "; ".join(parts)
                         + "). Lower rates only between tests: run `apab panel rates --force` to accept the change.")


@dataclass(frozen=True, slots=True)
class Decision:
    """A relationship's panel stratum and draw, fixed when its key was first seen."""

    stratum: str
    u: float
    first_ms: int
    key: str = ""  # panel_key (empty: decided before keys, hashed on the id)


@dataclass
class PanelState:
    """What the panel keeps across reloads (and, through ``observe.db``, across sessions)."""

    seed: str = DEFAULT_SEED
    rates: dict[str, float] = field(default_factory=dict)  # stratum -> pi in force
    decisions: dict[str, Decision] = field(default_factory=dict)
    config: PanelRates | None = None
    chosen: set[str] = field(default_factory=set)  # the extended set chosen last (sticky, this session)
    unsaved_rates: set[str] = field(default_factory=set)
    unsaved_decisions: set[str] = field(default_factory=set)
    by_key: dict[str, Decision] = field(default_factory=dict)  # panel key -> its first decision

    @classmethod
    def from_stored(cls, stored: Mapping[str, Any] | None, *, seed: str) -> PanelState:
        """From :meth:`ObservationStore.load_panel` (``{"seed", "rates", "decisions"}``)."""
        st = cls(seed=seed)
        if not stored:
            return st
        st.seed = str(stored.get("seed") or seed)
        st.rates = {str(k): float(v) for k, v in (stored.get("rates") or {}).items()}
        for rid, d in (stored.get("decisions") or {}).items():
            stratum, u, first_ms = d[0], d[1], d[2]
            key = str(d[3] or "") if len(d) > 3 else ""
            dec = st.decisions[str(rid)] = Decision(str(stratum), float(u), int(first_ms or 0), key)
            if key:
                old = st.by_key.get(key)
                if old is None or dec.first_ms < old.first_ms:
                    st.by_key[key] = dec
        return st

    def rate_changes(self, config: PanelRates) -> tuple[list[tuple[str, float, float]], list[tuple[str, float, float]]]:
        """(lowered, raised) strata: (stratum, stored pi, configured pi)."""
        lowered, raised = [], []
        for s, old in sorted(self.rates.items()):
            new = config.rate(s)
            if new < old:
                lowered.append((s, old, new))
            elif new > old:
                raised.append((s, old, new))
        return lowered, raised

    def apply_config(self, config: PanelRates, seed: str, *, force: bool = False) -> list[tuple[str, float, float]]:
        """Take the configured rates: raises :class:`PanelRatesLowered` when a stored rate would
        go down or the seed would change (with stored decisions) unless ``force``. Returns the
        changes applied (stratum, old, new)."""
        lowered, raised = self.rate_changes(config)
        seed_change = (self.seed, seed) if seed != self.seed and (self.decisions or self.rates) else None
        if (lowered or seed_change) and not force:
            raise PanelRatesLowered(lowered, seed_change)
        if seed != self.seed:
            self.seed = seed
            self.decisions = {rid: Decision(d.stratum, panel_u(seed, d.key or rid), d.first_ms, d.key)
                              for rid, d in self.decisions.items()}
            self.by_key = {k: Decision(d.stratum, panel_u(seed, k), d.first_ms, k) for k, d in self.by_key.items()}
            self.unsaved_decisions |= set(self.decisions)
        changed = lowered + raised
        for s, _old, new in changed:
            self.rates[s] = new
            self.unsaved_rates.add(s)
        self.config = config
        return changed

    def pi(self, stratum: str) -> float:
        """The rate in force for ``stratum`` (a stratum seen for the first time takes the
        configured one, stored from now on)."""
        pi = self.rates.get(stratum)
        if pi is None:
            pi = self.config.rate(stratum) if self.config is not None else 0.0
            self.rates[stratum] = pi
            self.unsaved_rates.add(stratum)
        return pi

    def decide(self, rid: str, stratum: Callable[[], str], now_ms: int, key: str | None = None) -> Decision:
        """The stored decision of ``rid``; else the one of its panel ``key`` (a successor id
        inherits stratum and draw); else a new one (``stratum()`` computes it). Without a key
        the id is the key."""
        d = self.decisions.get(rid)
        if d is None:
            k = key or rid
            first = self.by_key.get(k)
            if first is not None:
                d = Decision(first.stratum, first.u, first.first_ms, k)
            else:
                d = self.by_key[k] = Decision(stratum(), panel_u(self.seed, k), int(now_ms), k)
            self.decisions[rid] = d
            self.unsaved_decisions.add(rid)
        return d

    def member(self, rid: str) -> bool:
        d = self.decisions.get(rid)
        return d is not None and d.u < self.pi(d.stratum)

    def take_unsaved(self) -> tuple[dict[str, float], dict[str, Decision]]:
        """The rates and decisions not stored yet (and forget that they are unsaved)."""
        rates = {s: self.rates[s] for s in self.unsaved_rates if s in self.rates}
        decisions = {r: self.decisions[r] for r in self.unsaved_decisions if r in self.decisions}
        self.unsaved_rates, self.unsaved_decisions = set(), set()
        return rates, decisions


# ------------------------------------------------------------------------------- tracker policy


@dataclass(frozen=True, slots=True)
class Candidate:
    """A relationship outside the panel that could be tracked."""

    relationship_id: str
    tokens: frozenset[str]  # the books it needs
    u: float = 0.0  # its hash (a restart-stable tie-break)


@dataclass
class TrackerState:
    """What a policy may use besides the candidates."""

    chosen: set[str] = field(default_factory=set)  # chosen by the previous call
    base_tokens: frozenset[str] = frozenset()  # subscribed anyway (the panel): cost nothing
    latest_gap: Callable[[str], Any] | None = None  # Observer.latest_gap when it exists (later controllers)


class TrackerPolicy(Protocol):
    def choose(self, candidates: Sequence[Candidate], capacity_tokens: int, state: TrackerState) -> set[str]: ...


class StickyFillPolicy:
    """Fill by ascending cost (tokens not subscribed yet) until ``capacity_tokens`` extra tokens
    are used; what the previous call chose is kept first, while it fits, so the extended set
    changes only when the candidates or the panel do."""

    def choose(self, candidates: Sequence[Candidate], capacity_tokens: int, state: TrackerState) -> set[str]:
        base = state.base_tokens
        used: set[str] = set()
        spent = 0
        chosen: set[str] = set()

        def static_cost(c: Candidate) -> int:
            return sum(1 for t in c.tokens if t not in base)

        order = sorted(candidates, key=lambda c: (c.relationship_id not in state.chosen, static_cost(c), c.u,
                                                  c.relationship_id))
        for c in order:
            new = [t for t in c.tokens if t not in base and t not in used]
            if spent + len(new) > capacity_tokens:
                continue
            spent += len(new)
            used.update(new)
            chosen.add(c.relationship_id)
        return chosen


# ------------------------------------------------------------------------------- plan


@dataclass
class FrameRow:
    """One candidate relationship for :func:`plan_rates`."""

    relationship_id: str
    stratum: str
    markets: frozenset[str]  # tradeable member condition ids
    tokens: frozenset[str]
    key: str = ""  # panel_key (empty: the id)


def panel_tokens(frame: Sequence[FrameRow], rates: Mapping[str, float], seed: str,
                 u: Mapping[str, float] | None = None) -> tuple[set[str], dict[str, int]]:
    """The tokens of the panel these rates give on ``frame`` (shared tokens counted once), and
    the members per stratum."""
    tokens: set[str] = set()
    members: dict[str, int] = {}
    for row in frame:
        uu = u[row.relationship_id] if u is not None else panel_u(seed, row.key or row.relationship_id)
        if uu < rates.get(row.stratum, 0.0):
            tokens |= row.tokens
            members[row.stratum] = members.get(row.stratum, 0) + 1
    return tokens, members


def equal_precision_rates(sizes: Mapping[str, int], n: float) -> dict[str, float]:
    """``n`` expected members per stratum (a census where the stratum has fewer)."""
    return {s: (min(1.0, n / size) if size > 0 else 0.0) for s, size in sizes.items()}


def _round_down(pi: float) -> float:
    if pi >= 1.0:
        return 1.0
    return math.floor(pi * 1e4) / 1e4


def plan_rates(frame: Sequence[FrameRow], budget_tokens: int, seed: str, *, simulations: int = 8) -> dict[str, Any]:
    """Rates that fit ``budget_tokens`` with equal precision per stratum (the same expected
    number of members in each stratum, so small strata get higher rates). The panel's tokens
    are computed with the real hash on this catalog (bisection on the per-stratum size, rates
    rounded down to 4 decimals), and their expectation over ``simulations`` other seeds."""
    sizes: dict[str, int] = {}
    for row in frame:
        sizes[row.stratum] = sizes.get(row.stratum, 0) + 1
    u = {row.relationship_id: panel_u(seed, row.key or row.relationship_id) for row in frame}

    def fits(n: float) -> bool:
        rates = {s: _round_down(p) for s, p in equal_precision_rates(sizes, n).items()}
        return len(panel_tokens(frame, rates, seed, u)[0]) <= budget_tokens

    lo, hi = 0.0, float(max(sizes.values(), default=0))
    if hi > 0 and fits(hi):
        lo = hi
    else:
        for _ in range(60):
            mid = (lo + hi) / 2
            if fits(mid):
                lo = mid
            else:
                hi = mid
            if hi - lo < 1e-3:
                break
    rates = {s: _round_down(p) for s, p in equal_precision_rates(sizes, lo).items()}
    tokens, members = panel_tokens(frame, rates, seed, u)
    sims = []
    for i in range(max(0, simulations)):
        other = f"{seed}#sim{i}"
        sims.append(len(panel_tokens(frame, rates, other)[0]))
    strata: list[dict[str, Any]] = []
    for s in sorted(sizes):
        rows = [r for r in frame if r.stratum == s]
        mem = [r for r in rows if u[r.relationship_id] < rates[s]]
        strata.append({
            "stratum": s, "relationships": len(rows),
            "markets": len(set().union(*(r.markets for r in rows))) if rows else 0,
            "tokens": len(set().union(*(r.tokens for r in rows))) if rows else 0,
            "pi": rates[s], "expected_members": rates[s] * len(rows), "members": len(mem),
            "member_tokens": len(set().union(*(r.tokens for r in mem))) if mem else 0,
        })
    return {"seed": seed, "budget_tokens": int(budget_tokens), "per_stratum_members": lo,
            "relationships": len(frame), "panel_members": sum(members.values()), "panel_tokens": len(tokens),
            "expected_panel_tokens": (sum(sims) / len(sims)) if sims else float(len(tokens)),
            "strata": strata, "rates": rates}


def rates_toml(rates: Mapping[str, float]) -> str:
    """``observe.panel_rates`` as one TOML line (inline table)."""
    body = ", ".join(f'"{k}" = {v:g}' for k, v in sorted(rates.items()))
    return f"panel_rates = {{ {body} }}"
