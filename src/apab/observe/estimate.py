"""Estimators of the observation test: pure functions on plain rows (``apab study estimates``).

Every formula is defined in ``docs/observe_estimators.md`` (section numbers below refer to it);
this module only implements them. Nothing here reads a file: :mod:`apab.observe.estimate_report`
reads observe.db and the catalog read-only and assembles the report, so tests can feed synthetic
rows. The simulation test (``tests/test_observe_estimate_sim.py``) is the proof that the estimators
are unbiased and that their intervals cover.

Design (section 1): the panel is a stratified Poisson sample whose stratum rates are step functions
of time (only raised); a relationship is a member at ``t`` iff ``u < pi_h(t)`` and contributes with
weight ``1 / pi_h(t)``. Variances (section 2): a delete-a-group jackknife over clusters of
relationships that share a market or an event (at most 200 groups).
"""

from __future__ import annotations

import bisect
import functools
import hashlib
import math
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

import numpy as np

DAY_MS = 86_400_000
DOMAINS = ("kind", "shape", "provenance", "liquidity", "volume", "tag")
UNKNOWN = "unknown"
MAX_GROUPS = 200
MAX_GRID = 3000  # Kaplan-Meier time grid (section 5.3)
ONSET_TOLERANCE_MS = 2000  # coverage times have the tracker's tick resolution (about 1 s)
EVENT_CLOSES = frozenset({"gone"})  # the opportunity went away (seen)
MARKET_CLOSES = frozenset({"excluded"})  # a basket market stopped trading: censoring, counted apart
DELAYS = ((100, "p_100ms"), (1000, "p_1s"), (10_000, "p_10s"))
_LIQ = ((1e3, "<1k"), (1e4, "1k-10k"), (1e5, "10k-100k"), (1e6, "100k-1M"), (math.inf, "1M+"))


# ------------------------------------------------------------------------------- small helpers


def bucket_usd(value: Any) -> str:
    """Liquidity / volume bucket (``analysis.LIQUIDITY_BUCKETS``)."""
    if not isinstance(value, int | float) or not math.isfinite(value):
        return UNKNOWN
    for limit, label in _LIQ:
        if value < limit:
            return label
    return _LIQ[-1][1]


@functools.lru_cache(maxsize=512)
def t975(df: int) -> float:
    """The 97.5% quantile of Student's t with ``df`` degrees of freedom."""
    from scipy.stats import t  # noqa: PLC0415  (scipy is slow to import; only when an interval is made)

    return float(t.ppf(0.975, max(1, int(df))))


def wilson(p: float, n: float, z: float = 1.959964) -> tuple[float, float] | None:
    """Wilson score interval for a share ``p`` from an (effective) sample size ``n``."""
    if not n or n <= 0:
        return None
    den = 1 + z * z / n
    mid = (p + z * z / (2 * n)) / den
    half = z * math.sqrt(max(0.0, p * (1 - p) / n + z * z / (4 * n * n))) / den
    return max(0.0, mid - half), min(1.0, mid + half)


def weighted_quantiles(values: Sequence[float], weights: Sequence[float], qs: Sequence[float]) -> list[float | None]:
    """The smallest value whose weighted cumulative share reaches each level."""
    if not len(values):
        return [None] * len(qs)
    v = np.asarray(values, float)
    w = np.asarray(weights, float)
    order = np.argsort(v, kind="stable")
    v, w = v[order], w[order]
    cum = np.cumsum(w) / w.sum()
    out: list[float | None] = []
    for q in qs:
        i = int(np.searchsorted(cum, q - 1e-12, side="left"))
        out.append(float(v[min(i, len(v) - 1)]))
    return out


class _UnionFind:
    def __init__(self) -> None:
        self.parent: dict[Any, Any] = {}

    def find(self, x: Any) -> Any:
        p = self.parent
        p.setdefault(x, x)
        root = x
        while p[root] != root:
            root = p[root]
        while p[x] != root:
            p[x], x = root, p[x]
        return root

    def union(self, a: Any, b: Any) -> None:
        ra, rb = self.find(a), self.find(b)
        if ra != rb:
            if str(rb) < str(ra):
                ra, rb = rb, ra
            self.parent[rb] = ra


def clusters_of(rid_markets: Mapping[str, Iterable[str]], market_events: Mapping[str, str] | None = None,
                rids: Iterable[str] = ()) -> dict[str, str]:
    """Relationship -> cluster id (section 2): connected components of relationships sharing a
    member market or, when ``market_events`` says, an event. The id is the smallest relationship
    id of the component. ``rids``: relationships to include even without known markets (each its
    own cluster)."""
    uf = _UnionFind()
    events = market_events or {}
    for rid, markets in rid_markets.items():
        node = ("r", rid)
        uf.find(node)
        for m in markets:
            uf.union(node, ("m", m))
            ev = events.get(m)
            if ev:
                uf.union(node, ("e", ev))
    for rid in rids:
        uf.find(("r", rid))
    members: dict[Any, list[str]] = {}
    for node in list(uf.parent):
        if node[0] == "r":
            members.setdefault(uf.find(node), []).append(node[1])
    out: dict[str, str] = {}
    for rs in members.values():
        cid = min(rs)
        for r in rs:
            out[r] = cid
    return out


def jackknife_groups(cluster_ids: Iterable[str], max_groups: int = MAX_GROUPS) -> dict[str, int]:
    """Cluster -> jackknife group: one each when there are at most ``max_groups`` clusters, else
    ``sha256(cluster) mod max_groups`` (deterministic)."""
    ids = sorted(set(cluster_ids))
    if len(ids) <= max_groups:
        return {c: i for i, c in enumerate(ids)}
    return {c: int(hashlib.sha256(c.encode()).hexdigest()[:15], 16) % max_groups for c in ids}


# ------------------------------------------------------------------------------- design


class Design:
    """The panel (section 1): each relationship's stratum and draw, and each stratum's rate as a
    step function of time. ``history`` rows: ``{stratum, pi, set_ms}`` (``obs_panel_rate_history``;
    seed rows - stratum None - are ignored); ``current``: ``obs_panel_rates`` (used for a stratum
    without history, as a constant)."""

    def __init__(self, panel: Iterable[Mapping[str, Any]], history: Iterable[Mapping[str, Any]] = (),
                 current: Mapping[str, float] | None = None):
        self.stratum: dict[str, str] = {}
        self.u: dict[str, float] = {}
        self.key: dict[str, str] = {}
        for p in panel:
            rid = str(p["relationship_id"])
            self.stratum[rid] = str(p["stratum"])
            self.u[rid] = float(p["u"])
            self.key[rid] = str(p.get("panel_key") or rid)
        steps: dict[str, list[tuple[int, float]]] = {}
        for h in history:
            if h.get("stratum") is None or h.get("pi") is None:
                continue
            steps.setdefault(str(h["stratum"]), []).append((int(h["set_ms"]), float(h["pi"])))
        self.rate_times: dict[str, list[int]] = {}
        self.rate_values: dict[str, list[float]] = {}
        for s, rows in steps.items():
            rows.sort()
            self.rate_times[s] = [t for t, _ in rows]
            self.rate_values[s] = [p for _, p in rows]
        for s, pi in (current or {}).items():
            if s not in self.rate_times:
                self.rate_times[s] = [-(2**62)]
                self.rate_values[s] = [float(pi)]
        self.lowered = [s for s, v in self.rate_values.items() if any(b < a for a, b in zip(v, v[1:], strict=False))]

    def pi_stratum(self, stratum: str, t: int) -> float:
        times = self.rate_times.get(stratum)
        if not times:
            return 0.0
        i = bisect.bisect_right(times, t) - 1
        return self.rate_values[stratum][max(i, 0)]

    def pi_at(self, rid: str, t: int) -> float | None:
        """The inclusion probability of ``rid`` at ``t`` when it is a member then, else None."""
        s = self.stratum.get(rid)
        if s is None:
            return None
        pi = self.pi_stratum(s, t)
        return pi if self.u[rid] < pi and pi > 0 else None

    def breakpoints(self, rid: str, t0: int, t1: int) -> list[int]:
        times = self.rate_times.get(self.stratum.get(rid, ""), [])
        return [t for t in times if t0 < t < t1]

    def ever_member(self, rid: str) -> bool:
        s = self.stratum.get(rid)
        return s is not None and any(self.u[rid] < p for p in self.rate_values.get(s, []))


class Attributes:
    """Domain values of a relationship at a time (section 3): the ``obs_universe`` row in force
    (kind, provenance, liquidity / volume fallback, event), the ``obs_rel_daily`` row of the UTC day
    (nearest earlier, else next), the shape from the panel stratum."""

    def __init__(self, design: Design, universe: Iterable[Mapping[str, Any]] = (),
                 daily: Iterable[Mapping[str, Any]] = (), event_tags: Mapping[str, str] | None = None):
        self.design = design
        self.event_tags = event_tags or {}
        u: dict[str, list[tuple[int, dict[str, Any]]]] = {}
        for r in universe:
            t = r.get("valid_from_ms")
            t = r.get("loaded_ms") if t is None else t
            u.setdefault(str(r["relationship_id"]), []).append((int(t or 0), dict(r)))
        self.u_times: dict[str, list[int]] = {}
        self.u_rows: dict[str, list[dict[str, Any]]] = {}
        for rid, rows in u.items():
            rows.sort(key=lambda x: x[0])
            self.u_times[rid] = [t for t, _ in rows]
            self.u_rows[rid] = [r for _, r in rows]
        d: dict[str, list[tuple[int, dict[str, Any]]]] = {}
        for r in daily:
            d.setdefault(str(r["relationship_id"]), []).append((int(r["day_ms"]), dict(r)))
        self.d_days: dict[str, list[int]] = {}
        self.d_rows: dict[str, list[dict[str, Any]]] = {}
        for rid, rows in d.items():
            rows.sort(key=lambda x: x[0])
            self.d_days[rid] = [t for t, _ in rows]
            self.d_rows[rid] = [r for _, r in rows]
        self._cache: dict[tuple[str, int, int], tuple[str, ...]] = {}

    def breakpoints(self, rid: str, t0: int, t1: int) -> list[int]:
        return [t for t in self.u_times.get(rid, ()) if t0 < t < t1]

    def _universe(self, rid: str, t: int) -> dict[str, Any]:
        times = self.u_times.get(rid)
        if not times:
            return {}
        i = bisect.bisect_right(times, t) - 1
        return self.u_rows[rid][max(i, 0)]

    def _daily(self, rid: str, day: int) -> dict[str, Any]:
        days = self.d_days.get(rid)
        if not days:
            return {}
        i = bisect.bisect_right(days, day) - 1
        return self.d_rows[rid][max(i, 0)]

    def at(self, rid: str, t: int) -> tuple[str, ...]:
        """(kind, shape, provenance, liquidity, volume, tag) in force at ``t``."""
        day = int(t) // DAY_MS * DAY_MS
        ui = bisect.bisect_right(self.u_times.get(rid, ()), t)
        key = (rid, day, ui)
        hit = self._cache.get(key)
        if hit is not None:
            return hit
        u = self._universe(rid, t)
        d = self._daily(rid, day)
        stratum = self.design.stratum.get(rid, "")
        parts = stratum.split("|") if stratum else []
        shape = parts[0] if len(parts) == 3 else UNKNOWN
        prov = u.get("provenance") or (parts[1] if len(parts) == 3 else None) or UNKNOWN
        liq = next((v for v in (d.get("market_liquidity_min"), d.get("event_liquidity_min"), u.get("event_liquidity"))
                    if v is not None), None)  # the markets' own values when recorded, else their events'
        vol = next((v for v in (d.get("market_volume_min"), d.get("event_volume_min"), u.get("event_volume"))
                    if v is not None), None)
        tags = d.get("tags")
        if isinstance(tags, str):
            import json  # noqa: PLC0415

            try:
                tags = json.loads(tags)
            except ValueError:
                tags = None
        tag = str(tags[0]) if isinstance(tags, list) and tags else self.event_tags.get(str(u.get("event_id") or ""))
        out = (str(u.get("kind") or UNKNOWN), shape, str(prov), bucket_usd(liq), bucket_usd(vol), str(tag or UNKNOWN))
        self._cache[key] = out
        return out


# ------------------------------------------------------------------------------- coverage and exposure


@dataclass(slots=True)
class Interval:
    start: int
    end: int
    share: float  # covered share (1 - blips pro rata)
    reason: str | None


def coverage_intervals(rows: Iterable[Mapping[str, Any]]) -> dict[str, list[Interval]]:
    """``obs_coverage`` rows -> per relationship, intervals sorted by start (an open one ends at
    its ``last_alive_ms``; blips pro rata)."""
    out: dict[str, list[Interval]] = {}
    for r in rows:
        start = int(r["start_ms"])
        end = r.get("end_ms")
        end = r.get("last_alive_ms") if end is None else end
        end = start if end is None else int(end)
        if end <= start:
            continue
        blip = min(max(int(r.get("blip_ms") or 0), 0), end - start)
        out.setdefault(str(r["relationship_id"]), []).append(
            Interval(start, end, 1.0 - blip / (end - start), r.get("end_reason")))
    for ivs in out.values():
        ivs.sort(key=lambda i: i.start)
    return out


def _cuts(t0: int, t1: int, extra: Iterable[int]) -> list[int]:
    """[t0, ..., t1] cut at UTC midnights and at ``extra``."""
    pts = {t0, t1}
    day = (t0 // DAY_MS + 1) * DAY_MS
    while day < t1:
        pts.add(day)
        day += DAY_MS
    pts.update(t for t in extra if t0 < t < t1)
    return sorted(pts)


@dataclass(slots=True)
class Piece:
    rid: str
    start: int
    ms: float  # covered (or opportunity) ms in the piece
    w: float
    dom: tuple[str, ...]


def split_pieces(rid: str, start: int, end: int, share: float, design: Design, attrs: Attributes,
                 t0: int, t1: int) -> list[Piece]:
    """[start, end) clipped to [t0, t1), cut at midnights, universe changes and rate changes; each
    piece in which ``rid`` is a member, with its weight and domains."""
    a, b = max(start, t0), min(end, t1)
    if b <= a:
        return []
    pts = _cuts(a, b, design.breakpoints(rid, a, b) + attrs.breakpoints(rid, a, b))
    out = []
    for lo, hi in zip(pts, pts[1:], strict=False):
        pi = design.pi_at(rid, lo)
        if pi is None:
            continue
        out.append(Piece(rid, lo, (hi - lo) * share, 1.0 / pi, attrs.at(rid, lo)))
    return out


def exposure_pieces(cov: Mapping[str, list[Interval]], design: Design, attrs: Attributes, t0: int,
                    t1: int) -> list[Piece]:
    """Section 3: the members' covered time, piece by piece."""
    out: list[Piece] = []
    for rid, ivs in cov.items():
        if rid not in design.stratum:
            continue
        for iv in ivs:
            out.extend(split_pieces(rid, iv.start, iv.end, iv.share, design, attrs, t0, t1))
    return out


def lost_time(cov: Mapping[str, list[Interval]], design: Design, t0: int, t1: int) -> dict[str, dict[str, float]]:
    """Per end reason: how many member intervals ended with it in [t0, t1), and the weighted
    relationship-days from such an end to the member's next interval start (section 3)."""
    out: dict[str, dict[str, float]] = {}
    for rid, ivs in cov.items():
        if rid not in design.stratum:
            continue
        for i, iv in enumerate(ivs):
            if not (t0 <= iv.end < t1):
                continue
            pi = design.pi_at(rid, iv.end)
            if pi is None:
                continue
            c = out.setdefault(str(iv.reason or "open"), {"ends": 0, "days_to_next": 0.0})
            c["ends"] += 1
            if i + 1 < len(ivs):
                gap = min(ivs[i + 1].start, t1) - iv.end
                c["days_to_next"] += max(0, gap) / DAY_MS / pi
    return out


def in_coverage(ivs: Sequence[Interval], starts: Sequence[int], t: int, tol: int = ONSET_TOLERANCE_MS) -> bool:
    """``t`` lies in one of the intervals (``starts``: their starts, sorted), within ``tol``."""
    i = bisect.bisect_right(starts, t + tol) - 1
    while i >= 0:
        iv = ivs[i]
        if iv.start - tol <= t <= iv.end + tol:
            return True
        if iv.end + tol < t:
            return False
        i -= 1
    return False


# ------------------------------------------------------------------------------- episodes


def _i(x: Any) -> int | None:
    return int(x) if isinstance(x, int | float) and math.isfinite(x) else None


def _f(x: Any) -> float | None:
    return float(x) if isinstance(x, int | float) and math.isfinite(x) else None


@dataclass
class Episode:
    """Windows of one relationship merged across outages (section 4)."""

    rid: str
    windows: list[dict[str, Any]]
    spans_outage: bool = False
    continued: int = 0  # suspensions it went on through with a new window (another basket)

    @property
    def first(self) -> dict[str, Any]:
        return self.windows[0]

    @property
    def last(self) -> dict[str, Any]:
        return self.windows[-1]

    @property
    def onset_ms(self) -> int:
        return int(self.first["opened_ms"])

    @property
    def onset_seen(self) -> bool:
        return self.first.get("left_censored") == 0

    @property
    def end_ms(self) -> int:
        w = self.last
        c = _i(w.get("closed_ms"))
        return c if c is not None else int(w["last_seen_ms"])

    @property
    def wid(self) -> int:
        return int(self.first.get("id") or 0)


UNUSABLE_CLOSES = frozenset({"stale", "feed_down", "lag"})  # recorder.UNUSABLE_CLOSES: closed after a suspension
RESUME_MS = 5000  # observe.window_resume_s default (the loader reads the sessions' value)
RESUME_SLACK_MS = 2000  # evaluation and coverage-tick resolution around the resume limit
# explicit outcome of the suspension that closed a window (``end_outcome``, recorded by a later package)
OUTCOME_EVENT = frozenset({"books_back_no_plan"})
OUTCOME_CENSOR = frozenset({"never_seen_again"})
OUTCOME_CONTINUED = frozenset({"new_window", "resumed"})


def classify_suspension_closes(windows: Sequence[dict[str, Any]], ivs: Sequence[Interval],
                               resume_ms: int = RESUME_MS) -> None:
    """Section 4: set ``_end`` on each window (one relationship's, sorted by opening) closed with
    an unusable-books reason after a suspension: ``event`` (the books came back without a plan:
    the opportunity ended unseen inside the suspension, at most ``resume_ms`` after the last
    sighting), ``continued`` (a new window opened at the books' return: another basket, or the
    resume limit just passed: the opportunity did not end) or ``censored`` (never seen again:
    loss of tracking). With the recorder's ``end_outcome`` column the outcome is read; without it
    it is inferred: the coverage interval holding the last sighting ended within ``resume_ms`` of
    it (the outage outlasted the blip limit) -> censored; else (books usable again within the
    limit) a window of the relationship opening within ``resume_ms + RESUME_SLACK_MS`` of the last
    sighting -> continued, none -> event."""
    for i, w in enumerate(windows):
        if w.get("close_reason") not in UNUSABLE_CLOSES or w.get("closed_ms") is None:
            continue
        outcome = w.get("end_outcome")
        if outcome in OUTCOME_EVENT:
            w["_end"] = "event"
            continue
        if outcome in OUTCOME_CENSOR:
            w["_end"] = "censored"
            continue
        if outcome in OUTCOME_CONTINUED:
            w["_end"] = "continued"
            continue
        seen = int(w["last_seen_ms"])
        running = any(iv.start <= seen <= iv.end and iv.end > seen + resume_ms for iv in ivs)
        if not running:  # the outage outlasted the blip limit: loss of tracking (merged across it if it went on)
            w["_end"] = "censored"
            continue
        nxt = windows[i + 1] if i + 1 < len(windows) else None
        new = nxt is not None and seen <= int(nxt["opened_ms"]) <= seen + resume_ms + RESUME_SLACK_MS
        w["_end"] = "continued" if new else "event"


def window_end(w: Mapping[str, Any], t1: int) -> tuple[int, bool]:
    """(end, event) of a window for the risk set (section 5.3): ``closed_ms`` for a "gone" close
    before ``t1``; the last sighting for an end seen inside a suspension (``_end`` = event: the
    true end lies up to ``observe.window_resume_s`` later, so the duration is a lower bound there);
    else ``last_seen_ms`` capped at ``t1`` (censored)."""
    closed = _i(w.get("closed_ms"))
    if closed is not None and closed < t1 and w.get("close_reason") in EVENT_CLOSES:
        return closed, True
    seen = int(w["last_seen_ms"])
    if closed is not None and closed < t1 and w.get("_end") == "event" and seen < t1:
        return seen, True
    return min(seen, t1), False


def build_episodes(windows: Iterable[Mapping[str, Any]], cov: Mapping[str, list[Interval]],
                   resume_ms: int = RESUME_MS) -> list[Episode]:
    """Merge the windows of each relationship into episodes (section 4): across an outage, and
    across a suspension that ended with a new window (``continued``)."""
    by_rid: dict[str, list[dict[str, Any]]] = {}
    for w in windows:
        by_rid.setdefault(str(w["relationship_id"]), []).append(dict(w))
    out: list[Episode] = []
    for rid, ws in by_rid.items():
        ws.sort(key=lambda w: (int(w["opened_ms"]), int(w.get("id") or 0)))
        ivs = cov.get(rid, [])
        classify_suspension_closes(ws, ivs, resume_ms)
        starts = [iv.start for iv in ivs]
        cur: Episode | None = None
        for w in ws:
            if cur is not None and cur.last.get("_end") == "continued":
                cur.windows.append(w)
                cur.continued += 1
                continue
            if cur is not None and _merges(cur.last, w, starts):
                cur.windows.append(w)
                cur.spans_outage = True
                continue
            cur = Episode(rid, [w])
            out.append(cur)
    return out


def _merges(a: Mapping[str, Any], b: Mapping[str, Any], starts: Sequence[int]) -> bool:
    reason = a.get("close_reason")
    if reason is None or reason in EVENT_CLOSES or reason in MARKET_CLOSES or a.get("_end") == "event":
        return False
    if b.get("left_censored") != 1 or b.get("tracking_since_ms") is None:
        return False
    since, seen = int(b["tracking_since_ms"]), int(a["last_seen_ms"])
    if since < seen:
        return False
    lo = bisect.bisect_right(starts, seen)
    hi = bisect.bisect_left(starts, since)
    return hi <= lo  # no coverage interval began in between


def risk_intervals(ep: Episode, t1: int) -> list[tuple[float, float, bool]]:
    """(entry, exit, event) on the time-since-onset scale, one per window (section 5.3)."""
    o = ep.onset_ms
    out = []
    for i, w in enumerate(ep.windows):
        end, event = window_end(w, t1)
        entry = 0 if i == 0 else int(w["opened_ms"]) - o
        if i < len(ep.windows) - 1:
            event = False
        if end - o > entry:
            out.append((float(entry), float(end - o), event))
    return out


def window_time_pieces(ep: Episode, design: Design, attrs: Attributes, t0: int, t1: int) -> list[Piece]:
    """Section 5.2: each window's time from opening to last sighting, less suspensions pro rata."""
    out: list[Piece] = []
    for w in ep.windows:
        a, b = int(w["opened_ms"]), int(w["last_seen_ms"])
        if b <= a:
            continue
        susp = min(max(int(w.get("suspended_ms") or 0), 0), b - a)
        out.extend(split_pieces(ep.rid, a, b, 1.0 - susp / (b - a), design, attrs, t0, t1))
    return out


def episode_profits(ep: Episode, ladders: Mapping[int, Mapping[str, Any]]) -> dict[str, float | None]:
    """Section 6.1: onset (ladder maximum, else probe) and its size, probe at onset, best,
    time-averaged, and after each delay (None: unknown)."""
    first = ep.first
    lad = ladders.get(int(first.get("id") or 0)) or {}
    probe = _f(first.get("open_profit"))
    onset, size = _f(lad.get("open_profit")), _f(lad.get("open_payout"))
    if onset is None or (probe is not None and probe > onset):
        onset, size = probe, _f(first.get("open_payout"))
    best = onset
    obs_ms = usd_s = 0.0
    for w in ep.windows:
        for v in (_f(w.get("peak_profit")), _f((ladders.get(int(w.get("id") or 0)) or {}).get("best"))):
            if v is not None and (best is None or v > best):
                best = v
        if _f(w.get("observed_ms")) and _f(w.get("profit_usd_s")) is not None:
            obs_ms += float(w["observed_ms"])
            usd_s += float(w["profit_usd_s"])
    tw = usd_s * 1000.0 / obs_ms if obs_ms > 0 else _f(first.get("tw_profit"))
    out: dict[str, float | None] = {"onset": onset, "size": size, "probe": probe, "best": best, "tw": tw}
    delays = first.get("delays")
    if isinstance(delays, str):
        import json  # noqa: PLC0415

        try:
            delays = json.loads(delays)
        except ValueError:
            delays = None
    delays = delays if isinstance(delays, dict) else {}
    for d, col in DELAYS:
        state = (delays.get(str(d)) or [None, None])[1]
        value = _f(first.get(col))
        if state in ("open", "open_after_suspension") and value is not None:
            out[col] = value
        elif state in EVENT_CLOSES:
            out[col] = 0.0
        else:
            out[col] = None
    return out


def dedup_winners(episodes: Sequence[tuple[Any, Iterable[str], int, int, float | None]]) -> set[Any]:
    """Section 6.3: of each group of overlapping episodes (sharing a resource - a basket token, the
    same money - with intersecting time intervals), the key of the one with the largest profit
    (ties: the smallest key). ``episodes``: (key, resources, start, end, profit)."""
    uf = _UnionFind()
    per_res: dict[str, list[tuple[int, int, Any]]] = {}
    for key, res, start, end, _p in episodes:
        uf.find(key)
        for m in res:
            per_res.setdefault(m, []).append((start, end, key))
    for items in per_res.values():
        items.sort(key=lambda x: (x[0], str(x[2])))
        rep, reach = None, None
        for start, end, key in items:
            if rep is not None and reach is not None and start <= reach:
                uf.union(rep, key)
                reach = max(reach, end)
            else:
                rep, reach = key, end
    best: dict[Any, tuple[float, Any]] = {}
    for key, _res, _s, _e, profit in episodes:
        root = uf.find(key)
        cand = (-(profit if profit is not None else -math.inf), key)  # ties: the smallest key
        if root not in best or cand < best[root]:
            best[root] = cand
    return {v[1] for v in best.values()}


def episode_resources(ep: Episode, rid_markets: Mapping[str, Iterable[str]]) -> set[str]:
    """What an episode's money is: the tokens of its windows' baskets (``basket_sig``), else the
    relationship's member markets."""
    toks = {t for w in ep.windows for t in str(w.get("basket_sig") or "").split(",") if t}
    return {"t:" + t for t in toks} if toks else {"m:" + m for m in rid_markets.get(ep.rid, ())}


# ------------------------------------------------------------------------------- ratio tables


@dataclass
class Contribs:
    """Weighted contributions to one side of a ratio: per row, its domains, cluster, relationship
    and weighted value (``w * y``)."""

    dom: list[tuple[str, ...]] = field(default_factory=list)
    cluster: list[str] = field(default_factory=list)
    rid: list[str] = field(default_factory=list)
    value: list[float] = field(default_factory=list)
    _cache: dict[Any, Any] = field(default_factory=dict, repr=False)

    def add(self, dom: tuple[str, ...], cluster: str, rid: str, value: float) -> None:
        self.dom.append(dom)
        self.cluster.append(cluster)
        self.rid.append(rid)
        self.value.append(float(value))

    def coded(self, by: Sequence[int], groups: Mapping[str, int]) -> tuple[list[tuple[str, ...]], np.ndarray,
                                                                           np.ndarray, np.ndarray]:
        """(cell keys, cell code per row, group per row, values), cached per ``by`` (a table set
        reuses one exposure side many times)."""
        k = (tuple(by), id(groups), len(self.value))
        hit = self._cache.get(k)
        if hit is None:
            book: dict[tuple[str, ...], int] = {}
            by_dom: dict[tuple[str, ...], int] = {}  # many rows share one domain tuple
            for d in self.dom:
                if d not in by_dom:
                    by_dom[d] = book.setdefault(cell_key(d, by), len(book))
            n = len(self.dom)
            codes = np.fromiter(map(by_dom.__getitem__, self.dom), int, n)
            gi = np.fromiter((groups.get(c, 0) for c in self.cluster), int, n)
            hit = self._cache[k] = (list(book), codes, gi, np.asarray(self.value, float))
        return hit

    def counts(self, by: Sequence[int]) -> dict[tuple[str, ...], tuple[int, int]]:
        """Cell -> (clusters, relationships) behind it."""
        k = ("counts", tuple(by), len(self.value))
        hit = self._cache.get(k)
        if hit is None:
            cl: dict[tuple[str, ...], set[str]] = {}
            rs: dict[tuple[str, ...], set[str]] = {}
            for d, c, r in zip(self.dom, self.cluster, self.rid, strict=True):
                key = cell_key(d, by)
                cl.setdefault(key, set()).add(c)
                rs.setdefault(key, set()).add(r)
            hit = self._cache[k] = {key: (len(cl[key]), len(rs[key])) for key in cl}
        return hit


def cell_key(dom: tuple[str, ...], by: Sequence[int]) -> tuple[str, ...]:
    if not by:
        return ()
    if len(by) == 1:
        return (dom[by[0]],)
    return tuple(dom[i] for i in by)


def jackknife_ratio(Y: np.ndarray, X: np.ndarray) -> tuple[float | None, float | None, int, bool]:
    """(estimate, jackknife variance, groups, defined) of sum Y / sum X from per-group sums, over
    the groups present (section 2)."""
    present = (X != 0) | (Y != 0)
    Yp, Xp = Y[present], X[present]
    G = int(present.sum())
    ys, xs = float(Yp.sum()), float(Xp.sum())
    if xs == 0:
        return None, None, G, False
    r = ys / xs
    if G < 2:
        return r, None, G, False
    den = xs - Xp
    if np.any(np.abs(den) <= 1e-12 * abs(xs)):
        return r, None, G, False
    rep = (ys - Yp) / den
    return r, float((G - 1) / G * np.sum((rep - r) ** 2)), G, True


def interval(value: float, se: float, df: int, *, positive: bool) -> list[float]:
    """95% interval from a jackknife standard error with ``df`` degrees of freedom: on the log
    scale (``value * exp(+-t se / value)``) for a positive quantity - the ratios of non-negative
    totals are right-skewed when a few long or large episodes carry the numerator (the simulation
    shows the linear interval missing on one side) - else linear."""
    half = t975(df) * se
    if positive and value > 0:
        f = math.exp(half / value)
        return [value / f, value * f]
    return [value - half, value + half]


def ratio_table(num: Contribs, den: Contribs, by: Sequence[int], groups: Mapping[str, int], *,
                min_clusters: int = 10, scale: float = 1.0, share: bool = False) -> list[dict[str, Any]]:
    """One cell per value of the domains ``by`` (``()``: one overall cell): the Hajek ratio
    ``sum num / sum den`` (times ``scale``), its jackknife 95% interval, clusters and relationships
    behind it (of the denominator), the numerator's non-zero contributions (``events``) and the
    flags of section 2 (``share``: a proportion, its interval clipped to [0, 1]). No interval without an event: a jackknife of zeros has no width."""
    sides = [side.coded(by, groups) for side in (den, num)]
    keys: dict[tuple[str, ...], int] = {}
    for side_keys, *_rest in sides:
        for key in side_keys:
            keys.setdefault(key, len(keys))
    G = max(groups.values(), default=0) + 1
    Y = np.zeros((len(keys), G))
    X = np.zeros((len(keys), G))
    for arr, (side_keys, codes, gi, values) in zip((X, Y), sides, strict=True):
        if len(values):
            remap = np.asarray([keys[k] for k in side_keys], int)
            np.add.at(arr, (remap[codes], gi), values)
    counts = den.counts(by)
    events = np.zeros(len(keys), int)  # numerator contributions that are not zero
    if len(sides[1][3]):
        remap = np.asarray([keys[k] for k in sides[1][0]], int)
        np.add.at(events, remap[sides[1][1]], sides[1][3] != 0)
    nonneg = np.ones(len(keys), bool)  # every contribution of the cell >= 0: a log-scale interval
    for side_keys, codes, _gi, values in sides:
        if len(values):
            remap = np.asarray([keys[k] for k in side_keys], int)
            np.logical_and.at(nonneg, remap[codes], values >= 0)
    out = []
    for key, k in sorted(keys.items(), key=lambda kv: kv[0]):
        est, var, g, defined = jackknife_ratio(Y[k], X[k])
        n_cl, n_rel = counts.get(key, (0, 0))
        tot = float(np.abs(Y[k]).sum())
        top5 = float(np.sort(np.abs(Y[k]))[::-1][:5].sum() / tot) if tot > 0 else None
        cell: dict[str, Any] = {"cell": list(key), "estimate": None if est is None else est * scale,
                                "numerator": float(Y[k].sum()), "denominator": float(X[k].sum()),
                                "clusters": n_cl, "relationships": n_rel, "groups": g, "events": int(events[k]),
                                "top5_share": top5,
                                "unstable": n_cl < min_clusters, "ci95": None, "se": None}
        if est is not None and var is not None and defined and n_cl >= 3 and events[k] > 0:
            se = math.sqrt(var) * scale
            cell["se"] = se
            ci = interval(est * scale, se, g - 1, positive=nonneg[k] and est > 0)
            cell["ci95"] = [max(0.0, ci[0]), min(1.0, ci[1])] if share else ci
        out.append(cell)
    return out


# ------------------------------------------------------------------------------- survival


def _grid(times: np.ndarray, report: Sequence[float], max_points: int = MAX_GRID) -> np.ndarray:
    pos = times[times > 0]
    u = np.unique(np.concatenate([pos, np.asarray(report, float)]))
    if len(u) <= max_points:
        return u
    g = np.geomspace(max(1.0, float(u.min())), float(u.max()), max_points - len(report))
    return np.unique(np.concatenate([g, np.asarray(report, float), [float(u.max())]]))


def _risk_arrays(entry: np.ndarray, exit_: np.ndarray, event: np.ndarray, w: np.ndarray, g: np.ndarray,
                 grid: np.ndarray, G: int) -> np.ndarray:
    """Weighted numbers at risk per group and grid point: at risk at ``tau`` iff
    ``entry < tau <= exit``. An event's exit is rounded UP to the grid (it is at risk where its
    event is counted); a censored exit DOWN (it never counts at an event time after it)."""
    K = len(grid)
    ke = np.searchsorted(grid, entry, side="right")  # first grid point after the entry
    kx = np.where(event, np.searchsorted(grid, exit_, side="left"), np.searchsorted(grid, exit_, side="right") - 1)
    diff = np.zeros((G, K + 1))
    np.add.at(diff, (g, ke), w)
    np.add.at(diff, (g, np.minimum(kx + 1, K)), -w)
    return np.cumsum(diff, axis=1)[:, :K]


def _jk_band(S: np.ndarray, reps: np.ndarray, G: int) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Pointwise jackknife band of a survival curve, on the log scale (``S exp(+-t se / S)``,
    capped at 1; R's ``survfit`` default): the linear band undercovers where S is small."""
    se = np.sqrt((G - 1) / G * np.sum((reps - S[None, :]) ** 2, axis=0))
    half = t975(G - 1) * se
    with np.errstate(divide="ignore", invalid="ignore", over="ignore"):
        f = np.exp(np.minimum(half / np.where(S > 0, S, 1.0), 700.0))
        lo = np.where(S > 0, S / f, 0.0)
        hi = np.where(S > 0, np.minimum(1.0, S * f), np.minimum(1.0, half))
    return se, lo, hi


TAIL_MIN_CLUSTERS = 5  # S(t) gets an interval only with episodes of this many clusters still followed after t
TAIL_MIN_EVENTS = 5  # ... and this many events up to t


def _tail_counts(e: np.ndarray, x: np.ndarray, ev: np.ndarray, gi: np.ndarray, t: float) -> dict[str, int]:
    """Raw counts around ``t``: pieces still followed after ``t`` (entry <= t < exit), their
    clusters (jackknife groups), events up to ``t`` and events after ``t``."""
    after = (e <= t) & (x > t)
    return {"at_risk_after": int(after.sum()), "clusters_after": int(len(np.unique(gi[after]))),
            "events_up_to": int((ev & (x <= t)).sum()), "events_after": int((ev & (x > t)).sum())}


def tail_ok(tail: Mapping[str, int]) -> bool:
    """Section 5.3: the jackknife band of S(t) is printed only when episodes of at least
    :data:`TAIL_MIN_CLUSTERS` clusters are still followed after ``t`` and at least
    :data:`TAIL_MIN_EVENTS` events lie up to ``t`` (the delete-a-group jackknife has nothing to
    vary otherwise: the simulation at 20 clusters covered S(1 h) 0.65 of the time without the rule)."""
    return tail["clusters_after"] >= TAIL_MIN_CLUSTERS and tail["events_up_to"] >= TAIL_MIN_EVENTS


def kaplan_meier(entry: Sequence[float], exit_: Sequence[float], event: Sequence[bool], w: Sequence[float],
                 group: Sequence[int], report_ms: Sequence[float], quantiles: Sequence[float] = (0.25, 0.5, 0.75)
                 ) -> dict[str, Any]:
    """Weighted Kaplan-Meier with delayed entry and delete-a-group jackknife (section 5.3).
    Returns survival (with interval) at ``report_ms``, quantiles of the duration (with intervals by
    inversion of the band; None: not reached), events and pieces."""
    e = np.asarray(entry, float)
    x = np.asarray(exit_, float)
    ev = np.asarray(event, bool)
    ww = np.asarray(w, float)
    keep = x > e
    e, x, ev, ww = e[keep], x[keep], ev[keep], ww[keep]
    gl, gi = np.unique(np.asarray(group, int)[keep], return_inverse=True)
    G = len(gl)
    res: dict[str, Any] = {"pieces": int(len(x)), "events": int(ev.sum()), "groups": G,
                           "survival": {}, "quantiles": {}}
    if not len(x) or not ev.any():
        for t in report_ms:
            res["survival"][f"{t:g}"] = {"s": 1.0 if len(x) else None, "ci95": None}
        for q in quantiles:
            res["quantiles"][f"{q:g}"] = {"ms": None, "ci95": None}
        return res
    grid = _grid(x[ev], report_ms)
    n_g = _risk_arrays(e, x, ev, ww, gi, grid, G)
    d_g = np.zeros((G, len(grid)))
    np.add.at(d_g, (gi[ev], np.searchsorted(grid, x[ev], side="left")), ww[ev])
    N, D = n_g.sum(0), d_g.sum(0)
    tiny = 1e-9 * max(float(N.max()), 1e-300)
    S = np.cumprod(np.where(tiny < N, 1.0 - D / np.where(tiny < N, N, 1.0), 1.0))
    band = None
    if G >= 3:
        Nr, Dr = N[None, :] - n_g, D[None, :] - d_g
        reps = np.cumprod(np.where(Nr > tiny, 1.0 - Dr / np.where(Nr > tiny, Nr, 1.0), 1.0), axis=1)
        band = _jk_band(S, reps, G)
    for t in report_ms:
        k = int(np.searchsorted(grid, t, side="right")) - 1
        s = 1.0 if k < 0 else float(S[k])
        tail = _tail_counts(e, x, ev, gi, t)
        ci = None
        if band is not None and tail_ok(tail):
            ci = [float(band[1][k]), float(band[2][k])] if k >= 0 else [1.0, 1.0]
        res["survival"][f"{t:g}"] = {"s": s, "ci95": ci, **tail}

    def first_below(arr: np.ndarray, level: float) -> float | None:
        idx = np.nonzero(arr <= level + 1e-12)[0]
        return float(grid[idx[0]]) if len(idx) else None

    for q in quantiles:
        level = 1.0 - q
        est = first_below(S, level)
        ci = None
        if band is not None and est is not None and tail_ok(_tail_counts(e, x, ev, gi, est)):
            hi = first_below(band[2], level)
            if hi is not None and not tail_ok(_tail_counts(e, x, ev, gi, hi)):
                hi = None  # beyond the last time the band can be trusted: "not reached"
            ci = [first_below(band[1], level), hi]
        res["quantiles"][f"{q:g}"] = {"ms": est, "ci95": ci}
    return res


def cumulative_incidence(time: Sequence[float], cause: Sequence[str | None], w: Sequence[float],
                         group: Sequence[int], causes: Sequence[str], report: Sequence[float]) -> dict[str, Any]:
    """Weighted Aalen-Johansen cumulative incidence of competing ``causes`` (None: censored at
    ``time``), with delete-a-group jackknife intervals (section 8.3)."""
    t = np.asarray(time, float)
    ww = np.asarray(w, float)
    c = np.asarray([x if x is not None else "" for x in cause], object)
    gl, gi = np.unique(np.asarray(group, int), return_inverse=True)
    G = len(gl)
    out: dict[str, Any] = {"n": int(len(t)), "groups": G, "events": {k: int((c == k).sum()) for k in causes},
                           "cif": {}}
    if not len(t):
        return out
    ev_any = c != ""
    grid = _grid(t[ev_any] if ev_any.any() else np.zeros(0), report)
    n_g = _risk_arrays(np.full(len(t), -1.0), t, ev_any, ww, gi, grid, G)
    kx = np.searchsorted(grid, t, side="left")
    d = {}
    for k in causes:
        m = c == k
        arr = np.zeros((G, len(grid)))
        np.add.at(arr, (gi[m], kx[m]), ww[m])
        d[k] = arr

    def cif(N: np.ndarray, dk: Mapping[str, np.ndarray]) -> dict[str, np.ndarray]:
        tiny = 1e-9 * max(float(np.max(N)) if N.size else 0.0, 1e-300)
        safe = np.where(tiny < N, N, 1.0)
        D = sum(dk.values())
        S = np.cumprod(np.where(tiny < N, 1.0 - D / safe, 1.0), axis=-1)
        prev = np.concatenate([np.ones(S.shape[:-1] + (1,)), S[..., :-1]], axis=-1)
        return {k: np.cumsum(np.where(tiny < N, prev * v / safe, 0.0), axis=-1) for k, v in dk.items()}

    N = n_g.sum(0)
    full = cif(N, {k: v.sum(0) for k, v in d.items()})
    reps = cif(N[None, :] - n_g, {k: v.sum(0)[None, :] - v for k, v in d.items()}) if G >= 3 else None
    for k in causes:
        series = {}
        for r in report:
            j = int(np.searchsorted(grid, r, side="right")) - 1
            val = 0.0 if j < 0 else float(full[k][j])
            after = t > r
            tail = {"at_risk_after": int(after.sum()), "clusters_after": int(len(np.unique(gi[after]))),
                    "events_up_to": int(((c == k) & (t <= r)).sum())}
            ci = None
            if reps is not None and out["events"][k] > 0 and tail_ok(tail):
                if j < 0:
                    ci = [0.0, 0.0]
                else:
                    var = (G - 1) / G * float(np.sum((reps[k][:, j] - val) ** 2))
                    half = t975(G - 1) * math.sqrt(var)
                    ci = [max(0.0, val - half), min(1.0, val + half)]
            series[f"{r:g}"] = {"cif": val, "ci95": ci, **tail}
        out["cif"][k] = series
    return out


# ------------------------------------------------------------------------------- verification sample


def effective_q(us: Sequence[float], answered: Sequence[bool], q: float) -> tuple[float, int, int]:
    """Section 8.1: (q_eff, answered and kept, answered but left out). Requests are answered in
    increasing ``u``: ``q_eff`` is the ``u`` of the first request without a verdict (every request
    below it has one), at most ``q``."""
    order = sorted(range(len(us)), key=lambda i: us[i])
    q_eff = float(q)
    for i in order:
        if us[i] >= q_eff:
            break
        if not answered[i]:
            q_eff = float(us[i])
            break
    kept = sum(1 for i in order if answered[i] and us[i] < q_eff)
    out = sum(1 for i in order if answered[i] and us[i] >= q_eff)
    return q_eff, kept, out


def share_with_interval(values: Sequence[float], w: Sequence[float], cluster_groups: Sequence[int],
                        *, min_n: int = 5, min_clusters: int = 3) -> dict[str, Any]:
    """Hajek share of a 0/1 ``values`` with the Wilson interval at the effective sample size
    (section 8.1): ``min(n, clusters, p(1-p)/v_jk)`` when that is defined, else
    ``min(Kish's n, clusters)`` (p = 0 or 1, or no variance). No interval under ``min_n`` answers
    or ``min_clusters`` clusters: answers of one cluster are not independent."""
    n = len(values)
    out: dict[str, Any] = {"n": n, "share": None, "ci95": None, "n_eff": None, "clusters": 0}
    if not n:
        return out
    y = np.asarray(values, float)
    ww = np.asarray(w, float)
    p = float((ww * y).sum() / ww.sum())
    out["share"] = p
    kish = float(ww.sum() ** 2 / (ww ** 2).sum())
    gl, gi = np.unique(np.asarray(cluster_groups, int), return_inverse=True)
    G = len(gl)
    out["clusters"] = G
    n_eff = min(kish, float(G))
    if G >= 2 and 0 < p < 1:
        Y = np.bincount(gi, weights=ww * y, minlength=G)
        X = np.bincount(gi, weights=ww, minlength=G)
        _est, var, _g, defined = jackknife_ratio(Y, X)
        if defined and var and var > 0:
            n_eff = min(float(n), float(G), p * (1 - p) / var)
    out["n_eff"] = n_eff
    if n >= min_n and min_clusters <= G:
        out["ci95"] = list(wilson(p, n_eff) or ())
    return out


# ------------------------------------------------------------------------------- helpers for the report


def group_of(groups: Mapping[str, int], clusters: Mapping[str, str]) -> Callable[[str], int]:
    """Relationship -> its jackknife group."""
    return lambda rid: groups.get(clusters.get(rid, rid), 0)
