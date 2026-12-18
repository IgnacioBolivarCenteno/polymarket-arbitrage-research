"""Token universe of the capacity probe: catalog markets by event liquidity tier, nested
stratified samples, and disjoint worker shards by event.

The probe samples MARKETS (both tokens together, as the observer subscribes them) within each
tier, so each tier's share of the sampled tokens equals its share of the catalog. Shares are
nested by construction: a stage at share s takes the first ``round(s * n)`` markets of each
tier's seeded shuffle, so a larger stage contains every token of a smaller one.
"""

from __future__ import annotations

import random
import sqlite3
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from pathlib import Path

TIERS = ("<1k", "1k-10k", ">=10k")  # event liquidity in USD


def tier_of(liquidity: float | None) -> int:
    """Index into ``TIERS`` of an event's liquidity (unknown counts as the lowest tier)."""
    liq = float(liquidity or 0.0)
    if liq >= 10_000:
        return 2
    if liq >= 1_000:
        return 1
    return 0


@dataclass(frozen=True, slots=True)
class CatMarket:
    condition_id: str
    event_id: str
    tier: int
    yes: str
    no: str

    @property
    def tokens(self) -> tuple[str, str]:
        return (self.yes, self.no)


@dataclass
class Catalog:
    markets: list[CatMarket]
    newest_update: str | None  # newest markets.updated_at (ISO, UTC)
    source: str

    def token_count(self) -> int:
        return 2 * len(self.markets)


def load_catalog(db_path: str | Path) -> Catalog:
    """Active, open markets with an order book, with their event's liquidity tier.

    Opened read-only and immutable: the probe never writes the catalog and must not block a
    process that does (it then reads the file as it is on disk)."""
    p = Path(db_path)
    if not p.exists():
        raise FileNotFoundError(f"catalog database not found: {p}")
    conn = sqlite3.connect(f"file:{p.absolute()}?mode=ro&immutable=1", uri=True)
    try:
        rows = conn.execute(
            """SELECT m.condition_id, COALESCE(m.event_id, ''), COALESCE(e.liquidity, 0),
                      m.yes_token_id, m.no_token_id
               FROM markets m LEFT JOIN events e ON e.event_id = m.event_id
               WHERE m.active = 1 AND m.closed = 0
                 AND COALESCE(json_extract(m.data, '$.enable_order_book'), 1) != 0
                 AND m.yes_token_id != '' AND m.no_token_id != ''
               ORDER BY m.condition_id"""
        ).fetchall()
        newest = conn.execute("SELECT MAX(updated_at) FROM markets WHERE active = 1 AND closed = 0").fetchone()[0]
    finally:
        conn.close()
    markets = [
        CatMarket(str(cid), str(ev) or f"market:{cid}", tier_of(liq), str(y), str(n))
        for cid, ev, liq, y, n in rows
    ]
    return Catalog(markets, newest, str(p))


def ordered_by_tier(markets: Iterable[CatMarket], seed: int) -> list[list[CatMarket]]:
    """Each tier's markets in a seeded random order (input order does not matter)."""
    tiers: list[list[CatMarket]] = [[] for _ in TIERS]
    for m in sorted(markets, key=lambda m: m.condition_id):
        tiers[m.tier].append(m)
    for i, lst in enumerate(tiers):
        random.Random(f"{seed}:{i}").shuffle(lst)
    return tiers


def take_share(ordered: Sequence[Sequence[CatMarket]], share: float) -> list[CatMarket]:
    """The nested stratified sample at ``share`` (0..1) of every tier, tiers interleaved so that
    a prefix of the result is itself roughly stratified."""
    share = min(1.0, max(0.0, share))
    picks = [list(lst[: round(share * len(lst))]) for lst in ordered]
    out: list[CatMarket] = []
    total = sum(len(p) for p in picks)
    idx = [0] * len(picks)
    for k in range(total):  # interleave proportionally (largest remaining deficit first)
        best, best_gap = 0, -1.0
        for t, p in enumerate(picks):
            if idx[t] >= len(p):
                continue
            gap = (k + 1) * len(p) / total - idx[t]
            if gap > best_gap:
                best, best_gap = t, gap
        out.append(picks[best][idx[best]])
        idx[best] += 1
    return out


def capped_universe(markets: Sequence[CatMarket], max_tokens: int | None, seed: int) -> list[CatMarket]:
    """The probe's universe: the whole catalog, or a stratified sample of at most ``max_tokens``."""
    if not max_tokens or 2 * len(markets) <= max_tokens:
        return list(markets)
    ordered = ordered_by_tier(markets, seed)
    sample = take_share(ordered, max_tokens / (2 * len(markets)))
    return sample[: max_tokens // 2]


def assign_events(markets: Iterable[CatMarket], workers: int, seed: int) -> dict[str, int]:
    """event id -> worker index: every token of an event in one worker, token counts balanced
    (largest events first, each to the least loaded worker; ties broken by a seeded order)."""
    sizes: dict[str, int] = {}
    for m in markets:
        sizes[m.event_id] = sizes.get(m.event_id, 0) + 2
    events = sorted(sizes)
    random.Random(f"{seed}:events").shuffle(events)
    events.sort(key=lambda e: -sizes[e])  # stable: the shuffle breaks ties
    load = [0] * max(1, workers)
    out: dict[str, int] = {}
    for e in events:
        w = min(range(len(load)), key=lambda i: (load[i], i))
        out[e] = w
        load[w] += sizes[e]
    return out


def tokens_of(markets: Iterable[CatMarket]) -> list[str]:
    out: list[str] = []
    for m in markets:
        out.extend(m.tokens)
    return out


def tier_counts(markets: Iterable[CatMarket]) -> list[int]:
    """Tokens per tier."""
    counts = [0] * len(TIERS)
    for m in markets:
        counts[m.tier] += 2
    return counts


def stratified_markets(markets: Sequence[CatMarket], n: int, rng: random.Random,
                       exclude: set[str] | None = None, tier: int | None = None) -> list[CatMarket]:
    """``n`` random markets (one tier, or proportional over all tiers), skipping ``exclude``."""
    pool = [m for m in markets if (exclude is None or m.condition_id not in exclude)
            and (tier is None or m.tier == tier)]
    if tier is not None:
        return rng.sample(pool, min(n, len(pool)))
    by_tier = [[m for m in pool if m.tier == t] for t in range(len(TIERS))]
    total = len(pool)
    n = min(n, total)
    if not n:
        return []
    quotas = [n * len(lst) / total for lst in by_tier]  # largest remainder: exactly n in all
    ks = [int(q) for q in quotas]
    for t in sorted(range(len(quotas)), key=lambda t: ks[t] - quotas[t])[: n - sum(ks)]:
        ks[t] += 1
    out: list[CatMarket] = []
    for lst, k in zip(by_tier, ks, strict=True):
        out.extend(rng.sample(lst, k))
    return out
