"""Per-relationship coverage: the intervals in which a relationship was really being tracked.

Every later "how often" divides events by covered time, so covered time must be neither inflated
(time a book was down counted as watched) nor fragmented into millions of rows. An
``obs_coverage`` interval is open while EVERY book the relationship's evaluator needs is usable
(``OrderBookStore.usable``; until the feed package adds it, the same freshness rule the
evaluator applies: a consistent book whose feed was alive within ``strategy.max_book_age_ms``):

* it starts when the last of them becomes usable;
* an interruption shorter than ``observe.coverage_blip_s`` does not end it, its length is added
  to ``blip_ms`` (inside [start, end]);
* a longer one ends it at the moment the interruption BEGAN (``feed_down``, ``lag`` or ``stale``,
  from the first book that failed), so the down time is never counted;
* it also ends when the relationship stops being tracked (``shed`` by the budget, ``unloaded``,
  ``resolved``), at session end (``session_end``) and - closed on the next start at its
  ``last_alive_ms``, checkpointed every 60 s - when the session died (``crash``);
* sleep is not coverage: when the runtime detects a sleep (or a stall) every open interval ends at
  the sleep's START (``sleep``, :meth:`CoverageTracker.sleep`). The monotonic clock stops during a
  sleep, so the books look fresh at the wake-up: every book counts as unusable until
  :attr:`Usability.confirm_ms` after the wake-up (time in which a live feed has shown life again
  or the book store has declared it silent), then new intervals start for the books usable then.

The tracker is event-driven: it looks only at the tokens ``drain_usability_changes()`` reports
(the fallback: books whose listener fired, plus a slow rotating sweep that catches a feed that
went silent) and at universe changes, never at every relationship every second. Times have the
tick's resolution (about 1 s).

Covered time of an interval = ``end - start - blip_ms``; :func:`coverage_ms` and
:func:`coverage_bulk` clip intervals to a range (blips pro rata) for "events per covered
relationship-hour". :func:`universe_at` rebuilds the universe of a session at a time from the
``obs_universe`` change log. :func:`daily_row` is the ``obs_rel_daily`` traits snapshot.
"""

from __future__ import annotations

import math
import sqlite3
from collections import deque
from collections.abc import Callable, Collection, Iterable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

END_REASONS = ("feed_down", "lag", "stale", "shed", "unloaded", "resolved", "session_end", "crash", "sleep",
               "worker_restart", "pause")  # worker_restart: its worker process was restarted (a move, a hang): censoring;
# pause: the operator paused the run (apab observe pause), not a fault
CHECKPOINT_S = 60.0  # last_alive_ms of the open intervals is written this often
SWEEP_S = 10.0  # fallback only: every tracked book is looked at at least this often (~1% of a core at 60k)
DAY_MS = 86_400_000
_STATE_REASON = {"feed_down": "feed_down", "lagging": "lag"}


class Usability:
    """``OrderBookStore.usable`` / ``unusable_reason`` / ``drain_usability_changes`` when the
    store has them (feed package), else the evaluator's freshness rule on public methods, books
    whose listener fired, and a rotating sweep of the watched tokens (every ``sweep_s``)."""

    def __init__(self, books: Any, *, max_age_ms: float, sweep_s: float = SWEEP_S,
                 changes: Callable[[], Iterable[str]] | None = None):
        self.books = books
        # where the changes come from when the store has them: the runtime's fan-out of the one
        # drain (``drain_usability_changes`` is single-consumer), else the store itself
        self._changes = changes
        self.max_age_ms = float(max_age_ms)
        self.sweep_s = max(0.001, float(sweep_s))
        self.native = all(callable(getattr(books, n, None)) for n in ("usable", "drain_usability_changes"))
        silence = getattr(books, "usable_silence_ms", None)  # the store's own freshness limit, when it has one
        # after a sleep, books count as unusable this long: a book still usable then has shown life since
        self.confirm_ms = max(self.max_age_ms, float(silence) if isinstance(silence, int | float) else 0.0)
        self._reason = getattr(books, "unusable_reason", None)
        self._changed: set[str] = set()
        self._watch: list[str] = []
        self._pos = 0
        self._debt = 0.0
        if not self.native:
            add = getattr(books, "add_listener", None)
            if callable(add):
                add(self._changed.add)

    def usable(self, token: str) -> bool:
        b = self.books
        if self.native:
            return bool(b.usable(token))
        if b.is_dirty(token):
            return False
        silence = b.silence_ms(token)
        return silence is not None and silence <= self.max_age_ms

    def reason(self, token: str) -> str:
        """The end reason when ``token`` is not usable: ``feed_down``, ``lag`` or ``stale``."""
        if callable(self._reason):
            try:
                return _STATE_REASON.get(str(self._reason(token)), "stale")
            except Exception:
                return "stale"
        return "stale"

    def watch(self, tokens: Iterable[str]) -> None:
        """The tokens the fallback sweep goes through."""
        self._watch = sorted(set(tokens))
        self._pos = 0

    def drain(self, dt_s: float) -> set[str]:
        """Tokens whose usability may have changed since the last call (``dt_s`` ago)."""
        if self.native:
            return set(self._changes() if self._changes is not None else self.books.drain_usability_changes())
        out, self._changed = self._changed, set()
        n = len(self._watch)
        if n:
            self._debt += n * max(0.0, dt_s) / self.sweep_s
            take = min(n, int(self._debt))
            self._debt -= take
            end = self._pos + take
            out.update(self._watch[self._pos:end])
            if end > n:
                out.update(self._watch[:end - n])
            self._pos = end % n
        return out


@dataclass(slots=True)
class _Interval:
    id: int | None
    start_ms: int
    blip_ms: int = 0
    down_since: int | None = None
    down_reason: str = ""
    epoch: int = 0
    blip_saved: int = 0  # blip_ms at the last checkpoint


class CoverageTracker:
    """Opens and closes ``obs_coverage`` intervals (see the module docstring). ``store`` needs
    ``insert`` / ``update`` (an :class:`~apab.observe.store.ObservationStore`); None records
    nothing (the intervals are still kept in memory)."""

    def __init__(self, store: Any, session_id: int | None, usability: Usability, *, blip_s: float):
        self.store = store
        self.session_id = session_id
        self.use = usability
        self.blip_ms = int(round(max(0.0, float(blip_s)) * 1000))
        self._members: dict[str, tuple[str, ...]] = {}
        self._cids: dict[str, tuple[str, ...]] = {}
        self._rels_of: dict[str, set[str]] = {}
        self._ok: dict[str, bool] = {}
        self._bad: dict[str, int] = {}
        self._open: dict[str, _Interval] = {}
        self._down: deque[tuple[int, str, int]] = deque()  # (down_since, rid, epoch), down_since ascending
        self._retired: set[str] = set()
        self._last_tick_ms: int | None = None
        self._wake_until: int | None = None  # after a sleep: every book counts as unusable until then
        self.counts = {"opened": 0, "closed": 0, "blips": 0, "token_checks": 0, "sleeps": 0}
        self.on_open: Callable[[str, int], None] | None = None  # called with (rid, start_ms) of each new interval

    # ------------------------------------------------------------------ state
    def tracked(self) -> set[str]:
        return set(self._members)

    def covered(self, rid: str) -> bool:
        iv = self._open.get(rid)
        return iv is not None and iv.down_since is None

    def since(self, rid: str) -> int | None:
        """Start of the interval in force for ``rid`` (None: not covered now; an interval inside
        a blip still counts)."""
        iv = self._open.get(rid)
        return iv.start_ms if iv is not None else None

    def open_count(self) -> int:
        return len(self._open)

    def cids_of(self, rid: str) -> tuple[str, ...]:
        return self._cids.get(rid, ())

    # ------------------------------------------------------------------ rows
    def _open_row(self, rid: str, now_ms: int) -> None:
        row_id = None
        if self.store is not None:
            row_id = self.store.insert("obs_coverage", {"session_id": self.session_id, "relationship_id": rid,
                                                        "start_ms": now_ms, "last_alive_ms": now_ms, "blip_ms": 0})
        self._open[rid] = _Interval(row_id, now_ms)
        self.counts["opened"] += 1
        if self.on_open is not None:
            self.on_open(rid, now_ms)

    def _close_row(self, rid: str, end_ms: int, reason: str) -> None:
        iv = self._open.pop(rid, None)
        if iv is None:
            return
        if iv.down_since is not None:  # it was down already: covered until the interruption began
            end_ms, reason = iv.down_since, iv.down_reason
        end_ms = max(end_ms, iv.start_ms)
        blip = min(iv.blip_ms, end_ms - iv.start_ms)
        if self.store is not None and iv.id is not None:
            self.store.update("obs_coverage", iv.id, {"end_ms": end_ms, "last_alive_ms": end_ms, "blip_ms": blip,
                                                      "end_reason": reason})
        self.counts["closed"] += 1

    # ------------------------------------------------------------------ transitions
    def _went_bad(self, rid: str, now_ms: int, reason: str) -> None:
        iv = self._open.get(rid)
        if iv is not None and iv.down_since is None:
            iv.down_since, iv.down_reason = now_ms, reason
            iv.epoch += 1
            self._down.append((now_ms, rid, iv.epoch))

    def _went_good(self, rid: str, now_ms: int) -> None:
        iv = self._open.get(rid)
        if iv is not None and iv.down_since is not None:
            gap = now_ms - iv.down_since
            if gap < self.blip_ms:
                iv.blip_ms += gap
                iv.down_since = None
                iv.epoch += 1
                self.counts["blips"] += 1
                return
            self._close_row(rid, now_ms, iv.down_reason)
        if rid not in self._open:
            self._open_row(rid, now_ms)

    def _set_token(self, token: str, ok: bool, now_ms: int) -> None:
        before = self._ok.get(token)
        if before is ok:
            return
        self._ok[token] = ok
        reason = "" if ok else self.use.reason(token)
        bad = self._bad
        step = (-1 if ok else 1) if before is not None else (0 if ok else 1)
        for rid in self._rels_of.get(token, ()):
            n = bad[rid] = bad[rid] + step
            if ok and n == 0:
                self._went_good(rid, now_ms)
            elif not ok and n == 1:
                self._went_bad(rid, now_ms, reason)

    # ------------------------------------------------------------------ universe
    def set_tracked(self, members: Mapping[str, tuple[Iterable[str], Iterable[str]]], now_ms: int,
                    reasons: Mapping[str, str] | None = None) -> None:
        """The relationships tracked from now on: rid -> (tokens its evaluator needs, member
        condition ids). Those no longer in it end with ``reasons[rid]`` (default ``unloaded``)."""
        reasons = reasons or {}
        new = {rid: (tuple(sorted(set(t))), tuple(c)) for rid, (t, c) in members.items() if rid not in self._retired}
        for rid in [r for r in self._members if r not in new]:
            self._drop(rid, now_ms, reasons.get(rid, "unloaded"))
        for rid, (tokens, cids) in new.items():
            old = self._members.get(rid)
            self._cids[rid] = cids
            if old == tokens:
                continue
            if old is not None:
                self._unlink(rid, old)
            self._members[rid] = tokens
            n = 0
            for t in tokens:
                self._rels_of.setdefault(t, set()).add(rid)
                ok = self._ok.get(t)
                if ok is None:
                    ok = self._ok[t] = self._wake_until is None and self.use.usable(t)
                    self.counts["token_checks"] += 1
                n += not ok
            self._bad[rid] = n
            if n == 0 and tokens:
                self._went_good(rid, now_ms)
            elif tokens:
                bad_token = next(t for t in tokens if not self._ok[t])
                self._went_bad(rid, now_ms, self.use.reason(bad_token))
            else:
                self._close_row(rid, now_ms, "unloaded")
        self.use.watch(self._rels_of)

    def _unlink(self, rid: str, tokens: Iterable[str]) -> None:
        for t in tokens:
            rels = self._rels_of.get(t)
            if rels is not None:
                rels.discard(rid)
                if not rels:
                    del self._rels_of[t]
                    self._ok.pop(t, None)

    def _drop(self, rid: str, now_ms: int, reason: str) -> None:
        self._close_row(rid, now_ms, reason)
        tokens = self._members.pop(rid, ())
        self._unlink(rid, tokens)
        self._bad.pop(rid, None)
        self._cids.pop(rid, None)

    def retire(self, rids: Iterable[str], now_ms: int, reason: str = "resolved") -> int:
        """End these relationships for the rest of the session (a member market resolved)."""
        n = 0
        for rid in list(rids):
            if rid in self._members:
                self._drop(rid, now_ms, reason)
                n += 1
            self._retired.add(rid)
        if n:
            self.use.watch(self._rels_of)
        return n

    # ------------------------------------------------------------------ time
    def sleep(self, start_ms: int, wake_ms: int) -> int:
        """The machine slept (or the process stalled) from ``start_ms`` to ``wake_ms``: every open
        interval ends at ``start_ms`` (``sleep``; one already interrupted ends where that began),
        and every book counts as unusable until ``confirm_ms`` after ``wake_ms``. Returns the
        intervals closed."""
        n = 0
        for rid in list(self._open):
            iv = self._open[rid]
            self._close_row(rid, max(int(start_ms), iv.start_ms), "sleep")
            n += 1
        self._down.clear()
        for t in self._ok:
            self._ok[t] = False
        for rid, tokens in self._members.items():
            self._bad[rid] = len(tokens)
        until = int(wake_ms) + int(math.ceil(self.use.confirm_ms))
        self._wake_until = until if self._wake_until is None else max(self._wake_until, until)
        self.counts["sleeps"] += 1
        return n

    def tick(self, now_ms: int) -> None:
        """Take the usability changes, then end the interruptions that outlasted the blip limit."""
        dt = 0.0 if self._last_tick_ms is None else (now_ms - self._last_tick_ms) / 1000.0
        self._last_tick_ms = now_ms
        changed = self.use.drain(dt)
        if self._wake_until is not None:
            if now_ms < self._wake_until:
                return  # after a sleep: nothing is usable before confirm_ms has passed
            self._wake_until = None
            for t in list(self._ok):  # every book looked at once, as it is now
                self.counts["token_checks"] += 1
                self._set_token(t, self.use.usable(t), now_ms)
            return
        known = self._ok
        for t in changed:
            if t in known:
                self.counts["token_checks"] += 1
                self._set_token(t, self.use.usable(t), now_ms)
        self.expire(now_ms)

    def expire(self, now_ms: int) -> None:
        q = self._down
        limit = self.blip_ms
        while q and q[0][0] + limit <= now_ms:
            since, rid, epoch = q.popleft()
            iv = self._open.get(rid)
            if iv is not None and iv.epoch == epoch and iv.down_since == since:
                self._close_row(rid, since, iv.down_reason)

    def checkpoint(self, now_ms: int) -> list[tuple[int, int, int]]:
        """(id, last_alive_ms, blip_ms) of the open intervals that are interrupted right now
        (alive until the interruption began) or whose blips grew since the last checkpoint; the
        others are alive at ``now_ms`` (the store sets them in one statement)."""
        out = []
        for iv in self._open.values():
            if iv.id is None:
                continue
            if iv.down_since is not None or iv.blip_ms != iv.blip_saved:
                out.append((iv.id, iv.down_since if iv.down_since is not None else int(now_ms), iv.blip_ms))
                iv.blip_saved = iv.blip_ms
        return out

    def close(self, now_ms: int, reason: str = "session_end") -> int:
        """End every open interval (session end)."""
        n = len(self._open)
        for rid in list(self._open):
            self._close_row(rid, now_ms, reason)
        return n


# ------------------------------------------------------------------------------- daily traits


def utc_day(ms: int) -> int:
    return int(ms) // DAY_MS * DAY_MS


DEPTH_BAND = 0.02  # book liquidity of the daily row: shares within this many dollars of the best price


def book_liquidity(books: Any, token_id: str) -> dict[str, Any] | None:
    """One token's book now, whatever its freshness: best bid / ask, the shares and USDC within
    :data:`DEPTH_BAND` of the best price on each side, and whether the book is usable
    (``OrderBookStore.usable``; None when the store cannot say). None without a book."""
    get = getattr(books, "get", None) if books is not None else None
    book = get(token_id) if callable(get) else None
    if book is None:
        return None
    out: dict[str, Any] = {}
    for side, levels, best_of in (("bid", book.bids, max), ("ask", book.asks, min)):
        valid = [(lv.price, lv.size) for lv in levels
                 if 0.0 < lv.price < 1.0 and lv.size > 0.0 and math.isfinite(lv.size)]
        best = best_of(p for p, _s in valid) if valid else None
        near = [(p, sz) for p, sz in valid if best is not None and abs(p - best) <= DEPTH_BAND + 1e-9]
        out[side] = best
        out[f"{side}_size_2c"] = round(sum(sz for _p, sz in near), 6)
        out[f"{side}_usd_2c"] = round(sum(p * sz for p, sz in near), 6)
    usable = getattr(books, "usable", None)
    try:
        out["usable"] = bool(usable(token_id)) if callable(usable) else None
    except Exception:
        out["usable"] = None
    return out


def daily_row(rid: str, markets: Iterable[Any], *, books: Any, event_liquidity: Mapping[str, float],
              event_volume: Mapping[str, float], event_tags: Mapping[str, Iterable[str]], now_ms: int,
              session_id: int | None, end_ms: Callable[[Any], int | None],
              gap: tuple[Any, int] | None = None, books_usable: bool = True) -> dict[str, Any]:
    """The ``obs_rel_daily`` row of one tracked relationship now: per member market its own volume,
    24 h volume and liquidity (Gamma, at the last catalog sync; None when unknown) next to its
    event's liquidity and volume, the YES book's best bid / ask and spread, the book liquidity of
    its YES and NO tokens now (``yes_book`` / ``no_book``: :func:`book_liquidity`), its end; the
    least liquid event, the widest spread, days to the latest member end, the events' tags, and the
    observer's latest gap. ``books_usable`` False: its books were never usable that day (the row
    written at the end of the day / session): every book field None, ``books_usable`` false in
    each market entry."""
    rows = []
    tags: list[str] = []
    ends: list[int] = []
    liqs: list[float] = []
    vols: list[float] = []
    spreads: list[float] = []
    for m in markets:
        top = books.top(m.yes_token_id) if books is not None and books_usable else None
        bid, ask = top if top is not None else (None, None)
        spread = (ask - bid) if bid is not None and ask is not None else None
        end = end_ms(m.end_date)
        liq = event_liquidity.get(m.event_id) if m.event_id else None
        vol = event_volume.get(m.event_id) if m.event_id else None
        rows.append({"condition_id": m.condition_id, "volume": getattr(m, "volume", None),
                     "volume_24h": getattr(m, "volume_24h", None), "liquidity": getattr(m, "liquidity", None),
                     "event_liquidity": liq, "event_volume": vol, "bid": bid, "ask": ask, "spread": spread,
                     "end_ms": end, "yes_book": book_liquidity(books, m.yes_token_id) if books_usable else None,
                     "no_book": book_liquidity(books, m.no_token_id) if books_usable else None,
                     "books_usable": books_usable})
        for t in event_tags.get(m.event_id, ()) if m.event_id else ():
            if t not in tags:
                tags.append(t)
        if end is not None:
            ends.append(end)
        if liq is not None:
            liqs.append(liq)
        if vol is not None:
            vols.append(vol)
        if spread is not None:
            spreads.append(spread)
    value = getattr(gap[0], "value", None) if gap is not None else None
    return {
        "day_ms": utc_day(now_ms), "relationship_id": rid, "session_id": session_id, "ts_ms": int(now_ms),
        "k": len(rows), "markets": rows, "event_liquidity_min": min(liqs) if liqs else None,
        "event_volume_min": min(vols) if vols else None, "spread_max": max(spreads) if spreads else None,
        "days_to_resolution": (max(ends) - now_ms) / DAY_MS if ends else None, "tags": tags,
        "gap": float(value) if isinstance(value, int | float) and math.isfinite(value) else None,
        "gap_age_ms": int(now_ms - gap[1]) if gap is not None and isinstance(gap[1], int | float) else None,
    }


# ------------------------------------------------------------------------------- analysis helpers


def _connect(source: str | Path | sqlite3.Connection) -> tuple[sqlite3.Connection, bool]:
    if isinstance(source, sqlite3.Connection):
        return source, False
    p = Path(source).expanduser().resolve()
    return sqlite3.connect(p.as_uri() + "?mode=ro", uri=True, timeout=5.0), True


def _covered(start: int, end: int, blip: int, t0: int, t1: int) -> float:
    lo, hi = max(start, t0), min(end, t1)
    if hi <= lo or end <= start:
        return 0.0
    share = 1.0 - min(max(blip, 0), end - start) / (end - start)
    return (hi - lo) * share


class CoverageRolledOff(ValueError):
    """The range cuts a UTC day whose intervals are in a detail file: only whole days of it are known here."""


def _rolled_off(conn: sqlite3.Connection, t0: int, t1: int, chunk: list[str] | None, out: dict[str, float]) -> None:
    """Add what ``obs_coverage_days`` holds for [t0, t1): the covered time, per UTC day, of the
    closed intervals the detail roll-off took out of ``obs_coverage`` (apab.observe.detail). A
    day that the range holds whole adds exactly what its intervals did; a day the range cuts
    cannot be clipped (the intervals are in the file): :class:`CoverageRolledOff`."""
    from apab.observe.detail import SUMMARY_IN_FORCE  # noqa: PLC0415 - only a file whose delete has begun

    q = ("SELECT relationship_id, day_ms, covered_ms FROM obs_coverage_days WHERE day_ms > ? AND day_ms < ? "
         f"AND {SUMMARY_IN_FORCE}")
    p: list[Any] = [int(t0) - DAY_MS, int(t1)]
    if chunk is not None:
        q += f" AND relationship_id IN ({','.join('?' * len(chunk))})"
        p.extend(chunk)
    try:
        rows = conn.execute(q, p).fetchall()
    except sqlite3.OperationalError:  # an observe.db before schema 14: every interval is in obs_coverage
        return
    for rid, day, covered in rows:
        if day < t0 or day + DAY_MS > t1:
            if not covered:
                continue
            text = datetime.fromtimestamp(day / 1000, UTC).strftime("%Y-%m-%d")
            raise CoverageRolledOff(
                f"the range cuts UTC day {text}, whose closed coverage intervals are in a detail file (not in this "
                "database): ask for whole UTC days, or use a copy with the files imported (apab observe detail import)")
        out[rid] = out.get(rid, 0.0) + float(covered)


def coverage_bulk(source: str | Path | sqlite3.Connection, t0: int, t1: int,
                  relationship_ids: Collection[str] | None = None) -> dict[str, float]:
    """Covered ms per relationship in [t0, t1): each interval's overlap with the range, minus its
    blips pro rata (where in the interval they fell is not recorded). An interval still open
    counts until its ``last_alive_ms`` (a live database: up to the last checkpoint). Intervals the
    detail roll-off moved to a file count through their daily summary (``obs_coverage_days``):
    the same figure for a range of whole UTC days, :class:`CoverageRolledOff` for one that cuts
    such a day. A file's summary is in force from the moment its delete begins: from then
    on its intervals still in the table are not counted here (:func:`apab.observe.detail.under_way`)."""
    from apab.observe.detail import in_files, under_way  # noqa: PLC0415

    conn, own = _connect(source)
    try:
        params: list[Any] = [int(t1), int(t0)]
        sql = ("SELECT relationship_id, start_ms, COALESCE(end_ms, last_alive_ms, start_ms), blip_ms, id, end_ms "
               "FROM obs_coverage WHERE start_ms < ? AND COALESCE(end_ms, last_alive_ms, start_ms) > ?")
        files = under_way(conn)
        ids = None if relationship_ids is None else list(dict.fromkeys(relationship_ids))
        out: dict[str, float] = {} if ids is None else dict.fromkeys(ids, 0.0)
        chunks = [None] if ids is None else [ids[i:i + 500] for i in range(0, len(ids), 500)]
        for chunk in chunks:
            q, p = sql, list(params)
            if chunk is not None:
                q += f" AND relationship_id IN ({','.join('?' * len(chunk))})"
                p.extend(chunk)
            for rid, start, end, blip, row_id, end_ms in conn.execute(q, p):
                if files and in_files(files, row_id, end_ms):
                    continue  # counted by its file's summary (below)
                out[rid] = out.get(rid, 0.0) + _covered(int(start), int(end), int(blip or 0), int(t0), int(t1))
            _rolled_off(conn, int(t0), int(t1), chunk, out)
        return out
    finally:
        if own:
            conn.close()


def coverage_ms(source: str | Path | sqlite3.Connection, relationship_id: str, t0: int, t1: int) -> float:
    """Covered ms of one relationship in [t0, t1) (see :func:`coverage_bulk`)."""
    return coverage_bulk(source, t0, t1, [relationship_id]).get(relationship_id, 0.0)


class UniverseRolledOff(ValueError):
    """The time lies in a UTC day whose superseded universe rows are in a detail file."""


def _universe_rolled_until(conn: sqlite3.Connection) -> int | None:
    """End of the last UTC day whose superseded ``obs_universe`` rows the detail roll-off moved to
    a file (its delete begun, not imported back): the universe of an earlier time is not whole here."""
    try:
        row = conn.execute("SELECT max(day_ms) FROM obs_detail_days WHERE deleted_rows IS NOT NULL AND imported_ms IS NULL "
                           "AND rows LIKE '%\"obs_universe\"%'").fetchone()
    except sqlite3.OperationalError:  # no ledger (before schema 13), or no deleted_rows
        return None
    return int(row[0]) + DAY_MS if row and row[0] is not None else None


def universe_at(source: str | Path | sqlite3.Connection, session_id: int, t_ms: int) -> dict[str, dict[str, Any]]:
    """The ``obs_universe`` rows of a session in force at ``t_ms``, by relationship id. Change-log
    rows (``valid_from_ms`` set) are in force from ``valid_from_ms`` until ``valid_to_ms``
    (exclusive; open = the end of the session); rows of older sessions are snapshots: the last
    load at or before ``t_ms``. :class:`UniverseRolledOff` for a time in the days whose superseded
    rows are in a detail file (apab.observe.detail): the rows in force then are not all here."""
    conn, own = _connect(source)
    try:
        until = _universe_rolled_until(conn)
        if until is not None and int(t_ms) < until:
            day = datetime.fromtimestamp((until - DAY_MS) / 1000, UTC).strftime("%Y-%m-%d")
            raise UniverseRolledOff(
                f"the superseded universe rows of the UTC days up to {day} are in detail files (not in this "
                "database): ask for a later time, or use a copy with the files imported (apab observe detail import)")
        conn.row_factory = sqlite3.Row
        cols = {r[1] for r in conn.execute("PRAGMA table_info(obs_universe)")}
        out: dict[str, dict[str, Any]] = {}
        if "valid_from_ms" in cols:
            for r in conn.execute("SELECT * FROM obs_universe WHERE session_id = ? AND valid_from_ms IS NOT NULL "
                                  "AND valid_from_ms <= ? AND (valid_to_ms IS NULL OR valid_to_ms > ?) "
                                  "ORDER BY valid_from_ms", (int(session_id), int(t_ms), int(t_ms))):
                out[r["relationship_id"]] = dict(r)
            legacy = "AND valid_from_ms IS NULL"
        else:
            legacy = ""
        (snap,) = conn.execute(f"SELECT MAX(loaded_ms) FROM obs_universe WHERE session_id = ? AND loaded_ms <= ? {legacy}",
                               (int(session_id), int(t_ms))).fetchone()
        if snap is not None:
            for r in conn.execute(f"SELECT * FROM obs_universe WHERE session_id = ? AND loaded_ms = ? {legacy}",
                                  (int(session_id), int(snap))):
                out.setdefault(r["relationship_id"], dict(r))
        return out
    finally:
        if own:
            conn.close()
