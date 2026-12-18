"""Replay benchmark of ``apab observe``: a raw-feed archive (:mod:`apab.observe.archive`) fed
through the REAL pipeline on a virtual clock, as fast as it will go, to measure what the observer
costs per frame and per evaluation and to prove that a change did not alter what is recorded.

Pipeline (the objects of a live run, without the network): ``MarketFeed._process_frame`` (frame
parsing, book store, its listeners: dirty marking and ``Observer.on_book_change``), the evaluation
pass of ``ObserveRuntime._eval_loop`` (debounce, coalescing, oldest first, ``ObserveRuntime.process_relationship``:
gap, quick filter, solver, recorder, landscape, virtual positions, verification requests, truth),
``tick`` (sleep / feed / socket / overload checks, usability fan-out, coverage, daily traits),
the store flush (synchronous here), the window rechecks, the delay rechecks, the health check, the
status file and the load controller's period, each at its live interval of VIRTUAL time; the
feed's per-second lag check and load roll; REST ``/books`` snapshots from the archive's ``rest``
records. Not replayed: universe reloads, resolutions (Gamma), the controller's sweep, CLOB record
fetches (the records of the archive's ``meta`` are loaded instead), the raw-feed archive itself.

Virtual time: the wall clock is the record's receive time, the monotonic clock follows it, and
work takes no virtual time (an evaluation pass runs at the instant it is due). Every input of a
recorded decision is therefore a function of the archive alone: the controller's CPU share reads
a virtual process clock (0) and its per-relationship cost a constant, so the same archive gives
the same rows. The digest (:func:`digest`) hashes the recorded tables with every epoch-ms time
made relative to the session start; :data:`DIGEST_TABLES` lists them.

CLI: ``python -m apab.observe.replay_bench ARCHIVE_DIR CATALOG_DB WORK_DIR [--seconds N]
[--profile out.prof] [--json out.json]``. The catalog is opened read-write by ``Database`` (its
schema check writes), so pass a copy. String hashing must be fixed for a deterministic run:
the CLI re-executes itself with ``PYTHONHASHSEED=0`` when it is not set.
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import logging
import math
import os
import sqlite3
import sys
import threading
import time
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

log = logging.getLogger(__name__)

# Tables whose rows make the digest (obs_sessions is left out: its counters hold measured times).
DIGEST_TABLES = ("obs_universe", "obs_windows", "obs_samples", "obs_ladders", "obs_vpositions", "obs_vp_marks",
                 "obs_landscape", "obs_landscape_daily", "obs_gaps", "obs_coverage", "obs_rel_daily",
                 "obs_verify_requests", "obs_rel_truth", "obs_controller", "obs_panel", "obs_panel_rates",
                 "obs_window_suspensions")
# Columns that count evaluations (or are statistics over evaluations rather than over time): they
# change with the number of evaluations, e.g. with observe.eval_on_top_change_only, while
# everything observed stays the same. ``digest_states`` is the digest without them.
EVAL_COUNT_COLUMNS: dict[str, frozenset[str]] = {
    "obs_landscape": frozenset({"evaluations", "n_gap_yes", "n_gap_no", "med_gap_yes", "med_gap_no"}),
}
# Which process wrote a row (schema 11, worker processes): left out of the digest while every row of
# the table has it NULL (one process), so the digest of one process does not depend on the schema.
WORKER_COLUMN = "worker"
EPOCH_MIN_MS = 10**12  # an integer at least this large in an *_ms / *_at column is an epoch time
CONTROLLER_EVAL_S = 1e-4  # the per-evaluation cost the controller is told (deterministic)
BUCKET_S = 30.0  # the timeline's resolution (virtual seconds)
STAGES = ("read", "feed", "eval", "tick", "flush", "windows", "delays", "status", "controller", "lagcheck",
          "health", "deferred", "rest", "close", "status_line", "reload")


class VirtualClock:
    """The replay's clocks: wall ms = the record's receive time; monotonic s follows it."""

    def __init__(self, start_ms: int):
        self.start_ms = int(start_ms)
        self.now_ms = int(start_ms)

    def wall_ms(self) -> int:
        return self.now_ms

    def wall_float_ms(self) -> float:
        return float(self.now_ms)

    def mono(self) -> float:
        return 1000.0 + (self.now_ms - self.start_ms) / 1000.0

    @staticmethod
    def process_time() -> float:
        return 0.0


class _NoClob:
    """No CLOB: the records come from the archive's meta; nothing is fetched (no ``get_books``:
    the controller's sweep is not built)."""

    async def get_market_info(self, condition_id: str) -> Any:
        raise RuntimeError("replay: no CLOB")


@dataclass
class _Job:
    name: str
    interval_s: float
    due: float
    run: Callable[[], None]


@dataclass
class ReplayResult:
    frames: int = 0
    records: int = 0
    virtual_s: float = 0.0
    wall_s: float = 0.0
    cpu_s: float = 0.0
    stages: dict[str, float] = field(default_factory=dict)  # stage -> seconds (perf counter)
    evals: dict[str, list[float]] = field(default_factory=dict)  # kind -> seconds per evaluation
    skips: int = 0  # evaluations skipped (observe.eval_on_top_change_only), not in ``evals``
    skip_s: float = 0.0  # their time (the check that the result is known)
    passes: int = 0
    pass_sizes: list[int] = field(default_factory=list)
    marks: int = 0  # relationships marked dirty by book changes (repeats included)
    book_changes: int = 0
    digest: str = ""
    digest_states: str = ""  # without EVAL_COUNT_COLUMNS
    counts: dict[str, int] = field(default_factory=dict)
    universe: dict[str, Any] = field(default_factory=dict)
    # per BUCKET_S of virtual time: [start s, frames, evaluations, feed s, eval s, other s, RSS MB]
    timeline: list[list[float]] = field(default_factory=list)
    counters: dict[str, Any] = field(default_factory=dict)
    assignment: dict[str, Any] = field(default_factory=dict)  # --worker: the plan of the recording's universe
    cpu: dict[str, Any] = field(default_factory=dict)  # the CPU ledger over the replay, as a status has it

    def summary(self) -> dict[str, Any]:
        """The numbers worth printing (no per-evaluation lists)."""
        busy = self.wall_s - self.stages.get("read", 0.0)
        kinds: dict[str, Any] = {}
        for kind, xs in sorted(self.evals.items()):
            s = sorted(xs)
            n = len(s)
            kinds[kind] = {"n": n, "total_s": round(sum(s), 3), "mean_us": round(1e6 * sum(s) / n, 1) if n else None,
                           "p50_us": round(1e6 * s[n // 2], 1) if n else None,
                           "p95_us": round(1e6 * s[min(n - 1, int(n * 0.95))], 1) if n else None,
                           "p99_us": round(1e6 * s[min(n - 1, int(n * 0.99))], 1) if n else None,
                           "max_us": round(1e6 * s[-1], 1) if n else None}
        per_k = 1000.0 / self.frames if self.frames else math.nan
        sizes = sorted(self.pass_sizes)
        return {
            "frames": self.frames, "records": self.records, "virtual_s": round(self.virtual_s, 1),
            "wall_s": round(self.wall_s, 2), "cpu_s": round(self.cpu_s, 2),
            "frames_per_s": round(self.frames / busy, 1) if busy > 0 else None,
            "frames_per_s_with_read": round(self.frames / self.wall_s, 1) if self.wall_s > 0 else None,
            "cpu_s_per_1000_frames": round(self.cpu_s * per_k, 4),
            "stage_s_per_1000_frames": {k: round(v * per_k, 4) for k, v in self.stages.items()},
            "stage_s": {k: round(v, 3) for k, v in self.stages.items()},
            "evaluations": sum(len(v) for v in self.evals.values()), "eval_by_kind": kinds,
            "skips": self.skips, "skip_us": round(1e6 * self.skip_s / self.skips, 2) if self.skips else None,
            "passes": self.passes,
            "pass_size": {"mean": round(sum(sizes) / len(sizes), 1) if sizes else None,
                          "p50": sizes[len(sizes) // 2] if sizes else None,
                          "p95": sizes[min(len(sizes) - 1, int(len(sizes) * 0.95))] if sizes else None,
                          "max": sizes[-1] if sizes else None},
            "book_changes": self.book_changes, "dirty_marks": self.marks,
            "universe": self.universe, "counts": self.counts, "digest": self.digest,
            **({"assignment": self.assignment} if self.assignment else {}),
            **({"cpu": self.cpu} if self.cpu else {}),
            "digest_states": self.digest_states,
            "timeline": [{"t_s": b[0], "frames": int(b[1]), "evaluations": int(b[2]), "feed_s": round(b[3], 3),
                          "eval_s": round(b[4], 3), "other_s": round(b[5], 3), "rss_mb": b[6]} for b in self.timeline],
        }


class StackSampler:
    """A sampling profiler of one thread (no dependency, low distortion unlike cProfile on many
    small calls): every ``interval_s`` the thread's Python stack is read; ``self`` counts the
    innermost frame (C calls count for their Python caller), ``total`` every function on the
    stack once."""

    def __init__(self, interval_s: float = 0.001):
        self.interval_s = interval_s
        self.samples = 0
        self.self_counts: dict[str, int] = {}
        self.total_counts: dict[str, int] = {}
        self.pair_counts: dict[str, int] = {}  # "caller > innermost function"
        self._stop = threading.Event()
        self._ident = threading.get_ident()
        self._thread: threading.Thread | None = None
        self._switch = sys.getswitchinterval()

    def start(self) -> None:
        sys.setswitchinterval(self.interval_s / 2)  # let the sampler in between bytecodes
        self._thread = threading.Thread(target=self._run, name="replay-sampler", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join()
        sys.setswitchinterval(self._switch)

    def _run(self) -> None:
        while not self._stop.wait(self.interval_s):
            frame = sys._current_frames().get(self._ident)
            if frame is None:
                continue
            self.samples += 1
            seen: set[str] = set()
            leaf = True
            while frame is not None:
                code = frame.f_code
                key = f"{_short(code.co_filename)}:{code.co_name}"
                if leaf:
                    self.self_counts[key] = self.self_counts.get(key, 0) + 1
                    back = frame.f_back
                    if back is not None:
                        pair = f"{_short(back.f_code.co_filename)}:{back.f_code.co_name} > {key}"
                        self.pair_counts[pair] = self.pair_counts.get(pair, 0) + 1
                    leaf = False
                if key not in seen:
                    seen.add(key)
                    self.total_counts[key] = self.total_counts.get(key, 0) + 1
                frame = frame.f_back

    def table(self, top: int = 30) -> list[dict[str, Any]]:
        n = max(1, self.samples)
        rows = sorted(self.self_counts.items(), key=lambda kv: -kv[1])[:top]
        return [{"function": k, "self_pct": round(100.0 * v / n, 1),
                 "total_pct": round(100.0 * self.total_counts.get(k, 0) / n, 1)} for k, v in rows]


def rss_mb() -> float | None:
    """The process's resident memory now (MB; Linux /proc, elsewhere the peak from getrusage)."""
    try:
        with open("/proc/self/statm") as fh:
            return round(int(fh.read().split()[1]) * os.sysconf("SC_PAGE_SIZE") / 1e6, 1)
    except (OSError, ValueError, IndexError):
        pass
    try:
        import resource  # noqa: PLC0415

        peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        return round(peak / (1e6 if sys.platform == "darwin" else 1e3), 1)  # bytes on macOS, KB on Linux
    except (ImportError, OSError):
        return None


def _short(path: str) -> str:
    for marker in ("/src/apab/", "/site-packages/", "/lib/python"):
        i = path.find(marker)
        if i >= 0:
            return path[i + len(marker):]
    return path


# ------------------------------------------------------------------------------------- digest


def _norm(value: Any, base_ms: int, col: str) -> Any:
    if (isinstance(value, int) and not isinstance(value, bool) and value >= EPOCH_MIN_MS
            and (col.endswith("_ms") or col.endswith("_at"))):
        return value - base_ms
    if isinstance(value, float):
        return repr(value)
    return value


def digest(db_path: str | os.PathLike[str], base_ms: int,
           exclude: Mapping[str, frozenset[str]] | None = None) -> tuple[str, dict[str, int]]:
    """A hash of what ``observe.db`` recorded (:data:`DIGEST_TABLES`, rows sorted, epoch-ms times
    relative to ``base_ms``; without the ``exclude`` columns of a table) and the row count of each
    table."""
    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    try:
        h = hashlib.sha256()
        counts: dict[str, int] = {}
        have = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
        for table in DIGEST_TABLES:
            if table not in have:
                continue
            cur = conn.execute(f"SELECT * FROM {table}")  # noqa: S608 - fixed table names
            cols = [d[0] for d in cur.description]
            drop = (exclude or {}).get(table, frozenset())
            if WORKER_COLUMN in cols and conn.execute(
                    f"SELECT 1 FROM {table} WHERE {WORKER_COLUMN} IS NOT NULL LIMIT 1").fetchone() is None:  # noqa: S608
                drop = drop | {WORKER_COLUMN}  # one process: the schema-11 column says nothing (all NULL)
            keep = [i for i, c in enumerate(cols) if c not in drop]
            if drop:
                cols = [cols[i] for i in keep]
            rows = sorted(json.dumps([_norm(r[i], base_ms, c) for i, c in zip(keep, cols, strict=True)], default=str)
                          for r in cur.fetchall())
            counts[table] = len(rows)
            h.update(f"{table}:{','.join(cols)}\n".encode())
            for line in rows:
                h.update(line.encode())
                h.update(b"\n")
        return h.hexdigest(), counts
    finally:
        conn.close()


# ------------------------------------------------------------------------------------- archive


CONN_STRIDE = 100_000  # a worker file's connection c of worker w is replayed as connection (w + 1) x this + c
META_MERGE_MS = 120_000  # an archive of worker processes: each worker's first full meta within this of the first


def _first_meta(archive_dir: Path) -> tuple[int, dict[str, Any]]:
    """The recording's first full meta. An archive of worker processes has one per worker (each
    with its own relationships): their sections are merged (the settings are the first's)."""
    from apab.observe.archive import iter_records  # noqa: PLC0415

    found: dict[Any, dict[str, Any]] = {}
    t0: int | None = None
    for rec in iter_records(archive_dir, raw_frames=True):
        if t0 is not None and (rec["t"] > t0 + META_MERGE_MS or "w" not in rec):
            break
        if rec["k"] == "meta" and isinstance(rec.get("d"), dict) and rec["d"].get("full"):
            if t0 is None:
                t0 = int(rec["t"])
                if "w" not in rec:
                    return t0, rec["d"]  # one process
            found.setdefault(rec.get("w"), rec["d"])
    if t0 is None:
        raise ValueError(f"{archive_dir}: no full meta record (the settings and the universe of the recording)")
    metas = list(found.values())
    merged = dict(metas[0])
    for name in ("universe", "markets", "events", "market_info"):
        merged[name] = {k: v for m in metas for k, v in (m.get(name) or {}).items()}
    return t0, merged


def _conn(rec: Mapping[str, Any]) -> Any:
    """The record's connection id; in a worker's file (``"w"``) made distinct from every other
    process's (connection ids are per process)."""
    c, w = rec.get("c"), rec.get("w")
    if c is None or w is None:
        return c
    return (int(w) + 1) * CONN_STRIDE + int(c)


def replay_settings(meta: Mapping[str, Any], work_dir: Path, catalog: Path,
                    overrides: Mapping[str, Mapping[str, Any]] | None = None) -> Any:
    """The recording's settings (its meta record), with the data directory in ``work_dir``, the
    catalog ``catalog`` and archiving off."""
    from apab.config import GeneralSettings, Settings  # noqa: PLC0415

    recorded = dict(meta.get("settings") or {})
    sections: dict[str, Any] = {k: _known(Settings.model_fields[k].annotation, v) for k, v in recorded.items()
                                if isinstance(v, Mapping) and k in Settings.model_fields}
    sections.setdefault("observe", {})["archive"] = False
    for name, values in (overrides or {}).items():
        sections.setdefault(name, {}).update(values)
    return Settings(general=GeneralSettings(data_dir=str(work_dir), db_path=str(catalog), log_level="INFO"),
                    **sections)


def _known(model: Any, values: Mapping[str, Any]) -> dict[str, Any]:
    """``values`` without the keys ``model`` no longer has (a recording made by an older version:
    a setting removed since is dropped, logged), nested sections included."""
    fields = getattr(model, "model_fields", None)
    if fields is None:
        return dict(values)
    out: dict[str, Any] = {}
    for k, v in values.items():
        if k not in fields:
            log.warning("replay: the recording's setting %s.%s no longer exists: ignored", model.__name__, k)
            continue
        sub = fields[k].annotation
        out[k] = _known(sub, v) if isinstance(v, Mapping) and hasattr(sub, "model_fields") else v
    return out


def _rest_book(d: Mapping[str, Any], mono: float) -> Any:
    from apab.models import BookSnapshot, Level  # noqa: PLC0415

    return BookSnapshot(token_id=str(d["asset_id"]), bids=tuple(Level(float(p), float(s)) for p, s in d["bids"]),
                        asks=tuple(Level(float(p), float(s)) for p, s in d["asks"]),
                        exchange_ts_ms=d.get("timestamp"), received_mono=mono, tick_size=d.get("tick_size"),
                        min_order_size=d.get("min_order_size"), book_hash=d.get("hash"))


# ------------------------------------------------------------------------------------- the replay


class Replay:
    """One replay: build the runtime on the virtual clock, feed the archive, close, digest."""

    clock_class: type[VirtualClock] = VirtualClock  # (a real-time benchmark gives its own: backlog_bench)

    def __init__(self, archive_dir: str | os.PathLike[str], catalog: str | os.PathLike[str],
                 work_dir: str | os.PathLike[str], *, seconds: float | None = None,
                 overrides: Mapping[str, Mapping[str, Any]] | None = None, worker: tuple[int, int] | None = None):
        self.archive_dir = Path(archive_dir)
        # (i, K): replay what worker i of K would do (apab.observe.workers): the assignment of the
        # recording's universe is made as the coordinator makes it, and only the worker's tokens'
        # events reach its feed (frames filtered: the "filter" stage, harness cost, not the worker's)
        self.worker = worker
        self.mine: set[str] | None = None
        self.catalog = Path(catalog)
        self.work_dir = Path(work_dir)
        self.seconds = seconds
        self.overrides = overrides
        self.result = ReplayResult()

    # -------------------------------------------------------------- setup
    def _meta(self) -> tuple[int, dict[str, Any]]:
        """The recording's start and first full meta (a synthetic replay supplies its own)."""
        return _first_meta(self.archive_dir)

    def _build(self) -> None:
        from apab.observe.runtime import ObserveRuntime  # noqa: PLC0415
        from apab.polymarket.ws import MarketFeed  # noqa: PLC0415
        from apab.storage.db import Database  # noqa: PLC0415

        t0, meta = self._meta()
        self.meta_t = t0
        self.vc = vc = self.clock_class(t0)
        self.work_dir.mkdir(parents=True, exist_ok=True)
        for name in ("observe.db", "observe.db-wal", "observe.db-shm"):
            (self.work_dir / name).unlink(missing_ok=True)
        settings = self.settings = replay_settings(meta, self.work_dir, self.catalog, self.overrides)
        self.db = Database(self.catalog)
        pm = settings.polymarket
        box: dict[str, Any] = {}

        def feed_factory(store: Any, on_event: Callable[[dict], None]) -> Any:
            box["feed"] = MarketFeed(
                "wss://replay", store, max_assets_per_connection=max(2, int(pm.ws_max_assets_per_connection) // 2 * 2),
                ping_interval_s=pm.ws_ping_interval_s, pong_timeout_s=pm.ws_pong_timeout_s, on_event=on_event,
                max_feed_lag_ms=pm.max_feed_lag_ms, lag_recover_s=pm.feed_lag_recover_s,
                lag_recycle_s=pm.feed_lag_recycle_s, lag_window_s=pm.feed_lag_window_s,
                clock_interval_s=pm.clock_offset_interval_s, opens_per_s=pm.ws_opens_per_s,
                compact_below=pm.ws_compact_below, clock=vc.mono, wall_ms=vc.wall_float_ms, rand=lambda: 0.5,
                monitor_loop=False)
            return box["feed"]

        role = self._worker_role(settings, vc.wall_ms()) if self.worker is not None else None
        rt = self.rt = ObserveRuntime(settings, self.db, gamma=None, clob=_NoClob(), feed_factory=feed_factory,
                                      clock=vc.mono, wall_ms=vc.wall_ms, process_time=vc.process_time, role=role)
        rt._open_session()
        infos = {}
        for cid, rec in (meta.get("market_info") or {}).items():
            if isinstance(rec, Mapping) and "fetched_ms" in rec:
                record = rec.get("record")
                if isinstance(record, Mapping) and "error" in record and len(record) == 1:
                    continue
                infos[cid] = (rec["fetched_ms"], record, None)
        rt.market_info.load(infos)
        tokens = rt.load_relationships()
        if role is not None:
            self.mine = set(tokens)
        rt.feed = feed_factory(rt.store, rt._on_feed_event)
        rt.subscribed = set(tokens)
        rt._mark_dirty(rt.evaluators)
        self.feed = rt.feed
        if rt._ctl is not None:  # a constant cost: the controller's choices must not depend on this machine
            real = rt._ctl.evaluated
            rt._ctl.evaluated = lambda rid, _spent, now: real(rid, CONTROLLER_EVAL_S, now)
        recorded = {t for v in (meta.get("universe") or {}).values() for _a, cid in v.get("members", [])
                    for t in self._tokens_of(meta, cid)}
        self.result.universe = {"relationships": len(rt.evaluators), "tokens": len(tokens),
                                "recorded_relationships": len(meta.get("universe") or {}),
                                "recorded_tokens": len(recorded), "tokens_in_both": len(set(tokens) & recorded),
                                "same_relationships": len(set(rt.evaluators) & set(meta.get("universe") or {}))}
        self.shards: dict[int, Any] = {}
        self._route: dict[str, int] | None = None  # worker mode: token -> the worker's socket
        if role is not None:
            self._worker_sockets(rt, tokens)
        self.loop = asyncio.new_event_loop()
        start = vc.mono()
        cfg = settings.observe
        jobs = [
            _Job("tick", rt.tick_interval_s, 0.0, rt.tick),
            _Job("flush", rt.tick_interval_s, 0.0, self._flush),
            _Job("windows", rt.window_recheck_s, 0.0, lambda: self._sync(rt._recheck_windows())),
            _Job("delays", 0.02, 0.0, lambda: self._sync(rt.run_delay_rechecks())),
            _Job("health", 5.0, 0.0, lambda: self._sync(rt._check_health())),
            _Job("deferred", 0.02 if rt._min_interval_s > 0 else math.inf, 0.0,
                 lambda: self._sync(rt.release_deferred())),
            _Job("status", cfg.status_every_s, 0.0, self._status),
            _Job("lagcheck", pm.ws_ping_interval_s, 0.0, self._lag_check),
        ]
        if rt._ctl is not None:
            jobs.append(_Job("controller", rt._ctl.cfg.period_s, 0.0,
                             lambda: self.loop.run_until_complete(rt._ctl.period())))
        for j in jobs:
            j.due = start + j.interval_s
        self.jobs = [j for j in jobs if j.interval_s > 0 and math.isfinite(j.interval_s)]
        self.eval_due: float | None = None
        self.kind_of = {rid: str(ev.rel.kind) for rid, ev in {**rt.evaluators,
                                                              **(rt._ctl.held if rt._ctl else {})}.items()}

    def _worker_role(self, settings: Any, now_ms: int) -> Any:
        """As the coordinator does before starting worker i of K: session, universe, panel
        decisions and assignment written to the work directory's observe.db - in a process of
        its own, as the coordinator is (the whole universe's load is not the worker's memory)."""
        from apab.observe import gap  # noqa: PLC0415
        from apab.observe.mem_bench import _worker_role  # noqa: PLC0415
        from apab.observe.workers import WORKER_LP_FLOAT_MIN_BYTES  # noqa: PLC0415

        index, k = self.worker  # type: ignore[misc]
        gap.set_float_cache_bytes(max(WORKER_LP_FLOAT_MIN_BYTES, gap.LP_FLOAT_BYTES_DEFAULT / k))  # as a worker's
        role, info = _worker_role(settings, self.work_dir, index, k, now_ms)
        info.pop("session_id", None)
        self.result.assignment = info
        return role

    def _worker_sockets(self, rt: Any, tokens: Any) -> None:
        """Worker mode: the sockets a live worker opens - only its own tokens, in the order the
        runtime subscribes them (``_feed_tokens``), ``polymarket.tokens_per_socket`` per socket,
        all connected from the start. Each frame of the recording then reaches the socket of its
        token (:meth:`_split`), densely, as on a live worker's socket (the recording's own sockets
        carried every worker's tokens: a worker saw each of them with a share of its frames)."""
        feed, store, now = self.feed, rt.store, self.vc.mono()
        order = list(rt._feed_tokens(tokens))
        size = max(1, int(self.settings.polymarket.tokens_per_socket))
        self.mine = set(order)
        self._route = {}
        for n, i in enumerate(range(0, len(order), size)):
            assets = order[i:i + size]
            shard = self._shard(n)
            for tok in assets:
                shard.assets[tok] = None
                feed._shard_of[tok] = shard
                self._route[tok] = n
            store.join_feed_group(assets, shard)
            shard.last_frame_mono = now
            feed._reset_lag(shard)
            shard.connected = True
            shard.connected_at = now
            store.set_group_up(shard, True)
        self.result.assignment = {**(self.result.assignment or {}), "sockets": len(self.shards),
                                  "tokens_per_socket": size}

    def _split(self, text: str) -> list[tuple[int, str]]:
        """Worker mode: the frame as the worker's sockets receive it - only the events of its
        tokens, each on the socket of its token (an event over tokens of several sockets is split
        between them; a market-wide event goes to socket 0); empty when nothing is left."""
        route = self._route or {}
        if text[:1] not in ("[", "{"):
            return [(0, text)] if route else []
        try:
            data = json.loads(text)
        except ValueError:
            return [(0, text)] if route else []
        events = data if isinstance(data, list) else [data]
        out: dict[int, list[Any]] = {}
        for ev in events:
            if not isinstance(ev, dict):
                continue
            changes = ev.get("price_changes")
            if isinstance(changes, list):
                by: dict[int, list[Any]] = {}
                for c in changes:
                    if isinstance(c, dict) and (n := route.get(str(c.get("asset_id")))) is not None:
                        by.setdefault(n, []).append(c)
                for n, kept in by.items():
                    out.setdefault(n, []).append({**ev, "price_changes": kept})
            elif "asset_id" in ev:
                n = route.get(str(ev.get("asset_id")))
                if n is not None:
                    out.setdefault(n, []).append(ev)
            elif route:
                out.setdefault(0, []).append(ev)
        return [(n, json.dumps(evs if isinstance(data, list) or len(evs) > 1 else evs[0]))
                for n, evs in sorted(out.items())]

    @staticmethod
    def _tokens_of(meta: Mapping[str, Any], cid: str) -> tuple[str, ...]:
        m = (meta.get("markets") or {}).get(cid) or {}
        return tuple(t for t in (m.get("yes_token_id"), m.get("no_token_id")) if t)

    @staticmethod
    def _sync(coro: Any) -> None:
        """Run a coroutine that never suspends (the runtime's jobs without real awaits)."""
        try:
            coro.send(None)
        except StopIteration:
            return
        coro.close()
        raise RuntimeError("replay: a job suspended (it needs the event loop)")

    def _flush(self) -> None:
        store = self.rt.obs_store
        started = time.perf_counter()
        try:
            store.flush()
        except Exception:
            self.rt._error("observation store flush")
        self.rt.flush_s = time.perf_counter() - started
        self.rt.flush_s_max = max(self.rt.flush_s_max, self.rt.flush_s)

    def _status(self) -> None:
        pub = self.rt.status_publisher
        started = self.vc.mono()
        try:
            pub._complete_and_write(pub.snapshot())
        except Exception as exc:
            pub._failed(exc)
            return
        pub._done(started)

    def _lag_check(self) -> None:
        feed, now = self.feed, self.vc.mono()
        for shard in list(self.shards.values()):
            if shard.connected:
                feed._check_lag(shard, now)
        feed._roll()

    # -------------------------------------------------------------- feed records
    def _shard(self, index: int) -> Any:
        from apab.polymarket.ws import _Shard  # noqa: PLC0415

        shard = self.shards.get(index)
        if shard is None:
            shard = self.shards[index] = _Shard(index=index)
            self.feed._shards.append(shard)
        return shard

    def _record(self, rec: Mapping[str, Any]) -> None:
        kind, d, c = rec["k"], rec["d"], _conn(rec)
        feed, store = self.feed, self.rt.store
        if self._route is not None and kind in ("sub", "unsub", "open", "close"):
            return  # worker mode: the worker's own sockets (connected at the start), not the recording's
        if kind == "sub":
            if d.get("resync"):
                return  # membership unchanged; the fresh dump follows as frames
            shard = self._shard(int(c))
            assets = [str(t) for t in d.get("assets") or [] if self.mine is None or str(t) in self.mine]
            for t in assets:
                old = feed._shard_of.get(t)
                if old is not None and old is not shard:
                    old.assets.pop(t, None)
                shard.assets[t] = None
                feed._shard_of[t] = shard
            store.join_feed_group(assets, shard)
        elif kind == "unsub":
            if d.get("resync"):
                return
            shard = self._shard(int(c))
            tokens = [str(t) for t in d.get("assets") or []]
            for t in tokens:
                shard.assets.pop(t, None)
                shard.pending.pop(t, None)
                if feed._shard_of.get(t) is shard:
                    del feed._shard_of[t]
            if d.get("compact"):
                store.mark_feed_down(tokens)
            else:
                store.forget(tokens)
        elif kind == "open":
            shard = self._shard(int(c))
            shard.last_frame_mono = self.vc.mono()
            feed._reset_lag(shard)
            shard.connected = True
            shard.connected_at = self.vc.mono()
            store.set_group_up(shard, True)
        elif kind == "close":
            shard = self._shard(int(c))
            if shard.connected:
                feed._on_disconnect(shard)
                shard.reconnects += 1
        elif kind == "rest":
            from apab.runtime.core import apply_rest_book  # noqa: PLC0415

            if "same" in d:
                for token, ts, h, tick, mos in d["same"]:
                    held = store.get(str(token))
                    if held is None:
                        continue
                    book = _rest_book({"asset_id": token, "timestamp": ts, "hash": h, "tick_size": tick,
                                       "min_order_size": mos, "bids": [(lv.price, lv.size) for lv in held.bids],
                                       "asks": [(lv.price, lv.size) for lv in held.asks]}, self.vc.mono())
                    if str(token) in self.rt.subscribed:
                        apply_rest_book(store, book)
            elif str(d.get("asset_id")) in self.rt.subscribed:
                apply_rest_book(store, _rest_book(d, self.vc.mono()))

    # -------------------------------------------------------------- the evaluation pass
    def _eval_pass(self) -> None:
        """The live evaluation pass (``ObserveRuntime._eval_loop``): the dirty set taken at once,
        oldest first (:func:`apab.observe.eval_sched.eval_order`), each evaluated; no yield (work
        takes no virtual time, so no frame can arrive during the pass)."""
        from apab.observe.eval_sched import eval_order  # noqa: PLC0415

        rt = self.rt
        rt._wake.clear()
        dirty, rt._dirty = rt._dirty, set()
        rt.eval_backlog.add(len(dirty))
        r = self.result
        r.passes += 1
        r.pass_sizes.append(len(dirty))
        evals = r.evals
        kind_of = self.kind_of
        perf = time.perf_counter
        for rid in eval_order(dirty, rt._dirty_since):
            skips = rt.eval_skips
            t = perf()
            self._sync(rt.process_relationship(rid))
            spent = perf() - t
            if rt.eval_skips != skips:
                r.skips += 1
                r.skip_s += spent
            else:
                evals.setdefault(kind_of.get(rid, "?"), []).append(spent)

    def _advance(self, until_mono: float, stages: dict[str, float]) -> None:
        """Run every job and evaluation pass due up to ``until_mono``, in time order (jobs before
        the pass at the same instant, in a fixed order)."""
        perf = time.perf_counter
        rt = self.rt
        while True:
            if self.eval_due is None and rt._wake.is_set():
                self.eval_due = self.vc.mono() + rt.debounce_s
            job = min(self.jobs, key=lambda j: j.due)
            nxt = job.due
            if self.eval_due is not None and self.eval_due < nxt:
                nxt = self.eval_due
                job = None
            if nxt > until_mono:
                return
            self.vc.now_ms = max(self.vc.now_ms, self.vc.start_ms + math.ceil((nxt - 1000.0) * 1000.0 - 1e-6))
            t = perf()
            if job is None:
                self.eval_due = None
                self._eval_pass()
                stages["eval"] += perf() - t
            else:
                job.run()
                job.due += job.interval_s
                stages[job.name] += perf() - t

    def _n_evals(self) -> int:
        return sum(len(v) for v in self.result.evals.values())

    def _bucket(self, start_ms: int, frames: int, stages: Mapping[str, float], mark0: tuple) -> None:
        f0, e0, s0 = mark0
        d = {k: stages[k] - s0.get(k, 0.0) for k in stages}
        other = sum(v for k, v in d.items() if k not in ("feed", "eval", "read"))
        self.result.timeline.append([(start_ms - self.vc.start_ms) / 1000.0, frames - f0, self._n_evals() - e0,
                                     d["feed"], d["eval"], other, rss_mb()])

    def _records(self) -> Iterator[dict[str, Any]]:
        from apab.observe.archive import iter_records  # noqa: PLC0415

        end = None if self.seconds is None else self.meta_t + int(self.seconds * 1000)
        return iter_records(self.archive_dir, start_ms=self.meta_t, end_ms=end, raw_frames=True)

    def run(self) -> ReplayResult:
        self._build()
        r = self.result
        stages = dict.fromkeys(STAGES, 0.0)
        perf = time.perf_counter
        feed, vc, rt = self.feed, self.vc, self.rt
        process = feed._process_frame
        from apab.observe.cpu_ledger import LEDGER, diff  # noqa: PLC0415

        led0 = LEDGER.snapshot()
        from apab.arb.solver import SOLVE_STATS  # noqa: PLC0415

        solve0 = list(SOLVE_STATS)
        cpu0, wall0 = time.process_time(), perf()
        filter_s = 0.0
        it = self._records()
        frames = records = 0
        changes0 = rt.load.book_changes
        marks0 = rt.dirty_marks
        last_t = vc.now_ms
        bucket_start, next_bucket = vc.start_ms, vc.start_ms + int(BUCKET_S * 1000)
        mark0 = (0, 0, dict(stages))
        while True:
            t = perf()
            rec = next(it, None)
            stages["read"] += perf() - t
            if rec is None:
                break
            records += 1
            ts = int(rec["t"])
            if ts >= next_bucket:
                self._bucket(bucket_start, frames, stages, mark0)
                mark0 = (frames, self._n_evals(), dict(stages))
                while ts >= next_bucket:
                    bucket_start, next_bucket = next_bucket, next_bucket + int(BUCKET_S * 1000)
            if ts > vc.now_ms:
                self._advance(1000.0 + (ts - vc.start_ms) / 1000.0, stages)
                vc.now_ms = ts
            last_t = max(last_t, ts)
            kind = rec["k"]
            t = perf()
            if kind == "ws":
                d = rec["d"]
                text = d if isinstance(d, str) else json.dumps(d)
                if self._route is not None:  # worker mode: its tokens' events on its own sockets
                    parts = self._split(text)
                    filter_s += perf() - t
                    t = perf()
                    for index, part in parts:
                        process(self.shards[index], part)
                        frames += 1
                    stages["feed"] += perf() - t
                    continue
                c = _conn(rec)
                shard = self.shards.get(c) if c is not None else None
                if shard is None:
                    shard = self._shard(int(c or 0))
                process(shard, text)
                frames += 1
                stages["feed"] += perf() - t
            elif kind in ("sub", "unsub", "open", "close", "rest"):
                self._record(rec)
                stages["rest" if kind == "rest" else "feed"] += perf() - t
        self._advance(1000.0 + (last_t - vc.start_ms) / 1000.0 + rt.debounce_s, stages)
        self._bucket(bucket_start, frames, stages, mark0)
        # the CPU ledger: what the live loop's _read_loop / run_pass would have added (the replay
        # drives them itself), the synchronous flush, the archive reading; tick, status and the delay
        # rechecks the runtime times itself
        for name, key, n in (("frames", "feed", frames), ("evaluations", "eval", sum(r.pass_sizes)),
                             ("flush", "flush", 0), ("read", "read", records)):
            LEDGER.add(name, stages[key], n)
        r.cpu = diff(LEDGER.snapshot(), led0)
        plan_costs = getattr(rt.observer, "plan_costs", None)
        if callable(plan_costs):  # the plan solver's steps; the solver's own counters over this replay only
            plan = plan_costs(n=30)
            for i, key in enumerate(("lp_relax_n", "lp_relax_ms", "branch_bound_n", "branch_bound_ms",
                                     "rounding_resolves")):
                d = SOLVE_STATS[i] - solve0[i]
                plan[key] = round(d * 1000.0, 1) if key.endswith("_ms") else int(d)
            r.cpu["plan"] = plan
        t = perf()
        rt._close_session("duration")
        stages["close"] += perf() - t
        r.wall_s = perf() - wall0
        r.cpu_s = time.process_time() - cpu0
        r.frames, r.records = frames, records
        r.virtual_s = (last_t - vc.start_ms) / 1000.0
        r.stages = stages
        if self.mine is not None:
            r.stages = {**stages, "filter": filter_s}
        r.book_changes = rt.load.book_changes - changes0
        r.marks = rt.dirty_marks - marks0
        r.counters = rt.session_counters()
        self.loop.close()
        self.db.close()
        r.digest, r.counts = digest(rt.db_path, vc.start_ms)
        r.digest_states, _ = digest(rt.db_path, vc.start_ms, EVAL_COUNT_COLUMNS)
        return r


def measure_reloads(replay: Replay, n: int = 2) -> list[dict[str, float]]:
    """The 5-minute universe reload on the recording's universe, ``n`` times after the replay's
    start-up: ``prepare`` (a worker thread live, holding the GIL) and ``install`` (ON the event
    loop live), CPU seconds each."""
    replay._build()
    rt = replay.rt
    out = []
    for _ in range(n):
        t0 = time.process_time()
        prepared = rt._prepare(rt._wall_ms(), rt.market_info.records(), frozenset(rt._resolved))
        t1 = time.process_time()
        rt._install(prepared, rt._wall_ms())
        out.append({"prepare_s": round(t1 - t0, 3), "install_s": round(time.process_time() - t1, 3)})
    replay.loop.close()
    replay.db.close()
    return out


def run_replay(archive_dir: str | os.PathLike[str], catalog: str | os.PathLike[str],
               work_dir: str | os.PathLike[str], *, seconds: float | None = None,
               overrides: Mapping[str, Mapping[str, Any]] | None = None) -> ReplayResult:
    return Replay(archive_dir, catalog, work_dir, seconds=seconds, overrides=overrides).run()


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="python -m apab.observe.replay_bench", description=__doc__.split("\n\n")[0])
    p.add_argument("archive_dir")
    p.add_argument("catalog", help="a COPY of the catalog database (apab.db) of the recording")
    p.add_argument("work_dir", help="scratch data directory (its observe.db is replaced)")
    p.add_argument("--seconds", type=float, default=None, help="replay only the first N seconds of the recording")
    p.add_argument("--profile", default=None, help="write a cProfile of the replay here")
    p.add_argument("--sample", default=None, help="write a sampling profile (JSON: self / total share by function)")
    p.add_argument("--json", default=None, help="write the summary here")
    p.add_argument("--log", default=None, help="log file (default: <work_dir>/replay.log)")
    p.add_argument("--reload", action="store_true", help="measure the universe reload instead of replaying")
    p.add_argument("--worker", default=None, metavar="I/K",
                   help="replay what worker I of K worker processes would do (its share of the recording)")
    p.add_argument("--set", action="append", default=[], metavar="SECTION.KEY=JSON",
                   help="override a setting of the recording, e.g. observe.gap_lp=\"highs\" (repeatable)")
    args = p.parse_args(argv)
    if os.environ.get("PYTHONHASHSEED") != "0":  # string hashing decides set orders: fix it
        os.environ["PYTHONHASHSEED"] = "0"
        os.execv(sys.executable, [sys.executable, "-m", "apab.observe.replay_bench", *(argv or sys.argv[1:])])
    work = Path(args.work_dir)
    work.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(level=logging.INFO, filename=args.log or str(work / "replay.log"), filemode="w",
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    overrides: dict[str, dict[str, Any]] = {}
    for item in args.set:
        name, _, value = item.partition("=")
        section, _, key = name.partition(".")
        try:
            parsed = json.loads(value)
        except ValueError:
            parsed = value
        overrides.setdefault(section, {})[key] = parsed
    worker = None
    if args.worker:
        i, _, k = args.worker.partition("/")
        worker = (int(i), int(k))
    replay = Replay(args.archive_dir, args.catalog, work, seconds=args.seconds, overrides=overrides, worker=worker)
    if args.reload:
        print(json.dumps(measure_reloads(replay)))
        return 0
    if args.profile:
        import cProfile  # noqa: PLC0415

        prof = cProfile.Profile()
        prof.enable()
        res = replay.run()
        prof.disable()
        prof.dump_stats(args.profile)
    elif args.sample:
        sampler = StackSampler()
        sampler.start()
        try:
            res = replay.run()
        finally:
            sampler.stop()
        Path(args.sample).write_text(json.dumps({"samples": sampler.samples, "by_self": sampler.table(60),
                                                 "by_total": sorted(({"function": k, "total_pct": round(
                                                     100.0 * v / max(1, sampler.samples), 1)}
                                                     for k, v in sampler.total_counts.items()),
                                                     key=lambda r: -r["total_pct"])[:60],
                                                 "by_caller": sorted(({"pair": k, "self_pct": round(
                                                     100.0 * v / max(1, sampler.samples), 1)}
                                                     for k, v in sampler.pair_counts.items()),
                                                     key=lambda r: -r["self_pct"])[:60]}, indent=1) + "\n")
    else:
        res = replay.run()
    out = res.summary()
    text = json.dumps(out, indent=1, sort_keys=False)
    if args.json:
        Path(args.json).write_text(text + "\n")
    print(text)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
