"""Memory benchmark of ``apab observe`` without a recording: how much one process (the one
process, or worker I of K) holds once it follows its universe.

From a COPY of a catalog (apab.db) and the settings of a recording (its archive's meta record) or
the defaults: load the universe as ``apab observe`` does (``observe.max_markets`` given: with a
very large budget the whole market), build everything a worker builds at its start (session,
evaluators, observer: recorder, gap function, landscape, coverage, truth, virtual positions),
give every book one synthetic snapshot of realistic depth, evaluate every relationship once (and
a second time: the warm states), and report the resident memory after each stage. With
``--trace`` also ``tracemalloc`` by source file (slower; use it on a slice).

    python -m apab.observe.mem_bench CATALOG WORK [--max-markets N] [--worker I/K] [--depth 12]
           [--settings-from ARCHIVE] [--trace] [--set SECTION.KEY=JSON] [--json f]
    python -m apab.observe.mem_bench CATALOG WORK --coordinator [--reloads 20] [--max-markets N] [--set ...]

Nothing here uses the network: no CLOB records are fetched (the recording's, when the settings
come from an archive), no feed is connected (the books are put in the store directly).
"""

from __future__ import annotations

import argparse
import asyncio
import gc
import json
import logging
import os
import random
import sys
import time
from collections.abc import Mapping
from pathlib import Path
from typing import Any

log = logging.getLogger("apab.observe.mem_bench")

FAR_FUTURE_BUDGET = 10_000_000  # observe.max_markets for "the whole market"


def rss_mb() -> float | None:
    from apab.observe.status import memory_mb  # noqa: PLC0415

    return memory_mb().get("rss_mb")


class _NoClob:
    async def get_market_info(self, cid: str) -> None:  # noqa: ARG002
        return None

    async def get_books(self, tokens: Any) -> dict:  # noqa: ARG002
        return {}


def synthetic_book(rng: random.Random, depth: int) -> tuple[list[tuple[float, float]], list[tuple[float, float]],
                                                            list[tuple[float, float]], list[tuple[float, float]]]:
    """A market's two books (YES bids / asks, NO bids / asks) of ``depth`` levels a side, one cent
    apart around a random mid, the NO book the YES book's mirror (as the exchange shows them)."""
    mid = rng.randint(3, 97) / 100.0
    bid = round(mid - 0.01, 2)
    yes_bids = [(round(bid - i / 100.0, 2), float(rng.randint(5, 5000))) for i in range(depth) if bid - i / 100.0 > 0.0]
    yes_asks = [(round(mid + i / 100.0, 2), float(rng.randint(5, 5000))) for i in range(depth) if mid + i / 100.0 < 1.0]
    no_bids = [(round(1.0 - p, 2), s) for p, s in yes_asks]
    no_asks = [(round(1.0 - p, 2), s) for p, s in yes_bids]
    return yes_bids, yes_asks, no_bids, no_asks


def _settings(catalog: Path, work: Path, archive: Path | None, overrides: Mapping[str, Mapping[str, Any]]) -> Any:
    from apab.config import GeneralSettings, Settings  # noqa: PLC0415
    from apab.observe.replay_bench import _first_meta, replay_settings  # noqa: PLC0415

    if archive is not None:
        _t, meta = _first_meta(archive)
        return replay_settings(meta, work, catalog, overrides), meta
    sections: dict[str, Any] = {"observe": {"archive": False}}
    for name, values in overrides.items():
        sections.setdefault(name, {}).update(values)
    return Settings(general=GeneralSettings(data_dir=str(work), db_path=str(catalog)), **sections), {}


def coordinator_plan(settings_doc: Mapping[str, Any], work: str, k: int, now_ms: int) -> dict[str, Any]:
    """What the coordinator does before it starts its workers (session, universe, panel decisions,
    assignment written to ``work``/observe.db). Run in a process of its own
    (:func:`plan_in_child`): the whole universe's load must not count in a worker's memory."""
    from apab.config import Settings  # noqa: PLC0415
    from apab.observe.assignment import estimate_loads, plan  # noqa: PLC0415
    from apab.observe.panel import PanelRates, PanelState  # noqa: PLC0415
    from apab.observe.store import ObservationStore  # noqa: PLC0415
    from apab.observe.universe import select_universe  # noqa: PLC0415
    from apab.storage.db import Database  # noqa: PLC0415

    settings = Settings.model_validate(dict(settings_doc))
    obs = settings.observe
    db = Database(settings.general.db_path)
    store = ObservationStore(Path(work) / "observe.db", id_slot=0, id_stride=k + 1)
    state = None
    if obs.panel_rates:
        state = PanelState.from_stored(store.load_panel(), seed=obs.panel_seed)
        state.apply_config(PanelRates(obs.panel_rates), obs.panel_seed)
    sid = store.start_session(apab_version="bench", settings={"workers": {"count": k}}, started_ms=now_ms)
    u = select_universe(db, settings, now_ms, panel=state)
    rel_tokens = {e.relationship.id: [t for rm in e.relationship.markets if (m := u.markets.get(rm.condition_id))
                                      for t in (m.yes_token_id, m.no_token_id)] for e in u.entries}
    p = plan(rel_tokens, k, loads=estimate_loads(rel_tokens))
    if state is not None:
        rates, decisions = state.take_unsaved()
        store.save_panel(seed=state.seed, rates=rates, decisions=decisions, session_id=sid, now_ms=now_ms)
    strata = {e.relationship.id: e.stratum for e in u.entries}
    store.record_assignment(sid, now_ms, [{"relationship_id": r, "worker": w, "component": p.component_of[r],
                                           "stratum": strata.get(r), "reason": "start"}
                                          for r, w in sorted(p.worker_of.items())], {})
    store.close()
    db.close()
    return {"session_id": sid, "workers": k, "relationships": [len(p.of(i)) for i in range(k)],
            "load": [round(x, 1) for x in p.loads], "components": len(set(p.component_of.values())),
            "largest_component_load": round(max(p.component_load.values(), default=0.0), 1),
            "coordinator_rss_mb": rss_mb()}


def plan_in_child(settings: Any, work: Path, k: int, now_ms: int) -> dict[str, Any]:
    """:func:`coordinator_plan` in a spawned process (as the coordinator is one)."""
    import multiprocessing  # noqa: PLC0415

    with multiprocessing.get_context("spawn").Pool(1) as pool:
        return pool.apply(coordinator_plan, (settings.model_dump(mode="json"), str(work), k, now_ms))


def _worker_role(settings: Any, work: Path, index: int, k: int, now_ms: int) -> tuple[Any, dict[str, Any]]:
    """As the coordinator does before starting worker ``index`` of ``k`` (in another process)."""
    from apab.observe.workers import WorkerRole  # noqa: PLC0415

    info = plan_in_child(settings, work, k, now_ms)
    role = WorkerRole(index=index, count=k, session_id=int(info["session_id"]),
                      status_path=work / f"worker-{index}.json", settings=settings)
    return role, info


def component_sizes(rel_tokens: Mapping[str, list[str]]) -> dict[str, Any]:
    """The connected components of the token graph: how many, the largest ones (relationships,
    tokens) and their share of all tokens and relationships, and a histogram of sizes."""
    from apab.observe.assignment import components  # noqa: PLC0415

    comp = components(rel_tokens)
    rels: dict[str, int] = {}
    toks: dict[str, set[str]] = {}
    for rid, c in comp.items():
        rels[c] = rels.get(c, 0) + 1
        toks.setdefault(c, set()).update(rel_tokens[rid])
    n_tok = sum(len(t) for t in toks.values()) or 1
    order = sorted(rels, key=lambda c: (-len(toks[c]), c))
    hist: dict[str, int] = {}
    for c in rels:
        n = rels[c]
        b = "1" if n == 1 else "2-3" if n <= 3 else "4-10" if n <= 10 else "11-100" if n <= 100 else ">100"
        hist[b] = hist.get(b, 0) + 1
    return {"components": len(rels), "relationships": len(comp), "tokens": n_tok,
            "largest": [{"relationships": rels[c], "tokens": len(toks[c]),
                         "token_share": round(len(toks[c]) / n_tok, 4),
                         "relationship_share": round(rels[c] / max(1, len(comp)), 4)} for c in order[:5]],
            "histogram_relationships": hist}


def bench(catalog: str | os.PathLike[str], work_dir: str | os.PathLike[str], *, max_markets: int | None = None,
          worker: tuple[int, int] | None = None, depth: int = 12, archive: str | os.PathLike[str] | None = None,
          overrides: Mapping[str, Mapping[str, Any]] | None = None, trace: bool = False,
          seed: int = 0, reloads: int = 0) -> dict[str, Any]:
    """Run the benchmark (module docstring); returns the report."""
    stages: list[dict[str, Any]] = []

    def stage(name: str, **extra: Any) -> None:
        gc.collect()
        stages.append({"stage": name, "rss_mb": rss_mb(), "s": round(time.perf_counter() - t0, 1), **extra})
        log.info("mem_bench %s: %s MB", name, stages[-1]["rss_mb"])

    t0 = time.perf_counter()
    stage("python")
    if trace:
        import tracemalloc  # noqa: PLC0415

        tracemalloc.start(1)
    from apab.observe.runtime import ObserveRuntime  # noqa: PLC0415
    from apab.storage.db import Database  # noqa: PLC0415

    stage("imports", modules=len(sys.modules))
    work = Path(work_dir)
    work.mkdir(parents=True, exist_ok=True)
    for name in ("observe.db", "observe.db-wal", "observe.db-shm"):
        (work / name).unlink(missing_ok=True)
    ov: dict[str, dict[str, Any]] = {k: dict(v) for k, v in (overrides or {}).items()}
    if max_markets is not None:
        ov.setdefault("observe", {})["max_markets"] = int(max_markets)
    settings, meta = _settings(Path(catalog), work, Path(archive) if archive else None, ov)
    db = Database(catalog)
    now_ms = int(time.time() * 1000)
    role, assignment = (None, None)
    if worker is not None:
        role, assignment = _worker_role(settings, work, worker[0], worker[1], now_ms)
        gc.collect()
    rt = ObserveRuntime(settings, db, gamma=None, clob=_NoClob(), role=role)
    rt._open_session()
    infos = {}
    for cid, rec in (meta.get("market_info") or {}).items():
        if isinstance(rec, Mapping) and "fetched_ms" in rec and isinstance(rec.get("record"), Mapping) \
                and not ("error" in rec["record"] and len(rec["record"]) == 1):
            infos[cid] = (rec["fetched_ms"], rec["record"], None)
    rt.market_info.load(infos)
    stage("session")
    tokens = rt.load_relationships()
    rel_tokens = {rid: [t for m in ev.markets.values() for t in (m.yes_token_id, m.no_token_id)]
                  for rid, ev in rt.evaluators.items()}
    members = sorted(len(ev.markets) for ev in rt.evaluators.values())
    stage("universe", relationships=len(rt.evaluators), tokens=len(tokens),
          members_mean=round(sum(members) / max(1, len(members)), 2), members_max=members[-1] if members else 0)
    rng = random.Random(seed)
    loop = asyncio.new_event_loop()
    after_two: Any = None

    def fill_books() -> int:
        """One synthetic snapshot for every followed token without a book yet."""
        store, n = rt.store, 0
        for ev in rt.evaluators.values():
            for m in ev.markets.values():
                if store.get(m.yes_token_id) is None:
                    yb, ya, nb, na = synthetic_book(rng, depth)
                    store.apply_snapshot(m.yes_token_id, yb, ya)
                    store.apply_snapshot(m.no_token_id, nb, na)
                    n += 1
        rt.subscribed = set(tokens)
        store.mark_feed_alive(list(tokens))
        return n

    def evaluate_all() -> None:
        for rid in sorted(rt.evaluators):
            loop.run_until_complete(rt.process_relationship(rid, force=True))

    stage("books", markets=fill_books())
    t_eval = time.perf_counter()
    evaluate_all()
    eval1 = time.perf_counter() - t_eval
    stage("evaluated", eval_s=round(eval1, 1))
    evaluate_all()
    rt.tick()
    rt.obs_store.flush()
    stage("evaluated twice")
    ctl = rt._ctl
    for i in range(int(reloads)):  # what every observe.reload does (and the sweep's targets after it)
        tokens = rt.load_relationships()
        if ctl is not None:
            ctl._update_sweep()
        fill_books()
        evaluate_all()
        rt.tick()
        rt.obs_store.flush()
        stage(f"reload {i + 1}", relationships=len(rt.evaluators),
              held=len(ctl.held) if ctl is not None else None)
        if trace and i == 1:  # what the later reloads keep that the second did not
            import tracemalloc  # noqa: PLC0415

            after_two = tracemalloc.take_snapshot()
    trimmed = _malloc_trim()
    if trimmed:  # glibc: what the C heap holds free (a high-water mark of the load, fragmentation)
        stage("trimmed (glibc malloc_trim: the rest is live)")
    by_file = None
    report_growth: list[dict[str, Any]] | None = None
    if trace:
        import tracemalloc  # noqa: PLC0415

        snap = tracemalloc.take_snapshot()
        if reloads > 2:
            report_growth = [{"where": f"{_short(d.traceback[0].filename)}:{d.traceback[0].lineno}",
                              "mb": round(d.size_diff / 1e6, 2), "blocks": d.count_diff}
                             for d in snap.compare_to(after_two, "lineno")[:15]]
        stats = snap.statistics("filename")
        total = sum(s.size for s in stats)
        by_file = {"total_mb": round(total / 1e6, 1),
                   "files": [{"file": _short(s.traceback[0].filename), "mb": round(s.size / 1e6, 1),
                              "kb_per_relationship": round(s.size / 1e3 / max(1, len(rt.evaluators)), 2)}
                             for s in stats[:30]]}
        tracemalloc.stop()
    from apab.observe.status import memory_mb  # noqa: PLC0415

    report = {"catalog": str(catalog), "peak_rss_mb": memory_mb().get("peak_rss_mb"),
              "max_markets": int(settings.observe.max_markets), "worker": worker,
              "assignment": assignment, "depth": depth, "stages": stages, "by_file": by_file,
              "growth_after_reload_2": report_growth,
              "components": component_sizes(rel_tokens),
              "universe": rt.universe.counts() if rt.universe is not None else None,
              "per_relationship_kb": None}
    base = next(s["rss_mb"] for s in stages if s["stage"] == "session")
    end = next(s["rss_mb"] for s in stages if s["stage"] == "evaluated twice")
    if base is not None and end is not None and rt.evaluators:
        report["per_relationship_kb"] = round((end - base) * 1e3 / len(rt.evaluators), 1)
    loop.close()
    return report


def coordinator_reloads(catalog: str | os.PathLike[str], work_dir: str | os.PathLike[str], *,
                        max_markets: int | None = None, reloads: int = 20,
                        overrides: Mapping[str, Mapping[str, Any]] | None = None,
                        full_markets: bool = False) -> dict[str, Any]:
    """The coordinator's universe selection ``reloads`` times, as its reload does it (the panel
    state carried over, the previous universe alive until the new one replaces it, then
    ``release_free_memory``): resident memory and peak after each."""
    from apab.observe.panel import PanelRates, PanelState  # noqa: PLC0415
    from apab.observe.runtime import release_free_memory  # noqa: PLC0415
    from apab.observe.status import memory_mb  # noqa: PLC0415
    from apab.observe.universe import select_universe  # noqa: PLC0415
    from apab.storage.db import Database  # noqa: PLC0415

    ov: dict[str, dict[str, Any]] = {k: dict(v) for k, v in (overrides or {}).items()}
    if max_markets is not None:
        ov.setdefault("observe", {})["max_markets"] = int(max_markets)
    work = Path(work_dir)
    work.mkdir(parents=True, exist_ok=True)
    settings, _meta = _settings(Path(catalog), work, None, ov)
    obs = settings.observe
    db = Database(catalog)
    state = None
    if obs.panel_rates:
        state = PanelState(seed=obs.panel_seed)
        state.apply_config(PanelRates(obs.panel_rates), obs.panel_seed)
    now_ms = int(time.time() * 1000)
    rows: list[dict[str, Any]] = [{"reload": 0, "rss_mb": rss_mb()}]
    universe: Any = None
    for i in range(int(reloads)):
        t = time.perf_counter()
        u = select_universe(db, settings, now_ms + i * 300_000, panel=state, full_markets=full_markets)
        if state is not None:
            state.take_unsaved()
        s = round(time.perf_counter() - t, 1)
        universe = u
        del u
        release_free_memory()
        gc.collect()
        mem = memory_mb()
        rows.append({"reload": i + 1, "rss_mb": mem.get("rss_mb"), "peak_rss_mb": mem.get("peak_rss_mb"), "s": s,
                     "relationships": len(universe.entries), "markets": len(universe.markets)})
        log.info("coordinator reload %d: %s MB (peak %s)", i + 1, mem.get("rss_mb"), mem.get("peak_rss_mb"))
    db.close()
    return {"catalog": str(catalog), "max_markets": int(obs.max_markets), "panel": bool(obs.panel_rates),
            "reloads": rows}


def _malloc_trim() -> bool:
    """glibc only (Linux): give the C heap's free memory back; False elsewhere."""
    if not sys.platform.startswith("linux"):
        return False
    try:
        import ctypes  # noqa: PLC0415

        ctypes.CDLL("libc.so.6").malloc_trim(0)
        return True
    except (OSError, AttributeError):
        return False


def _short(path: str) -> str:
    for marker in ("/site-packages/", "/src/", "/lib/python"):
        if marker in path:
            return path.split(marker, 1)[1]
    return path


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="python -m apab.observe.mem_bench", description=__doc__.split("\n\n")[0])
    ap.add_argument("catalog", help="a COPY of a catalog database (apab.db)")
    ap.add_argument("work_dir", help="scratch data directory (its observe.db is replaced)")
    ap.add_argument("--max-markets", type=int, default=None,
                    help=f"observe.max_markets (default: the settings'; {FAR_FUTURE_BUDGET}: the whole market)")
    ap.add_argument("--worker", default=None, help="I/K: worker I of K worker processes")
    ap.add_argument("--depth", type=int, default=12, help="levels a side of the synthetic books")
    ap.add_argument("--settings-from", default=None, help="a raw-feed archive: its recording's settings")
    ap.add_argument("--trace", action="store_true", help="tracemalloc by source file (slower, more memory)")
    ap.add_argument("--set", action="append", default=[], metavar="SECTION.KEY=JSON")
    ap.add_argument("--reloads", type=int, default=0, help="then reload the universe this many times (RSS after each)")
    ap.add_argument("--coordinator", action="store_true",
                    help="only the coordinator's universe selection, --reloads times (default 20)")
    ap.add_argument("--json", default=None)
    a = ap.parse_args(argv)
    logging.basicConfig(level=logging.WARNING, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    log.setLevel(logging.INFO)
    overrides: dict[str, dict[str, Any]] = {}
    for item in a.set:
        key, _, value = item.partition("=")
        section, _, name = key.partition(".")
        overrides.setdefault(section, {})[name] = json.loads(value)
    worker = None
    if a.worker:
        i, _, k = a.worker.partition("/")
        worker = (int(i), int(k))
    if a.coordinator:
        rep = coordinator_reloads(a.catalog, a.work_dir, max_markets=a.max_markets, reloads=a.reloads or 20,
                                  overrides=overrides)
        text = json.dumps(rep, indent=1, default=str)
        if a.json:
            Path(a.json).write_text(text)
        print(text)
        return 0
    rep = bench(a.catalog, a.work_dir, max_markets=a.max_markets, worker=worker, depth=a.depth,
                archive=a.settings_from, overrides=overrides, trace=a.trace, reloads=a.reloads)
    text = json.dumps(rep, indent=1, default=str)
    if a.json:
        Path(a.json).write_text(text)
    print(text)
    return 0


if __name__ == "__main__":
    sys.exit(main())
