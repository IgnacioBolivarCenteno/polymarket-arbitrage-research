"""``apab daily``: the daily upkeep of a long observation run, as ONE command that is safe to repeat.

Steps, in this order, each timed, each allowed to fail without stopping the later ones:

* ``sync``   - catalog sync from Gamma, then the rules-change check (as ``apab catalog sync``);
* ``code``   - code-layer relationships, no model: negRisk partitions, code ladders, price links,
  number links (as ``apab discover negrisk|ladders|prices|numbers``);
* ``ship``   - ``apab archive ship`` to ``observe.archive_ship_to`` (skipped when unset); an
  unreachable destination is a warning, not a failure (nothing is deleted then);
* ``prune``  - ``apab archive prune``: shipped files older than ``observe.archive_keep_days``;
* ``llm``    - LAST before the report, so that the ship never waits for model calls: the
  discovery pass (``pipeline.run_discovery``, as ``apab discover llm``) under the
  profile of the config: only unseen (new or changed) groups, inside every configured cap
  (``max_llm_calls_per_run``, the cost caps, ``max_calls_per_window`` / ``window_hours``), under
  the discovery lock. A cap or a usage limit ends it cleanly (``stop_reason``, ``resume_after``):
  the rest waits for the next run. The code layer is not run a second time inside it when the
  ``code`` step just ran;
* ``verify`` - the nightly judge (``discovery.nightly_verify``, off by default;
  ``verify.judge_night``): decide-only verdicts on the observer's pending ``open`` / ``sample``
  requests, recorded in ``verification_results``; never a status, template or catalog change.
  Not a hold step: the reload hold ends when ``llm`` ends;
* ``report`` - counts: markets new / closed, groups proposed, calls made, relationships added by
  provenance, relationships whose markets all closed, bytes shipped / pruned, free disk.

Exit code 0 when every step ended ok / warning / skipped, 1 when a step failed, 2 when the run
could not start (another ``apab daily`` holds ``<data_dir>/daily.lock``, bad options), 3 when it
was stopped by a signal (SIGTERM / SIGHUP / SIGINT: the running step is interrupted - status
``stopped`` - the later ones are not run, the hold is removed and the record still written). A run is
appended to ``<data_dir>/observe/daily/<UTC date>.json`` and summarised in the catalog key
``discovery.last_run`` (the observer's status file and the dashboard show it). ``--dry-run`` says
what each step would do - for ``llm`` the plan and its calls - without model calls, network,
shipping, deleting or writing either record. The observer is never restarted: it picks new
relationships up at its first reload after the job - a real run with ``sync`` / ``code`` / ``llm``
holds the coordinator's periodic reloads while it runs (``reload_hold``, docs/daily.md), so the
night's changes restart workers for a move at most once.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import plistlib
import re
import shutil
import signal
import sys
import time
from collections import Counter
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Annotated, Any

import typer
from rich.console import Console
from rich.markup import escape
from rich.table import Table

from apab.config import Settings
from apab.discovery.runlock import DiscoveryBusy, DiscoveryLock, discovery_lock_path
from apab.observe.status import DISCOVERY_KV, JUDGE_OPEN_LABEL, observe_dir
from apab.storage.db import Database

log = logging.getLogger(__name__)

# The model step is LAST before the report: the ship must not wait for it (the receiving machine may
# be on for only part of the evening, and a night with many new events means an hour or more of
# model calls), and it never runs at the same time as the roll-off's deletes.
STEPS = ("sync", "code", "detail", "ship", "rolloff", "prune", "llm", "verify", "report")
EXIT_OK, EXIT_FAILED, EXIT_NOT_STARTED, EXIT_STOPPED = 0, 1, 2, 3
OK, WARNING, FAILED, SKIPPED = "ok", "warning", "failed", "skipped"
STOPPED = "stopped"  # the step a stop signal interrupted
STOP_SIGNALS = ("SIGTERM", "SIGHUP", "SIGINT")  # (those this platform has)
DAILY_LOCK_FILENAME = "daily.lock"  # in general.data_dir
DAILY_DIRNAME = "daily"  # in <data_dir>/observe
LAUNCHD_LABEL = "com.apab.daily"
# launchd starts agents with a bare PATH; the Claude Code CLI usually lives in one of these
LAUNCHD_PATH = "/opt/homebrew/bin:/usr/local/bin:{home}/.local/bin:/usr/bin:/bin:/usr/sbin:/sbin"
_LIVE_STATUSES = ("proposed", "verified", "active", "suspended")


class DailyBusy(RuntimeError):
    """Another ``apab daily`` holds the data directory's daily lock."""


class BackendRefused(RuntimeError):
    """The LLM backend cannot be used (billing guard, login, missing CLI)."""


class DailyStopped(BaseException):  # noqa: N818 - like KeyboardInterrupt: a step's ``except Exception`` lets it by
    """A stop signal arrived while a step ran: raised in the step, ends it (status ``stopped``)."""

    def __init__(self, signame: str):
        super().__init__(f"signal {signame}")
        self.signame = signame


class StopSignals:
    """SIGTERM / SIGHUP / SIGINT for the length of a run. The first one removes the reload hold at
    once (``on_stop``), then ends the running step: :class:`DailyStopped` raised where the step
    is (``armed``: only inside a step, never while the record is written), or, while the step
    runs an event loop (``task``), that loop's main task cancelled (a ``gather(...,
    return_exceptions=True)`` would swallow an exception raised in one of its tasks). Steps not
    begun yet are not run. Later signals are logged and ignored: the cleanup (child processes
    killed, transactions rolled back, locks released, the record written) runs to its end."""

    def __init__(self) -> None:
        self.signame: str | None = None
        self.ignored: list[str] = []
        self.armed = False
        self.task: Any = None  # (loop, task) while a step runs asyncio (_arun)
        self.on_stop: Callable[[], None] | None = None
        self._old: dict[int, Any] = {}

    def install(self) -> None:
        """Only from the main thread (Python's rule for signal handlers); elsewhere a no-op."""
        import threading  # noqa: PLC0415

        if threading.current_thread() is not threading.main_thread():
            return
        for name in STOP_SIGNALS:
            num = getattr(signal, name, None)
            if num is not None:
                self._old[num] = signal.signal(num, self._handle)

    def restore(self) -> None:
        for num, old in self._old.items():
            with contextlib.suppress(ValueError, TypeError, OSError):
                signal.signal(num, old if old is not None else signal.SIG_DFL)
        self._old.clear()

    def _handle(self, signum: int, frame: Any) -> None:
        name = signal.Signals(signum).name
        if self.signame is not None:
            self.ignored.append(name)
            log.warning("daily: %s while stopping: ignored (the job is cleaning up)", name)
            return
        self.signame = name
        log.warning("daily: %s: stopping (the running step is interrupted, the later ones are not run)", name)
        if self.on_stop is not None:
            with contextlib.suppress(Exception):
                self.on_stop()
        if self.task is not None:
            loop, task = self.task
            with contextlib.suppress(RuntimeError):  # (a loop that has just closed)
                loop.call_soon_threadsafe(task.cancel)  # (wakes the loop's select: the cancel runs at once)
            return
        if self.armed:
            self.armed = False
            raise DailyStopped(name)


@dataclass
class StepResult:
    name: str
    status: str = SKIPPED
    message: str = ""
    duration_s: float = 0.0
    summary: dict[str, Any] = field(default_factory=dict)

    def as_dict(self) -> dict[str, Any]:
        return {"status": self.status, "message": self.message, "duration_s": self.duration_s,
                "summary": self.summary}


@dataclass
class DailyContext:
    """What the steps share: the settings, the catalog, the options, the hooks (network, model,
    shipping - tests replace them) and the results of the steps run so far."""

    settings: Settings
    db: Database
    dry_run: bool = False
    gamma_factory: Callable[[Settings], Any] | None = None  # () -> a GammaClient (needs aclose())
    backend_factory: Callable[[Settings], Any] | None = None  # -> an LLMBackend, or None ("none")
    ship_fn: Callable[..., Any] | None = None  # apab.observe.archive_ship.ship
    prune_fn: Callable[..., Any] | None = None  # apab.observe.archive_ship.prune
    roll_fn: Callable[..., Any] | None = None  # apab.observe.detail.roll
    wait_lock_s: float = 0.0  # the discovery lock of the llm and verify steps
    release_hold: Callable[[], None] | None = None  # removes the reload hold (after the last hold step)
    stop: StopSignals | None = None  # the run's stop signals (run_daily); None: no signal handling
    results: dict[str, StepResult] = field(default_factory=dict)
    baseline: dict[str, Any] = field(default_factory=dict)


Step = Callable[[DailyContext], tuple[str, str, dict[str, Any]]]  # -> (status, message, summary)


# ------------------------------------------------------------------------------------ helpers


def daily_dir(settings: Settings) -> Path:
    return observe_dir(settings.general.data_dir) / DAILY_DIRNAME


def daily_lock_path(settings: Settings) -> Path:
    return Path(settings.general.data_dir) / DAILY_LOCK_FILENAME


def _market_counts(db: Database) -> dict[str, int]:
    row = db._query("SELECT COUNT(*) AS n, COALESCE(SUM(closed), 0) AS closed, "
                    "COALESCE(SUM(CASE WHEN active = 1 AND closed = 0 THEN 1 ELSE 0 END), 0) AS open FROM markets")[0]
    return {"markets": int(row["n"]), "closed": int(row["closed"]), "open": int(row["open"])}


def _relationship_ids(db: Database) -> set[str]:
    return {r["id"] for r in db._query("SELECT id FROM relationships")}


def relationships_all_closed(db: Database) -> int:
    """Relationships still counted (proposed / verified / active / suspended) whose member markets
    are all closed or gone from the catalog: they can no longer show anything."""
    marks = ",".join("?" * len(_LIVE_STATUSES))
    row = db._query(
        f"SELECT COUNT(*) AS n FROM relationships r WHERE r.status IN ({marks}) "
        "AND EXISTS (SELECT 1 FROM relationship_markets x WHERE x.relationship_id = r.id) "
        "AND NOT EXISTS (SELECT 1 FROM relationship_markets x JOIN markets m ON m.condition_id = x.condition_id "
        "WHERE x.relationship_id = r.id AND m.closed = 0 AND m.active = 1)", _LIVE_STATUSES)[0]
    return int(row["n"])


def _free_bytes(path: Path) -> int | None:
    p = path
    while not p.exists() and p != p.parent:
        p = p.parent
    try:
        return int(shutil.disk_usage(p).free)
    except OSError:
        return None


def _archive_dir(settings: Settings) -> Path:
    from apab.observe.archive import archive_directory  # noqa: PLC0415

    return archive_directory(settings)


def _arun(ctx: DailyContext, coro: Any) -> Any:
    """``asyncio.run(coro)`` whose main task a stop signal cancels (:class:`StopSignals`): the
    cancellation reaches every task it awaits (a model call's ``claude`` child is killed) and
    raises CancelledError out of the step."""
    stop = ctx.stop

    async def main() -> Any:
        if stop is not None:
            stop.task = (asyncio.get_running_loop(), asyncio.current_task())
        try:
            if stop is not None and stop.signame is not None:  # the signal came as the loop started
                raise DailyStopped(stop.signame)
            return await coro
        finally:
            if stop is not None:
                stop.task = None

    try:
        return asyncio.run(main())
    finally:
        with contextlib.suppress(Exception):
            coro.close()  # (never awaited when the signal came first: no "never awaited" warning)


def _now_iso() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


# -------------------------------------------------------------------------------------- steps


def step_sync(ctx: DailyContext) -> tuple[str, str, dict[str, Any]]:
    from apab.discovery.catalog import sync_catalog  # noqa: PLC0415
    from apab.discovery.pipeline import RulesCheckNotSaved, check_rules_changes  # noqa: PLC0415

    if ctx.dry_run:
        counts = {k: ctx.baseline[k] for k in ("markets", "closed", "open") if k in ctx.baseline}
        return SKIPPED, "dry run: would sync the catalog from Gamma and check rules changes", counts
    if ctx.gamma_factory is None:
        return FAILED, "no Gamma client", {}

    async def go() -> Any:
        gamma = ctx.gamma_factory(ctx.settings)  # type: ignore[misc]
        try:
            return await sync_catalog(ctx.db, gamma,
                                      clarifications_budget_s=ctx.settings.discovery.clarifications_budget_s)
        finally:
            await gamma.aclose()

    stats = _arun(ctx, go())
    after = _market_counts(ctx.db)
    out: dict[str, Any] = {
        "events": stats.events, "markets": stats.markets, "retired_markets": stats.retired_markets,
        "complete": stats.complete, "errors": [str(e)[:300] for e in stats.errors[:5]],
        "markets_new": after["markets"] - ctx.baseline.get("markets", after["markets"]),
        "markets_closed": after["closed"] - ctx.baseline.get("closed", after["closed"]),
        "markets_open": after["open"]}
    if stats.clarifications is not None:  # checked, not fetched by reason, how far behind the checks are
        out["clarifications"] = stats.clarifications.summary()
    if stats.errors and stats.events == 0:
        return FAILED, f"catalog sync failed: {stats.errors[0]}", out
    clarified = stats.clarifications is not None and bool(stats.clarifications.changed)
    if stats.events or clarified:
        try:
            out["rules_changed"] = len(check_rules_changes(ctx.db, ctx.settings.strategy.max_states))
        except RulesCheckNotSaved as exc:
            out["rules_changed"] = len(exc.suspended)
            return WARNING, str(exc), out
    if stats.errors:
        return WARNING, f"catalog sync incomplete: {stats.errors[0]}", out
    return OK, f"{stats.events} events, {out['markets_new']} new markets, {out['markets_closed']} closed", out


def step_code(ctx: DailyContext) -> tuple[str, str, dict[str, Any]]:
    from apab.discovery.ladders import build_code_ladders  # noqa: PLC0415
    from apab.discovery.negrisk import build_negrisk_relationships  # noqa: PLC0415
    from apab.discovery.numbers import build_number_links  # noqa: PLC0415
    from apab.discovery.prices import build_price_links  # noqa: PLC0415

    d = ctx.settings.discovery
    out: dict[str, Any] = {}
    errors: list[str] = []
    if ctx.dry_run:
        out["negrisk_events_open"] = sum(1 for e in ctx.db.list_events(active_only=False, neg_risk=True)
                                         if not e.closed)
    else:
        out["negrisk_saved"] = len(build_negrisk_relationships(ctx.db, ctx.settings))
    for name, enabled, build in (("ladders", d.code_ladders, build_code_ladders),
                                 ("price_links", d.code_price_links, build_price_links),
                                 ("number_links", d.code_number_links, build_number_links)):
        if not enabled:
            continue
        rep = build(ctx.db, ctx.settings, dry_run=ctx.dry_run)
        out[name] = {"relationships": rep.relationships, "saved": rep.saved, "reproposed": rep.reproposed,
                     "duplicates": rep.duplicates, "check_failed": rep.check_failed}
        errors += [str(e)[:300] for e in rep.errors]
    saved = sum(v["saved"] + v["reproposed"] for v in out.values() if isinstance(v, dict))
    verb = "would be saved" if ctx.dry_run else "saved"
    message = f"code layer: {saved} relationship(s) {verb}"
    if errors:
        out["errors"] = errors[:5]
        return WARNING, f"{message}; {len(errors)} error(s): {errors[0]}", out
    return OK, message, out


def _last_ids(db: Database) -> tuple[int, int]:
    """The last llm_calls id and proposer_events id: what is recorded after them is new."""
    row = db._query("SELECT (SELECT COALESCE(MAX(id), 0) FROM llm_calls) AS calls, "
                    "(SELECT COALESCE(MAX(id), 0) FROM proposer_events) AS events")[0]
    return int(row["calls"]), int(row["events"])


def _catalog_since(db: Database, last: tuple[int, int], relationship_ids: set[str]) -> dict[str, int]:
    """What the catalog shows was recorded after ``last`` (``_last_ids``) and the relationship ids
    then: model calls, proposer events (groups asked), new relationships. Every process's rows
    count (a ``apab discover verify`` meanwhile included)."""
    row = db._query("SELECT (SELECT COUNT(*) FROM llm_calls WHERE id > ?) AS calls, "
                    "(SELECT COUNT(*) FROM proposer_events WHERE id > ?) AS events", last)[0]
    return {"calls": int(row["calls"]), "groups": int(row["events"]),
            "new_relationships": len(_relationship_ids(db) - relationship_ids)}


def step_llm(ctx: DailyContext) -> tuple[str, str, dict[str, Any]]:
    from apab.discovery.pipeline import DiscoveryReport, run_discovery, run_summary  # noqa: PLC0415
    from apab.discovery.plan import discovery_plan  # noqa: PLC0415

    settings = ctx.settings
    d = settings.discovery
    legacy = " (profile legacy: not the measured protocol)" if d.profile == "legacy" else ""
    if d.llm_backend == "none":
        return SKIPPED, "discovery.llm_backend is 'none'", {}
    if ctx.dry_run:
        plan = discovery_plan(ctx.db, settings)
        calls = int(plan.get("remaining_calls") or 0)
        limit = min(calls, d.max_llm_calls_per_run)
        window = plan.get("window")
        if isinstance(window, Mapping):
            limit = min(limit, max(0, int(window["max_calls_per_window"]) - int(window["calls_in_window_now"])))
        plan["calls_this_run_at_most"] = limit
        return SKIPPED, (f"dry run: {calls} call(s) left in the pass, at most {limit} in this run (caps and call "
                         f"window); profile {d.profile}{legacy}"), {"plan": plan}
    if ctx.backend_factory is None:
        return FAILED, "no LLM backend", {}
    try:
        backend = ctx.backend_factory(settings)
    except BackendRefused as exc:
        return FAILED, str(exc), {}
    if backend is None:
        return SKIPPED, "LLM backend is 'none'", {}
    if ctx.results.get("code") is not None and ctx.results["code"].status in (OK, WARNING):
        # the code step just ran the code layer: run_discovery would only find duplicates again
        settings = settings.model_copy(update={"discovery": d.model_copy(update={
            "code_ladders": False, "code_price_links": False, "code_number_links": False})})
    lock = DiscoveryLock(discovery_lock_path(settings.general.data_dir))
    try:
        lock.acquire(ctx.wait_lock_s)
    except (DiscoveryBusy, OSError) as exc:
        return FAILED, str(exc), {}

    report = DiscoveryReport(profile=d.profile)  # kept when the run raises: it says what was done

    async def go() -> Any:
        gamma = ctx.gamma_factory(settings) if ctx.gamma_factory is not None else None
        try:
            return await run_discovery(ctx.db, settings, backend, gamma=gamma, screen=True, report=report)
        finally:
            if gamma is not None:
                await gamma.aclose()

    before, before_ids = _last_ids(ctx.db), _relationship_ids(ctx.db)
    try:
        report = _arun(ctx, go())
    except Exception as exc:  # noqa: BLE001 - FAILED, but saying what was done up to there
        log.exception("daily: the discovery pass raised")
        return _failed_llm(ctx, report, exc, before, before_ids, legacy)
    finally:
        lock.release()
    summary = run_summary(report)
    calls, rels = summary["calls"], summary["relationships"]
    message = (f"{summary['groups']['analysed']} group(s), {calls['made']} call(s), {rels['new']} new "
               f"relationship(s); ")
    if report.stop_reason:
        message += f"stopped: {report.stop_reason}" + (f", resume after {report.resume_after}"
                                                       if report.resume_after else "") + " (the rest waits)"
    else:
        message += "every unseen group done"
    return (WARNING if report.errors else OK), message + legacy, summary


def _failed_llm(ctx: DailyContext, report: Any, exc: BaseException, before: tuple[int, int],
                before_ids: set[str], legacy: str) -> tuple[str, str, dict[str, Any]]:
    """The llm step's result when ``run_discovery`` raised: FAILED, with the run's summary as far
    as its report got, each count raised to what the catalog recorded since the step began
    (``catalog``: a report that lost track never hides calls made)."""
    from apab.discovery.pipeline import run_summary  # noqa: PLC0415

    summary = run_summary(report)
    catalog = _catalog_since(ctx.db, before, before_ids)
    summary["catalog"] = catalog
    summary["failed"] = f"{type(exc).__name__}: {exc}"[:500]
    calls, groups, rels = summary["calls"], summary["groups"], summary["relationships"]
    calls["made"] = max(int(calls.get("made") or 0), catalog["calls"])
    groups["analysed"] = max(int(groups.get("analysed") or 0), catalog["groups"])
    rels["new"] = max(int(rels.get("new") or 0), catalog["new_relationships"])
    message = (f"{type(exc).__name__}: {exc}"[:300] + f" - after {groups['analysed']} group(s), {calls['made']} "
               f"call(s), {rels['new']} new relationship(s)")
    return FAILED, message + legacy, summary


def step_verify(ctx: DailyContext) -> tuple[str, str, dict[str, Any]]:
    """The nightly judge (``verify.judge_night``): after ``llm``, outside the reload hold."""
    from apab.discovery.pipeline import STOP_COST_CAP, STOP_USAGE_LIMIT, STOP_WINDOW  # noqa: PLC0415
    from apab.discovery.verify import NightRefused, NightReport, judge_night  # noqa: PLC0415

    settings = ctx.settings
    d = settings.discovery
    off = "" if d.nightly_verify else "discovery.nightly_verify is off"
    if off and not ctx.dry_run:
        return SKIPPED, off, {}
    if d.verify_requests_change_status:
        refused = ("refused: discovery.verify_requests_change_status is true, and the nightly judge never changes a "
                   "status (set it to false)")
        return (SKIPPED, f"{off}; {refused}", {}) if off else (FAILED, refused, {})
    if d.llm_backend == "none":
        return SKIPPED, "discovery.llm_backend is 'none'", {}
    path = _observe_db(settings)
    if not path.is_file():
        return SKIPPED, f"no {path}", {}
    report = NightReport()
    if ctx.dry_run:
        _arun(ctx, judge_night(ctx.db, settings, None, observe_db=path, dry_run=True, report=report))
        return SKIPPED, (f"{off}; " if off else "") + report.line(), report.summary()
    if ctx.backend_factory is None:
        return FAILED, "no LLM backend", {}
    try:
        backend = ctx.backend_factory(settings)
    except BackendRefused as exc:
        return FAILED, str(exc), {}
    if backend is None:
        return SKIPPED, "LLM backend is 'none'", {}
    lock = DiscoveryLock(discovery_lock_path(settings.general.data_dir))
    try:
        _arun(ctx, judge_night(ctx.db, settings, backend, observe_db=path, lock=lock, wait_lock_s=ctx.wait_lock_s,
                               report=report))
    except NightRefused as exc:
        return FAILED, str(exc), {}
    except (DiscoveryBusy, OSError) as exc:
        return FAILED, str(exc), report.summary()
    summary = report.summary()
    message = report.line()
    if report.stopped == STOP_USAGE_LIMIT:
        return WARNING, f"usage limit, {report.left()} left (pending until a later night); {message}", summary
    if report.stopped in (STOP_COST_CAP, STOP_WINDOW) or report.stopped not in ("done", "cap", "time"):
        return WARNING, f"{report.stop_detail or report.stopped}, {report.left()} left; {message}", summary
    return (WARNING if report.errors or report.observe_error else OK), message, summary


def step_ship(ctx: DailyContext) -> tuple[str, str, dict[str, Any]]:
    from apab.observe import archive_ship  # noqa: PLC0415

    dest = str(ctx.settings.observe.archive_ship_to or "").strip()
    if not dest:
        return SKIPPED, "observe.archive_ship_to is not set", {}
    root = _archive_dir(ctx.settings)
    if not root.is_dir():
        return SKIPPED, f"no archive at {root}", {}
    if ctx.dry_run:
        from apab.observe.archive import GB  # noqa: PLC0415

        obs = ctx.settings.observe
        s = archive_ship.status(root, max_bytes=obs.archive_max_gb * GB, min_free_bytes=obs.archive_min_free_gb * GB,
                                keep_days=obs.archive_keep_days)
        unshipped = s.get("unshipped") or {}
        return SKIPPED, f"dry run: {unshipped.get('files', 0)} unshipped file(s) would be shipped to {dest}", {
            "dest": dest, "unshipped": unshipped}
    ship = ctx.ship_fn or archive_ship.ship
    try:
        res = ship(root, dest)
    except archive_ship.ShipError as exc:
        return FAILED, f"archive ship: {exc}", {"dest": dest}
    out = {"dest": dest, "files": len(res.shipped), "bytes_shipped": res.bytes, "already": len(res.already),
           "failed": len(res.failed), "pending": res.pending, "unreachable": res.unreachable}
    if res.unreachable is not None:
        return WARNING, f"destination unreachable: {res.unreachable}; {res.pending} file(s) wait, nothing deleted", out
    if res.failed:
        return FAILED, f"{len(res.failed)} file(s) failed: {res.failed[0].get('error')}", out
    return OK, f"{len(res.shipped)} file(s), {res.bytes} bytes shipped and verified", out


def _observe_db(settings: Settings) -> Path:
    return Path(settings.general.data_dir) / "observe.db"


def _roll(ctx: DailyContext, *, export: bool) -> tuple[str, str, dict[str, Any]]:
    from apab.observe import detail  # noqa: PLC0415

    db = _observe_db(ctx.settings)
    if not db.exists():
        return SKIPPED, f"no {db}", {}
    root = _archive_dir(ctx.settings)
    root.mkdir(parents=True, exist_ok=True)
    days = float(ctx.settings.observe.db_detail_keep_days)
    fn = ctx.roll_fn or detail.roll
    res = fn(db, root, keep_days=days, export=export, delete=not export, dry_run=ctx.dry_run)
    out = {"keep_days": days, "exported": len(res["exported"]), "would_export": len(res["would_export"]),
           "deleted_files": len(res["deleted"]), "deleted_rows": sum(int(d.get("rows") or 0) for d in res["deleted"]),
           "waiting": len(res["waiting"]), "errors": res["errors"], "lock_hold_ms_max": res["lock_hold_ms_max"]}
    if not export:  # how the delete went, per file (a slow night: many small transactions, holds over the target)
        out.update({k: res[k] for k in ("delete_transactions", "lock_hold_ms_median", "holds_over_target") if k in res})
        out["files"] = list(res.get("delete_files") or [])
    if res["errors"]:
        return FAILED, f"{len(res['errors'])} error(s): {res['errors'][0].get('error')}", out
    if export:
        if ctx.dry_run:
            return SKIPPED, f"dry run: would export {len(res['would_export'])} day(s)", out
        return OK, (f"{len(res['exported'])} day(s) of observe.db detail older than {days:g} day(s) written to files "
                    "(shipped by the ship step)"), out
    if res["waiting"] and not ctx.dry_run:
        return WARNING, (f"{out['deleted_rows']} rows of {len(res['deleted'])} shipped file(s) deleted from observe.db; "
                         f"{len(res['waiting'])} file(s) wait for a verified ship (their rows stay)"), out
    return (SKIPPED if ctx.dry_run else OK), (f"{out['deleted_rows']} rows of {len(res['deleted'])} shipped and verified "
                                              "file(s) deleted from observe.db"), out


def step_detail(ctx: DailyContext) -> tuple[str, str, dict[str, Any]]:
    """Before the ship: observe.db's detail of closed days older than db_detail_keep_days to files."""
    return _roll(ctx, export=True)


def step_rolloff(ctx: DailyContext) -> tuple[str, str, dict[str, Any]]:
    """After the ship: delete from observe.db the rows of every detail file shipped and verified."""
    return _roll(ctx, export=False)


def step_prune(ctx: DailyContext) -> tuple[str, str, dict[str, Any]]:
    from apab.observe import archive_ship  # noqa: PLC0415

    root = _archive_dir(ctx.settings)
    if not root.is_dir():
        return SKIPPED, f"no archive at {root}", {}
    days = float(ctx.settings.observe.archive_keep_days)
    prune = ctx.prune_fn or archive_ship.prune
    res = prune(root, days, dry_run=ctx.dry_run)
    out = {"files": len(res.deleted), "bytes_pruned": res.bytes, "kept_unshipped": len(res.kept_unshipped),
           "keep_days": days}
    verb = "would delete" if ctx.dry_run else "deleted"
    status = SKIPPED if ctx.dry_run else OK
    return status, f"{verb} {len(res.deleted)} shipped file(s) older than {days:g} day(s) ({res.bytes} bytes)", out


def _calls_made(ctx: DailyContext, llm_summary: Mapping[str, Any]) -> int:
    """The model calls of this run: the llm step's summary, else (a step that raised without one)
    the calls recorded in the catalog since the run started."""
    made = (llm_summary.get("calls") or {}).get("made")
    if made is not None or ctx.dry_run or "last_ids" not in ctx.baseline:
        return int(made or 0)
    llm = ctx.results.get("llm")
    if llm is None or llm.status != FAILED:
        return 0
    return _catalog_since(ctx.db, ctx.baseline["last_ids"], set())["calls"]


def step_report(ctx: DailyContext) -> tuple[str, str, dict[str, Any]]:
    now = _market_counts(ctx.db)
    base = ctx.baseline
    llm = ctx.results.get("llm")
    llm_summary = llm.summary if llm is not None else {}
    new_ids = _relationship_ids(ctx.db) - set(base.get("relationship_ids", ()))
    by_label: Counter[str] = Counter()
    if new_ids:
        for entry in ctx.db.provenance_summary(new_ids).values():
            by_label[str(entry.get("label") or "none")] += 1
    ship = ctx.results.get("ship")
    prune = ctx.results.get("prune")
    data_dir = Path(ctx.settings.general.data_dir)
    out: dict[str, Any] = {
        "markets_new": now["markets"] - base.get("markets", now["markets"]),
        "markets_closed": now["closed"] - base.get("closed", now["closed"]),
        "markets_open": now["open"],
        "groups_proposed": (llm_summary.get("groups") or {}).get("analysed", 0),
        "calls_made": _calls_made(ctx, llm_summary),
        "relationships_added": len(new_ids),
        "relationships_added_by_provenance": dict(sorted(by_label.items())),
        "relationships_all_markets_closed": relationships_all_closed(ctx.db),
        "bytes_shipped": (ship.summary.get("bytes_shipped", 0) if ship is not None else 0),
        "bytes_pruned": (prune.summary.get("bytes_pruned", 0) if prune is not None and not ctx.dry_run else 0),
        "free_disk_bytes": _free_bytes(data_dir),
        "free_disk_archive_bytes": _free_bytes(_archive_dir(ctx.settings)),
    }
    try:
        day_judge = day_judge_report(ctx.db, int(time.time() * 1000), enabled=ctx.settings.discovery.judge_open)
    except Exception as exc:  # noqa: BLE001 - the report's other counts stand
        day_judge = {"error": f"{type(exc).__name__}: {exc}"[:300]} if ctx.settings.discovery.judge_open else None
    if day_judge is not None:  # (none when the judge on the first window is off and judged nothing lately)
        out["day_judge"] = day_judge
    return OK, (f"{out['markets_new']} new / {out['markets_closed']} closed markets, {out['relationships_added']} new "
                f"relationship(s), {out['calls_made']} call(s)"), out


DAY_MS = 86_400_000
DAY_JUDGE_SOURCE = "open_day"  # = apab.discovery.judge_open.SOURCE: the day judge's rows' source_trigger


def day_judge_counts(db: Database, start_ms: int, end_ms: int) -> dict[str, Any]:
    """The judge on the first window's judgements answered in [start_ms, end_ms) (its own rows,
    ``source_trigger = 'open_day'``, with model calls): relationships judged, calls, verdicts and
    the median delay from the request to the verdict."""
    rows = [r for r in db.source_rows_since(start_ms, DAY_JUDGE_SOURCE) if int(r["done_ms"]) < end_ms]
    verdicts = Counter(str(r.get("verdict")) for r in rows)
    delays = sorted(int(r["done_ms"]) - int(r["requested_ms"]) for r in rows if r.get("requested_ms") is not None)
    mid = len(delays) // 2
    median = None if not delays else (delays[mid] if len(delays) % 2 else (delays[mid - 1] + delays[mid]) / 2.0)
    return {"judged": len({(r["rid"], r.get("def_hash")) for r in rows}),
            "calls": sum(int(r.get("calls") or 0) for r in rows),
            "valid": verdicts.get("valid", 0), "invalid": verdicts.get("invalid", 0),
            "uncertain": verdicts.get("uncertain", 0),
            "delay_s_median": None if median is None else round(median / 1000.0, 1)}


def day_judge_report(db: Database, now_ms: int, *, enabled: bool) -> dict[str, Any] | None:
    """The report's line on the judge on the first window: the last whole UTC day and the UTC day
    so far (the job runs early in a UTC day). None when the judge is off and has no rows in that
    time: the report is then as it was before the judge."""
    today = now_ms - now_ms % DAY_MS
    yesterday = today - DAY_MS
    whole = day_judge_counts(db, yesterday, today)
    so_far = day_judge_counts(db, today, now_ms + 1)
    if not enabled and not whole["judged"] and not so_far["judged"]:
        return None
    day = datetime.fromtimestamp(yesterday / 1000.0, tz=UTC).strftime("%Y-%m-%d")
    return {"utc_day": day, **whole,
            "today_so_far": {"utc_day": datetime.fromtimestamp(today / 1000.0, tz=UTC).strftime("%Y-%m-%d"), **so_far}}


STEP_FUNCTIONS: dict[str, Step] = {"sync": step_sync, "code": step_code, "llm": step_llm, "verify": step_verify,
                                   "detail": step_detail,
                                   "rolloff": step_rolloff, "ship": step_ship,
                                   "prune": step_prune, "report": step_report}


# ------------------------------------------------------------------------------------ the run


def parse_steps(only: str | None, skip: str | None) -> list[str]:
    """The steps to run, in the fixed order. Raises ValueError on an unknown name."""
    def names(text: str | None) -> list[str]:
        out = [s.strip() for s in (text or "").split(",") if s.strip()]
        bad = [s for s in out if s not in STEPS]
        if bad:
            raise ValueError(f"unknown step(s) {', '.join(bad)}; steps are {', '.join(STEPS)}")
        return out

    chosen = names(only) or list(STEPS)
    dropped = set(names(skip))
    return [s for s in STEPS if s in chosen and s not in dropped]


def run_steps(ctx: DailyContext, selected: Sequence[str],
              functions: Mapping[str, Step] | None = None) -> dict[str, StepResult]:
    """Run the selected steps in the fixed order; a step that raises or fails does not stop the
    later ones. Steps not selected are reported as skipped."""
    functions = functions or STEP_FUNCTIONS
    stop = ctx.stop
    last_hold = next((s for s in reversed(STEPS) if s in HOLD_STEPS and s in selected), None)
    ctx.baseline = {**_market_counts(ctx.db), "relationship_ids": _relationship_ids(ctx.db),
                    "last_ids": _last_ids(ctx.db)}
    for name in STEPS:
        res = ctx.results[name] = StepResult(name)
        if name not in selected:
            res.message = "not selected"
            continue
        if stop is not None and stop.signame is not None:
            res.message = f"not run: the job was stopped (signal {stop.signame})"
            continue
        started = time.monotonic()
        try:
            try:
                if stop is not None:
                    stop.armed = True
                out = functions[name](ctx)
            finally:
                if stop is not None:
                    stop.armed = False
            res.status, res.message, res.summary = out
            if stop is not None and stop.signame is not None:
                # the signal came while it ran and the step returned all the same (it caught the
                # interruption somewhere inside): not a finished step
                res.message = f"interrupted: signal {stop.signame} (the step returned {res.status}: {res.message})"[:500]
                res.status = STOPPED
        except (DailyStopped, asyncio.CancelledError) as exc:
            if stop is None or stop.signame is None:  # a cancellation nobody asked for: a failure
                log.exception("daily: step %s failed", name)
                res.status, res.message = FAILED, f"{type(exc).__name__}: {exc}"[:500]
            else:
                log.warning("daily: step %s interrupted by %s", name, stop.signame)
                res.status, res.message = STOPPED, f"interrupted: signal {stop.signame}"
        except Exception as exc:  # noqa: BLE001 - one step's failure must not stop the later ones
            log.exception("daily: step %s failed", name)
            res.status, res.message = FAILED, f"{type(exc).__name__}: {exc}"[:500]
        res.duration_s = round(time.monotonic() - started, 3)
        log.info("daily: %s %s (%.1f s): %s", name, res.status, res.duration_s, res.message)
        if name == last_hold and ctx.release_hold is not None:  # the later steps change nothing observed
            ctx.release_hold()
    return ctx.results


def exit_code(results: Mapping[str, StepResult], *, stopped: bool = False) -> int:
    """3 for a run a signal stopped (a step interrupted or not run), else 1 when a step failed, else 0."""
    if stopped:
        return EXIT_STOPPED
    return EXIT_FAILED if any(r.status == FAILED for r in results.values()) else EXIT_OK


def run_record(results: Mapping[str, StepResult], *, started_at: str, finished_at: str, dry_run: bool,
               selected: Sequence[str], profile: str, stopped_by: str | None = None) -> dict[str, Any]:
    """``stopped_by``: the signal that stopped the run (only when it cut a step short or kept one
    from running; one that came after the last step changes nothing)."""
    record = {"started_at": started_at, "finished_at": finished_at, "dry_run": dry_run, "profile": profile,
              "selected": list(selected), "exit_code": exit_code(results, stopped=stopped_by is not None),
              "steps": {name: r.as_dict() for name, r in results.items()}}
    if stopped_by is not None:
        record["stopped"] = {"signal": stopped_by}
    return record


def last_run_summary(record: Mapping[str, Any]) -> dict[str, Any]:
    """The compact summary saved under the catalog key ``discovery.last_run`` (the status file
    shows its beginning): the outcome first, then the discovery numbers, then the counts."""
    steps = record["steps"]
    llm = steps.get("llm", {}).get("summary") or {}
    report = steps.get("report", {}).get("summary") or {}
    return {"at": record["finished_at"], "kind": "daily",
            "result": {EXIT_OK: "ok", EXIT_STOPPED: "stopped"}.get(record["exit_code"], "failed"),
            "steps": {k: v["status"] for k, v in steps.items()},
            "stop_reason": llm.get("stop_reason"), "resume_after": llm.get("resume_after"),
            "calls_made": (llm.get("calls") or {}).get("made"),
            "groups_analysed": (llm.get("groups") or {}).get("analysed"),
            "relationships_new": (llm.get("relationships") or {}).get("new"),
            "remaining": llm.get("remaining"), "profile": record.get("profile"),
            "started_at": record["started_at"], "report": report}


def append_day_record(directory: Path, record: Mapping[str, Any]) -> Path:
    """Append ``record`` to ``<directory>/<UTC date>.json`` ({"date", "runs": [...]}), atomically."""
    day = str(record["started_at"])[:10]
    path = directory / f"{day}.json"
    directory.mkdir(parents=True, exist_ok=True)
    data: dict[str, Any] = {"date": day, "runs": []}
    if path.is_file():
        try:
            loaded = json.loads(path.read_text())
            if isinstance(loaded, dict) and isinstance(loaded.get("runs"), list):
                data = loaded
        except ValueError:
            path.replace(path.with_suffix(f".bad-{int(time.time())}.json"))  # keep it, start the day afresh
    data["runs"].append(record)
    tmp = path.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(data, indent=1, default=str) + "\n")
    os.replace(tmp, path)
    return path


@contextlib.contextmanager
def daily_lock(settings: Settings):  # type: ignore[no-untyped-def]
    """``<data_dir>/daily.lock`` (flock, never stale): raises DailyBusy when another run holds it."""
    lock = DiscoveryLock(daily_lock_path(settings))
    try:
        lock.acquire(0.0)
    except DiscoveryBusy:
        try:
            holder = lock.path.read_text().strip() or "unknown"
        except OSError:
            holder = "unknown"
        raise DailyBusy(f"another `apab daily` (pid {holder}) is running ({lock.path}); this one did not start") from None
    try:
        yield lock
    finally:
        lock.release()


# the steps that change the observed universe: a run with one holds reloads, until the last of them ends
# (``verify`` and ``report`` change nothing the observer follows)
HOLD_STEPS = ("sync", "code", "llm")


class _Hold:
    """The hold file this run wrote; :meth:`remove` once (at the end, or at once on a stop signal)."""

    def __init__(self, path: Path):
        self.path = path
        self.written = False

    def remove(self) -> None:
        if not self.written:
            return
        self.written = False
        try:
            self.path.unlink(missing_ok=True)
            log.info("daily: reload hold removed")
        except OSError as exc:  # it ends by itself at until_ms
            log.warning("daily: the reload hold could not be removed (%s): it ends at its until_ms", exc)


@contextlib.contextmanager
def reload_hold(settings: Settings, *, dry_run: bool, selected: Sequence[str]):  # type: ignore[no-untyped-def]
    """The reload hold for the length of a real run with ``sync`` / ``code`` / ``llm``:
    ``<data_dir>/observe/reload_hold.json`` (``{"by": "daily", "pid", "since_ms", "until_ms"}``,
    written atomically; ``until_ms`` = start + ``observe.reload_hold_max_s``, never refreshed, so a
    killed job holds no longer than that) is removed when the run ends, however it ends. Meanwhile
    the observer's coordinator keeps its universe; one reload after the job takes everything it
    changed. Removed early once the last of those steps ends (``run_steps``: the ``verify`` step's
    hours of model calls hold no reload). Not for ``--dry-run``, a run without those steps, or
    ``reload_hold_max_s`` = 0. A
    hold that cannot be written is logged and the run goes on (the observer then reloads as usual).
    Yields the :class:`_Hold` (a stop signal removes it at once). Taken INSIDE the daily lock (the
    hold's ``pid`` holds ``daily.lock`` from before the file exists until after it is gone: the
    observer voids a hold without that, ``status.reload_hold_state``)."""
    from apab.observe.status import reload_hold_path, write_json_atomic  # noqa: PLC0415

    max_s = float(settings.observe.reload_hold_max_s)
    path = reload_hold_path(settings.general.data_dir)
    hold = _Hold(path)
    if not dry_run and max_s > 0 and any(s in selected for s in HOLD_STEPS):
        now_ms = int(time.time() * 1000)
        try:
            write_json_atomic(path, {"by": "daily", "pid": os.getpid(), "since_ms": now_ms,
                                     "until_ms": now_ms + int(max_s * 1000)})
            hold.written = True
            log.info("daily: reload hold written (%s, at most %.0f s)", path, max_s)
        except OSError as exc:
            log.warning("daily: the reload hold could not be written (%s): the observer reloads as usual", exc)
    try:
        yield hold
    finally:
        hold.remove()


def run_daily(settings: Settings, *, dry_run: bool = False, only: str | None = None, skip: str | None = None,
              gamma_factory: Callable[[Settings], Any] | None = None,
              backend_factory: Callable[[Settings], Any] | None = None,
              functions: Mapping[str, Step] | None = None, wait_lock_s: float = 0.0,
              ship_fn: Callable[..., Any] | None = None, prune_fn: Callable[..., Any] | None = None,
              ) -> tuple[int, dict[str, Any]]:
    """One ``apab daily`` run: (exit code, run record). Raises ValueError for bad step names and
    DailyBusy when another run holds the lock (exit code 2 for the CLI). SIGTERM / SIGHUP / SIGINT
    stop it cleanly (:class:`StopSignals`): exit code 3, the record written all the same. The
    order: the lock, then the hold; at the end the hold goes first, then the lock."""
    selected = parse_steps(only, skip)
    stop = StopSignals()
    stop.install()
    try:
        with daily_lock(settings), reload_hold(settings, dry_run=dry_run, selected=selected) as hold:
            stop.on_stop = hold.remove
            if stop.signame is not None:  # a signal before the hold was written: no hold to keep
                hold.remove()
            started_at = _now_iso()
            db = Database(settings.general.db_path)
            try:
                ctx = DailyContext(settings=settings, db=db, dry_run=dry_run, gamma_factory=gamma_factory,
                                   backend_factory=backend_factory, ship_fn=ship_fn, prune_fn=prune_fn,
                                   wait_lock_s=wait_lock_s, stop=stop, release_hold=hold.remove)
                results = run_steps(ctx, selected, functions)
                cut = any(r.status == STOPPED or r.message.startswith("not run: the job was stopped")
                          for r in results.values())
                record = run_record(results, started_at=started_at, finished_at=_now_iso(), dry_run=dry_run,
                                    selected=selected, profile=settings.discovery.profile,
                                    stopped_by=stop.signame if cut else None)
                if "stopped" in record:
                    record["stopped"]["ignored"] = list(stop.ignored)  # later signals, while it cleaned up
                if not dry_run:
                    db.set_kv(DISCOVERY_KV, json.dumps(last_run_summary(record), default=str))
            finally:
                db.close()
            if not dry_run:
                record["file"] = str(append_day_record(daily_dir(settings), record))
            if stop.signame is not None:
                log.warning("daily: stopped by %s; the record is written%s", stop.signame,
                            f" ({record['file']})" if record.get("file") else "")
    finally:
        stop.restore()
    return record["exit_code"], record


# ------------------------------------------------------------------------------- the backend


def subscription_backend(allow_api_billing: bool = False) -> Callable[[Settings], Any]:
    """A backend factory with the billing guard of ``apab discover llm``: a Claude Code CLI login
    not confirmed to draw on the subscription is refused (BackendRefused) unless allowed."""
    def factory(settings: Settings) -> Any:
        from apab.cli import _api_billing_refusal, _check_cli_auth  # noqa: PLC0415
        from apab.discovery.llm import ClaudeCLIBackend, LLMAuthError, LLMError, make_backend  # noqa: PLC0415

        try:
            llm = make_backend(settings)
        except (LLMError, ImportError, ValueError) as exc:
            raise BackendRefused(f"cannot create the {settings.discovery.llm_backend} backend: {exc}") from exc
        if isinstance(llm, ClaudeCLIBackend):
            try:
                auth, subscription = asyncio.run(_check_cli_auth(llm))
            except FileNotFoundError as exc:
                raise BackendRefused(f"Claude Code CLI not found at {llm.cli_path!r}") from exc
            except LLMAuthError as exc:
                raise BackendRefused(f"Claude Code CLI not logged in: {exc}") from exc
            if not subscription and not allow_api_billing:
                raise BackendRefused(_api_billing_refusal(auth, "the daily discovery pass"))
        return llm
    return factory


# ---------------------------------------------------------------------------------- launchd


def launchd_plist(*, program: Sequence[str], working_dir: Path, log_dir: Path, hour: int, minute: int,
                  home: str | None = None, label: str = LAUNCHD_LABEL) -> bytes:
    """A per-user LaunchAgent that runs ``program`` (``apab daily``) once a day at hour:minute
    (local time, ``StartCalendarInterval``; a run missed while the machine slept starts at wake)."""
    data = {
        "Label": label,
        "ProgramArguments": list(program),
        "WorkingDirectory": str(working_dir),
        "StartCalendarInterval": {"Hour": int(hour), "Minute": int(minute)},
        "RunAtLoad": False,
        "ProcessType": "Background",
        "StandardOutPath": str(log_dir / "daily.out.log"),
        "StandardErrorPath": str(log_dir / "daily.err.log"),
        "EnvironmentVariables": {"PATH": LAUNCHD_PATH.format(home=home or str(Path.home())),
                                 "PYTHONUNBUFFERED": "1"},
    }
    return plistlib.dumps(data)


LABEL_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,120}")

# The judge on the first window's LaunchAgent (docs/judge_open.md): `watch` (the default) keeps the
# resident watcher alive; `tick` (the fallback) starts one tick every judge_open_interval_s.
JUDGE_OPEN_MODES = ("watch", "tick")
JUDGE_OPEN_THROTTLE_S = 30  # launchd starts a watcher that ended at most this often
JUDGE_OPEN_EXIT_TIMEOUT_S = 30  # SIGTERM -> SIGKILL: a stop needs up to 12 s (the tick's SIGTERM, SIGKILL after 10 s)
JUDGE_OPEN_NICE = 10


def judge_open_program(python: str, config: Path, mode: str) -> list[str]:
    """The lean entry point (``python -m apab.discovery.judge_open``: no command-line imports kept
    resident): ``watch --config FILE`` or ``run --config FILE --json``."""
    if mode == "watch":
        return [python, "-m", "apab.discovery.judge_open", "watch", "--config", str(config)]
    return [python, "-m", "apab.discovery.judge_open", "run", "--config", str(config), "--json"]


def judge_open_plist(*, program: Sequence[str], working_dir: Path, log_dir: Path, mode: str,
                     interval_s: float | None = None, home: str | None = None, label: str = JUDGE_OPEN_LABEL) -> bytes:
    """The per-user LaunchAgent of the judge on the first window. Both modes: background priority
    (``ProcessType`` Background, ``Nice`` 10, ``LowPriorityIO``), its own logs, the daily plist's
    PATH (``claude`` is found), ``ExitTimeOut`` 30 s. ``watch``: ``KeepAlive`` and ``RunAtLoad``
    (launchd restarts it, at most every ``ThrottleInterval`` 30 s). ``tick``: ``StartInterval``
    ``interval_s``, not at load."""
    if mode not in JUDGE_OPEN_MODES:
        raise ValueError(f"mode {mode!r}: expected one of {', '.join(JUDGE_OPEN_MODES)}")
    data: dict[str, Any] = {
        "Label": label,
        "ProgramArguments": list(program),
        "WorkingDirectory": str(working_dir),
        "ProcessType": "Background",
        "Nice": JUDGE_OPEN_NICE,
        "LowPriorityIO": True,
        "ExitTimeOut": JUDGE_OPEN_EXIT_TIMEOUT_S,
        "StandardOutPath": str(log_dir / "judge-open.out.log"),
        "StandardErrorPath": str(log_dir / "judge-open.err.log"),
        "EnvironmentVariables": {"PATH": LAUNCHD_PATH.format(home=home or str(Path.home())),
                                 "PYTHONUNBUFFERED": "1"},
    }
    if mode == "watch":
        data |= {"KeepAlive": True, "ThrottleInterval": JUDGE_OPEN_THROTTLE_S, "RunAtLoad": True}
    else:
        if interval_s is None or interval_s <= 0:
            raise ValueError("tick mode needs an interval in seconds")
        data |= {"StartInterval": int(interval_s), "RunAtLoad": False}
    return plistlib.dumps(data)


def plist_config(path: Path) -> tuple[bool, str | None, str]:
    """(exists and readable, the ``--config`` its program runs or None, the program in words) of
    the plist at ``path``; (False, None, "") when there is none or it cannot be read."""
    try:
        data = plistlib.loads(path.read_bytes())
    except (OSError, ValueError, plistlib.InvalidFileException):
        return False, None, ""
    args = [str(a) for a in data.get("ProgramArguments") or []]
    config = args[args.index("--config") + 1] if "--config" in args[:-1] else None
    return True, config, f"{' '.join(args)} in {data.get('WorkingDirectory')}"


def install_judge_open_launchd(settings: Settings, config: Path, *, mode: str = "watch", every: float | None = None,
                               print_only: bool = False, replace: bool = False, label: str = JUDGE_OPEN_LABEL,
                               home: Path | None = None, python: str | None = None,
                               echo: Callable[[str], None] = typer.echo) -> None:
    """``apab discover judge-open install-launchd``: write (or ``print_only``: print) the
    LaunchAgent ``<home>/Library/LaunchAgents/<label>.plist`` and print the launchctl commands
    (never run here). A plist of that label for ANOTHER config is not overwritten without
    ``replace``; the same config in the other mode is (switching mode: bootout, install, bootstrap).
    ValueError (nothing written) on a bad option, a missing config file or another job's plist."""
    from apab.observe.status import LOGS_DIRNAME  # noqa: PLC0415
    from apab.observe.supervisor import launchctl_commands  # noqa: PLC0415

    if mode not in JUDGE_OPEN_MODES:
        raise ValueError(f"--mode {mode!r}: expected watch or tick")
    if every is not None and mode != "tick":
        raise ValueError("--every applies to --mode tick only (the watcher polls every discovery.judge_open_poll_s)")
    interval = float(every if every is not None else settings.discovery.judge_open_interval_s)
    if mode == "tick" and interval < 30:
        raise ValueError(f"--every {interval:g}: 30 seconds at least")
    if not LABEL_RE.fullmatch(label):
        raise ValueError(f"--label {label!r}: letters, digits, '.', '_' and '-' only")
    config = Path(config).expanduser().resolve()
    if not config.is_file():
        raise ValueError(f"install-launchd needs a config file (apab --config <file> discover judge-open "
                         f"install-launchd ...; {config} does not exist): launchd starts in another directory")
    home = Path.home() if home is None else home
    od = observe_dir(settings.general.data_dir).absolute()
    program = judge_open_program(python or sys.executable, config, mode)
    plist = judge_open_plist(program=program, working_dir=config.parent, log_dir=od / LOGS_DIRNAME, mode=mode,
                             interval_s=interval if mode == "tick" else None, home=str(home), label=label)
    path = home / "Library" / "LaunchAgents" / f"{label}.plist"
    exists, other_config, words = plist_config(path)
    other = exists and (other_config is None or Path(other_config).expanduser().resolve() != config)
    if other and not print_only and not replace:
        raise ValueError(f"{path} runs another job ({words}); give this one its own --label (or --replace to overwrite it)")
    load, unload = launchctl_commands(path)
    if print_only:
        echo(plist.decode())
    else:
        (od / LOGS_DIRNAME).mkdir(parents=True, exist_ok=True)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(plist)
        echo(f"wrote {path} (mode {mode})")
    if not settings.discovery.judge_open:
        echo(f"note: discovery.judge_open is false in {config}: the "
             + ("watcher will idle" if mode == "watch" else "ticks will end at once ('off')")
             + " until the config switches it on (read again at the next poll / tick)")
    if sys.platform != "darwin":
        echo("note: launchd exists only on macOS")
    if exists and not print_only:
        echo(f"a {label} job may be loaded already: unload it first:  launchctl bootout gui/$(id -u)/{label}")
    what = "resident, restarted by launchd" if mode == "watch" else f"one tick every {int(interval)} s"
    echo(f"load ({what}):  {load}")
    echo(f"unload:  {unload}")


def _other_job(path: Path, program: Sequence[str], working_dir: Path) -> str:
    """What the plist at ``path`` runs when that is not ``program`` in ``working_dir`` ("" when it
    is the same job, or there is no readable plist)."""
    try:
        data = plistlib.loads(path.read_bytes())
    except (OSError, ValueError, plistlib.InvalidFileException):
        return ""
    if list(data.get("ProgramArguments") or []) == list(program) and data.get("WorkingDirectory") == str(working_dir):
        return ""
    return f"{' '.join(map(str, data.get('ProgramArguments') or []))} in {data.get('WorkingDirectory')}"


def parse_at(text: str) -> tuple[int, int]:
    try:
        h, m = (int(x) for x in text.split(":"))
    except ValueError:
        raise ValueError(f"--at {text!r}: expected HH:MM") from None
    if not (0 <= h <= 23 and 0 <= m <= 59):
        raise ValueError(f"--at {text!r}: expected HH:MM between 00:00 and 23:59")
    return h, m


# ---------------------------------------------------------------------------------------- CLI


daily_app = typer.Typer(help="The daily upkeep of an observation run, in one command safe to repeat: catalog sync, "
                             "code layer, discovery pass within the caps, archive ship and prune, report "
                             "(docs/daily.md).")


def _root(ctx: typer.Context) -> Any:
    return ctx.find_root().obj


def _settings(ctx: typer.Context) -> Settings:
    getter = getattr(_root(ctx), "settings", None)
    if callable(getter):
        return getter()
    from apab.config import load_settings  # noqa: PLC0415 - the app run on its own (tests)

    return load_settings()


def _err(message: str, code: int) -> typer.Exit:
    Console(stderr=True, highlight=False).print(f"[red]{escape(message)}[/red]")
    return typer.Exit(code)


@daily_app.callback(invoke_without_command=True)
def daily(
    ctx: typer.Context,
    as_json: Annotated[bool, typer.Option("--json", help="Print the run record as JSON.")] = False,
    dry_run: Annotated[bool, typer.Option("--dry-run", help="Say what each step would do: no model call, no "
                                          "network, nothing shipped, deleted or recorded.")] = False,
    only: Annotated[str | None, typer.Option("--only", help=f"Run only these steps (comma-separated: "
                                             f"{','.join(STEPS)}).")] = None,
    skip: Annotated[str | None, typer.Option("--skip", help="Skip these steps (comma-separated).")] = None,
    allow_api_billing: Annotated[bool, typer.Option("--allow-api-billing", help="llm: run even if the Claude Code "
                                                    "CLI bills per token instead of the subscription.")] = False,
    wait_lock: Annotated[float, typer.Option("--wait-lock", help="llm: wait up to SECONDS for a running discovery "
                                             "or verification to release the discovery lock.")] = 0.0,
) -> None:
    """Run the daily steps (sync, code, detail, ship, rolloff, prune, llm, report). Exit code 0 all ok, 1 a step
    failed, 2 could not start (another run, bad options), 3 stopped by a signal (SIGTERM / SIGHUP / SIGINT)."""
    if ctx.invoked_subcommand is not None:
        return
    if wait_lock < 0:
        raise _err("--wait-lock must be >= 0 seconds", EXIT_NOT_STARTED)
    settings = _settings(ctx)
    from apab.cli import make_gamma  # noqa: PLC0415 - the CLI's client (and its test transport)

    try:
        code, record = run_daily(settings, dry_run=dry_run, only=only, skip=skip, gamma_factory=make_gamma,
                                 backend_factory=subscription_backend(allow_api_billing), wait_lock_s=wait_lock)
    except (ValueError, DailyBusy) as exc:
        raise _err(str(exc), EXIT_NOT_STARTED) from exc
    if as_json:
        typer.echo(json.dumps(record, indent=1, default=str))
    else:
        print_record(Console(highlight=False, soft_wrap=True), record)
    raise typer.Exit(code)


def print_record(out: Console, record: Mapping[str, Any]) -> None:
    t = Table(title="apab daily" + (" (dry run: nothing called, shipped, deleted or recorded)"
                                    if record["dry_run"] else ""))
    t.add_column("step")
    t.add_column("status")
    t.add_column("s", justify="right")
    t.add_column("what happened")
    colors = {OK: "green", WARNING: "yellow", FAILED: "red", SKIPPED: "dim", STOPPED: "magenta"}
    for name, step in record["steps"].items():
        st = step["status"]
        t.add_row(name, f"[{colors.get(st, 'white')}]{st}[/]", f"{step['duration_s']:.1f}", escape(step["message"]))
    out.print(t)
    report = record["steps"].get("report", {}).get("summary") or {}
    for k, v in report.items():
        out.print(f"  {k}: {v}", markup=False)
    if record.get("file"):
        out.print(f"recorded in {record['file']}", markup=False)


@daily_app.command("install-launchd")
def install_launchd(
    ctx: typer.Context,
    at: Annotated[str, typer.Option("--at", help="Local time of the daily run, HH:MM.")],
    print_only: Annotated[bool, typer.Option("--print", help="Print the plist instead of writing it.")] = False,
    label: Annotated[str, typer.Option("--label", help="The LaunchAgent's label and file name: another one for a "
                                       "second job from another config and directory (e.g. com.apab.daily.opus).")]
    = LAUNCHD_LABEL,
    replace: Annotated[bool, typer.Option("--replace", help="Overwrite a plist of this label that runs another "
                                          "config.")] = False,
) -> None:
    """Write a per-user LaunchAgent (~/Library/LaunchAgents/<label>.plist) running `apab daily --json`
    every day at --at. A plist of the same label that runs ANOTHER config is never overwritten
    without --replace (a second job needs its own --label). Prints the launchctl commands; never
    runs them, never sudo."""
    from apab.observe.ops_cli import apab_command  # noqa: PLC0415
    from apab.observe.status import LOGS_DIRNAME  # noqa: PLC0415
    from apab.observe.supervisor import launchctl_commands  # noqa: PLC0415

    try:
        hour, minute = parse_at(at)
    except ValueError as exc:
        raise _err(str(exc), EXIT_NOT_STARTED) from exc
    if not LABEL_RE.fullmatch(label):
        raise _err(f"--label {label!r}: letters, digits, '.', '_' and '-' only", EXIT_NOT_STARTED)
    settings = _settings(ctx)
    config = getattr(_root(ctx), "config_path", None)
    if config is None or not Path(config).exists():
        raise _err("install-launchd needs a config file (apab --config <file> daily install-launchd ...): launchd "
                   "starts in another directory", EXIT_NOT_STARTED)
    config = Path(config).resolve()
    od = observe_dir(settings.general.data_dir).absolute()
    program = apab_command(ctx, "daily", "--json")
    plist = launchd_plist(program=program, working_dir=config.parent, log_dir=od / LOGS_DIRNAME, hour=hour,
                          minute=minute, label=label)
    path = Path.home() / "Library" / "LaunchAgents" / f"{label}.plist"
    other = _other_job(path, program, config.parent)
    if other and not print_only and not replace:
        raise _err(f"{path} runs another job ({other}); give this one its own --label (or --replace to overwrite it)",
                   EXIT_NOT_STARTED)
    load, unload = launchctl_commands(path)
    if print_only:
        typer.echo(plist.decode())
    else:
        (od / LOGS_DIRNAME).mkdir(parents=True, exist_ok=True)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(plist)
        typer.echo(f"wrote {path}")
    if sys.platform != "darwin":
        typer.echo("note: launchd exists only on macOS")
    typer.echo(f"load (run every day at {hour:02d}:{minute:02d}):  {load}")
    typer.echo(f"unload:  {unload}")
