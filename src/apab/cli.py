"""``apab`` command line (typer + rich).

Global option ``--config PATH`` (or ``$APAB_CONFIG``; default ``./config.toml``). Commands:

* ``init`` - write config.toml from config.example.toml (if absent) and create the database
* ``catalog sync`` - Gamma catalog -> SQLite
* ``discover negrisk`` / ``discover llm`` - build relationships (no LLM / LLM proposer+verifiers)
* ``discover ladders`` - code ladders (no LLM): threshold / deadline families, saved PROPOSED
* ``discover compare`` - recall check: the bulk proposer on top-tier groups the top proposer analysed
* ``discover verify`` - verify PROPOSED relationships on demand (observed ones first; verdict templates)
* ``discover import-seed`` - import a benchmark-derived seed of relationships (provenance ``import:<name>``)
* ``daily`` - the daily upkeep of an observation run in one command (``apab.daily``); ``daily install-launchd``
* ``discover benchmark export|score|sample|merge|run`` - discovery benchmark: gold sets, offline
  prompt export, reply scoring (recall, precision, mistakes, cost, code ladders), sampling, merging
  adjudications, live proposer runs
* ``rel list|show|approve|reject|suspend|resume`` - manage the relationship database
* ``positions list`` - list the paper positions
* ``paper reset-consumed`` - delete the stored paper consumed-liquidity records (with a warning)
* ``scan`` - one-shot REST scan of every ACTIVE relationship (opportunities + near misses)
* ``monitor`` - the long-running WebSocket monitor (paper trading: simulated fills, no real orders)
* ``observe`` - records every arbitrage opportunity into ``<data_dir>/observe.db`` without
  trading (never places orders, never reads credentials); ``observe status|supervise|start|stop|
  restart|install-launchd`` operate a long run (docs/observe_operations.md)
* ``report`` - opportunity windows, executions, positions / P&L, LLM usage (API-equivalent cost)
* ``study report|export|replay`` - analyse ``observe.db`` (read-only): the study report, a CSV
  export of every table, a portfolio replay of the recorded windows; report and replay count
  only relationships VERIFIED or ACTIVE now (``--catalog PATH``, default general.db_path;
  ``--include-unverified`` adds PROPOSED ones), export adds each row's current ``status``
* ``archive stats|verify`` - the raw-feed archive of ``observe`` (observe.archive)
* ``diag mirror`` / ``diag fees`` - live data sanity checks

Network commands print a friendly message (exit code 3) when Polymarket cannot be reached.
Text that does not come from this module (questions, titles, ids, error messages) is printed
with rich markup escaped, so brackets in it are shown as they are.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import sys
import tomllib
from collections.abc import Callable, Coroutine, Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Annotated, Any, NoReturn, TypeVar

import httpx
import typer
from pydantic import ValidationError
from rich.console import Console
from rich.logging import RichHandler
from rich.markup import escape
from rich.table import Table

from apab.config import (
    LOG_LEVELS,
    Settings,
    load_settings,
    log_level_name,
)
from apab.daily import daily_app
from apab.discovery import fork_cli
from apab.models import (
    BookSnapshot,
    Market,
    PositionStatus,
    RelationshipKind,
    RelationshipStatus,
)
from apab.observe import ops_cli
from apab.observe.archive_cli import archive_app
from apab.observe.panel_cli import panel_app
from apab.observe.runtime import ObserveRuntime, observe_db_path
from apab.runtime.core import (
    MONITOR_LOCK_FILENAME,
    FeedFactory,
    MonitorAlreadyRunning,
    MonitorLock,
    is_network_error,
    load_evaluators,
    summarize_mapping,
)
from apab.storage.db import Database

log = logging.getLogger(__name__)

T = TypeVar("T")

# Test hooks: an httpx transport for every REST client, a feed factory for `monitor` / `observe`,
# and the observation store / observer factories of `observe` (None: apab.observe's own).
HTTP_TRANSPORT: httpx.AsyncBaseTransport | None = None
FEED_FACTORY: FeedFactory | None = None
OBSERVE_STORE_FACTORY: Callable[..., Any] | None = None
OBSERVER_FACTORY: Callable[..., Any] | None = None
CLIENT_KWARGS: dict[str, Any] = {}  # extra ApiClient kwargs (tests: max_attempts=1, ...)

EXIT_NETWORK = 3
EXIT_CONFIG = 2
DEFAULT_CONFIG = Path("config.toml")
EXAMPLE_CONFIG = Path(__file__).resolve().parents[2] / "config.example.toml"

app = typer.Typer(
    no_args_is_help=True,
    add_completion=False,
    help="APAB - Polymarket arbitrage research (paper trading only).",
)
catalog_app = typer.Typer(no_args_is_help=True, help="Market catalog (Gamma API).")
discover_app = typer.Typer(no_args_is_help=True, help="Discover relationships between markets.")
rel_app = typer.Typer(no_args_is_help=True, help="Manage the relationship database.")
diag_app = typer.Typer(no_args_is_help=True, help="Diagnostics against live Polymarket data.")
positions_app = typer.Typer(no_args_is_help=True, help="Paper positions.")
paper_app = typer.Typer(no_args_is_help=True, help="Paper trading's stored state.")
study_app = typer.Typer(no_args_is_help=True,
                        help="The observation study (observe.db, read-only): report, CSV export, portfolio replay.")
app.add_typer(catalog_app, name="catalog")
app.add_typer(discover_app, name="discover")
app.add_typer(rel_app, name="rel")
app.add_typer(diag_app, name="diag")
app.add_typer(positions_app, name="positions")
app.add_typer(paper_app, name="paper")
app.add_typer(study_app, name="study")
app.add_typer(archive_app, name="archive")
app.add_typer(panel_app, name="panel")
observe_app = typer.Typer(help="Record every arbitrage opportunity WITHOUT trading; operate the run (status, supervise,"
                               " start/stop/restart, install-launchd).")
app.add_typer(observe_app, name="observe")
ops_cli.register(observe_app)
app.add_typer(daily_app, name="daily")


# ------------------------------------------------------------------------------------ plumbing


@dataclass
class State:
    config_path: Path
    explicit: bool
    log_level: str | None
    _settings: Settings | None = None

    def settings(self) -> Settings:
        if self._settings is None:
            self._settings = _load_settings(self.config_path, self.explicit)
            _setup_logging(self.log_level or self._settings.general.log_level)
        return self._settings

    def db(self) -> Database:
        return Database(self.settings().general.db_path)


def console() -> Console:
    return Console(highlight=False)


def err_console() -> Console:
    return Console(stderr=True, highlight=False)


def _setup_logging(level: str) -> None:
    handler = RichHandler(console=err_console(), show_path=False, rich_tracebacks=False)
    logging.basicConfig(level=level.upper(), format="%(name)s: %(message)s", datefmt="%H:%M:%S",
                        handlers=[handler], force=True)


def _fail(message: str, code: int = 1) -> NoReturn:
    err_console().print(f"[red]{escape(message)}[/red]")
    raise typer.Exit(code)


def _load_settings(path: Path, explicit: bool) -> Settings:
    if not path.exists():
        if explicit:
            _fail(f"config file not found: {path} (run `apab init`)", EXIT_CONFIG)
        err_console().print(f"[yellow]{escape(str(path))} not found - using built-in defaults (run `apab init`).[/yellow]")
        return Settings()
    try:
        return load_settings(path)
    except (tomllib.TOMLDecodeError, ValidationError) as exc:
        _fail(f"invalid config {path}:\n{exc}", EXIT_CONFIG)


def _state(ctx: typer.Context) -> State:
    obj = ctx.find_root().obj
    if not isinstance(obj, State):  # pragma: no cover - the callback always sets it
        obj = State(DEFAULT_CONFIG, False, None)
        ctx.find_root().obj = obj
    return obj


def network_message(exc: BaseException, what: str = "Polymarket") -> str:
    return (
        f"Cannot reach {what}: {exc}\n"
        "The Polymarket hosts are unreachable from this machine (no network, a firewall / proxy "
        "policy, or a geoblock). Check connectivity with "
        "`curl -sS https://clob.polymarket.com/time`; "
        "note that Polymarket restricts access from some countries."
    )


def run_network(coro: Coroutine[Any, Any, T], what: str = "Polymarket") -> T:
    """``asyncio.run(coro)``; network failures become a friendly message and exit code 3."""
    try:
        return asyncio.run(coro)
    except Exception as exc:
        if is_network_error(exc):
            _fail(network_message(exc, what), EXIT_NETWORK)
        raise


def make_gamma(settings: Settings) -> Any:
    from apab.polymarket.gamma import GammaClient

    pm = settings.polymarket
    return GammaClient(pm.gamma_url, pm.request_timeout_s, pm.max_requests_per_second, transport=HTTP_TRANSPORT,
                       **CLIENT_KWARGS)


def make_clob(settings: Settings) -> Any:
    from apab.polymarket.clob import ClobPublicClient

    pm = settings.polymarket
    return ClobPublicClient(pm.clob_url, pm.request_timeout_s, pm.max_requests_per_second, transport=HTTP_TRANSPORT,
                            **CLIENT_KWARGS)


def _fmt(x: float | None, digits: int = 4) -> str:
    return "-" if x is None else f"{x:.{digits}f}"


def _short(text: str, n: int = 60) -> str:
    text = " ".join(str(text).split())
    return text if len(text) <= n else text[: n - 1] + "…"


@app.callback()
def main(
    ctx: typer.Context,
    config: Annotated[
        Path | None, typer.Option("--config", "-c", envvar="APAB_CONFIG", help="Config file (default ./config.toml).")
    ] = None,
    log_level: Annotated[str | None, typer.Option("--log-level", help="Override general.log_level.")] = None,
) -> None:
    """APAB command line."""
    if log_level is not None and log_level_name(log_level) is None:  # its value is not repeated (see _Section)
        _fail(f"--log-level must be one of {', '.join(LOG_LEVELS)}", EXIT_CONFIG)
    if config is not None and str(config) in ("", "."):  # e.g. an empty APAB_CONFIG= line
        config = None
    ctx.obj = State(config_path=config or DEFAULT_CONFIG, explicit=config is not None, log_level=log_level)


# ------------------------------------------------------------------------------------ init


def _toml_value(v: Any) -> str:
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, int | float):
        return repr(v)
    if isinstance(v, list | tuple):
        return "[" + ", ".join(_toml_value(x) for x in v) + "]"
    if isinstance(v, dict):  # an inline table (observe.panel_rates)
        return "{" + ", ".join(f"{json.dumps(str(k))} = {_toml_value(x)}" for k, x in v.items()) + "}"
    return json.dumps(str(v))


def render_default_config() -> str:
    """A minimal config.toml from the built-in defaults (used when config.example.toml is not
    shipped, e.g. in a wheel install)."""
    lines = ["# APAB configuration (built-in defaults). See config.example.toml for documentation.", ""]
    for section, values in Settings().model_dump().items():
        lines.append(f"[{section}]")
        lines.extend(f"{k} = {_toml_value(v)}" for k, v in values.items())
        lines.append("")
    return "\n".join(lines)


@app.command()
def init(
    ctx: typer.Context,
    force: Annotated[bool, typer.Option("--force", help="Overwrite an existing config file.")] = False,
) -> None:
    """Write config.toml from config.example.toml (if absent) and create the database."""
    st = _state(ctx)
    path = st.config_path
    out = console()
    if path.exists() and not force:
        out.print(f"{path} already exists - left unchanged (use --force to overwrite).", markup=False)
    else:
        text = EXAMPLE_CONFIG.read_text() if EXAMPLE_CONFIG.exists() else render_default_config()
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
        out.print(f"[green]wrote {escape(str(path))}[/green]")
    st.explicit = True
    settings = st.settings()
    settings.data_path.mkdir(parents=True, exist_ok=True)
    Database(settings.general.db_path).close()
    out.print(f"[green]database ready: {escape(settings.general.db_path)}[/green]")
    out.print(f"execution mode: [bold]{settings.execution.mode}[/bold]; approval mode: "
              f"[bold]{settings.discovery.approval_mode}[/bold]; LLM backend: "
              f"[bold]{settings.discovery.llm_backend}[/bold]")
    out.print("next: apab catalog sync  ->  apab discover negrisk  ->  apab rel list  ->  apab scan")


# ------------------------------------------------------------------------------------ catalog


def rules_change_notes(db: Database, rel_ids: Iterable[str]) -> dict[str, str]:
    """Relationship id -> why ``check_rules_changes`` suspended it: the note of its suspension
    record (``RULES_CHANGE``), else its latest automatic suspension note (a discovery run may have
    verified it again since), with its status when that is no longer SUSPENDED."""
    from apab.discovery.pipeline import AUTOMATION, RULES_CHANGE

    out: dict[str, str] = {}
    for rid in rel_ids:
        rel = db.get_relationship(rid)
        if rel is None:
            out[rid] = "(no longer in the database)"
            continue
        change = rel.verification.get(RULES_CHANGE)
        note = str(change.get("note") or "") if isinstance(change, dict) else ""
        if not note:
            notes = [n for n in rel.verification.get("status_notes") or [] if isinstance(n, dict)
                     and n.get("status") == str(RelationshipStatus.SUSPENDED) and n.get("by") == AUTOMATION]
            note = str(notes[-1].get("note") or "") if notes else ""
        note = " ".join(note.split()) or "(no note recorded)"
        if rel.status is not RelationshipStatus.SUSPENDED:
            note += f" - now {rel.status}"
        out[rid] = note
    return out


def print_rules_changed(changes: Mapping[str, str]) -> None:
    """Tell the user which relationships ``check_rules_changes`` suspended (if any) and why
    (``changes``: relationship id -> note, see :func:`rules_change_notes`)."""
    if not changes:
        return
    out = console()
    out.print(f"[yellow]{len(changes)} relationship(s) suspended: their logic may no longer hold in the current "
              "catalog (not traded until checked again):[/yellow]")
    for rid, note in changes.items():
        out.print(f"  {rid}: {note}", markup=False, style="yellow")
    out.print("Review them with `apab rel show ID`, then `apab rel resume ID` to accept the catalog as it is now, or "
              "let a later `apab discover llm` run verify them again (it analyses their candidate groups again).",
              markup=False)


@catalog_app.command("sync")
def catalog_sync(
    ctx: typer.Context,
    max_events: Annotated[int | None, typer.Option("--max-events", help="Stop after N events (partial sync).")] = None,
) -> None:
    """Sync open Gamma events and markets into the database, then suspend relationships whose
    markets' rules changed."""
    from apab.discovery.catalog import sync_catalog
    from apab.discovery.pipeline import RulesCheckNotSaved, check_rules_changes

    st = _state(ctx)
    settings = st.settings()
    db = st.db()

    async def go() -> Any:
        gamma = make_gamma(settings)
        try:
            return await sync_catalog(db, gamma, max_events=max_events,
                                      clarifications_budget_s=settings.discovery.clarifications_budget_s)
        finally:
            await gamma.aclose()

    changes: dict[str, str] = {}
    unsaved: str | None = None  # why the rules check could not save a suspension
    try:
        stats = run_network(go(), "the Gamma API")
        clarified = stats.clarifications is not None and bool(stats.clarifications.changed)
        if stats.events or clarified:  # something was synced: rules may have changed
            try:
                changes = rules_change_notes(db, check_rules_changes(db, settings.strategy.max_states))
            except RulesCheckNotSaved as exc:  # those rows kept changing: not suspended; the next check tries again
                changes, unsaved = rules_change_notes(db, exc.suspended), str(exc)
    finally:
        db.close()
    if stats.errors and stats.events == 0:
        print_rules_changed(changes)  # a clarification refresh may have suspended some all the same
        if unsaved is not None:
            err_console().print(f"[red]{escape(unsaved)}[/red]")
        _fail(network_message(RuntimeError(stats.errors[0]), "the Gamma API"), EXIT_NETWORK)
    t = Table(title="catalog sync")
    t.add_column("metric")
    t.add_column("value", justify="right")
    for name in ("events", "markets", "neg_risk_events", "skipped_markets", "skipped_events",
                 "retired_markets", "retired_events", "complete", "legacy_fallback"):
        t.add_row(name, str(getattr(stats, name)))
    t.add_row("relationships suspended (rules changed)", str(len(changes)))
    console().print(t)
    for e in stats.errors:
        err_console().print(f"[yellow]{escape(str(e))}[/yellow]")
    print_rules_changed(changes)
    if unsaved is not None:
        _fail(unsaved)


# ------------------------------------------------------------------------------------ discovery


@discover_app.command("negrisk")
def discover_negrisk(ctx: typer.Context) -> None:
    """Create / refresh one partition relationship per open negRisk event (no LLM)."""
    from apab.discovery.negrisk import build_negrisk_relationships

    st = _state(ctx)
    settings = st.settings()
    db = st.db()
    try:
        rels = build_negrisk_relationships(db, settings)
    finally:
        db.close()
    counts: dict[str, int] = {}
    for r in rels:
        counts[str(r.status)] = counts.get(str(r.status), 0) + 1
    out = console()
    out.print(f"negRisk partitions saved: [bold]{len(rels)}[/bold] ({summarize_mapping(counts)})")
    if settings.discovery.approval_mode == "manual" and rels:
        out.print("approval_mode = manual: review with `apab rel list --status verified` and "
                  "`apab rel approve ID` (or `apab rel approve --all-verified --kind negrisk_partition`).")


# ------------------------------------------------------------------------- discovery: code ladders


@discover_app.command("ladders")
def discover_ladders(
    ctx: typer.Context,
    dry_run: Annotated[bool, typer.Option("--dry-run", help="Find and check the ladders; save nothing.")] = False,
    as_json: Annotated[bool, typer.Option("--json", help="Print the report as JSON.")] = False,
) -> None:
    """Code ladders (no LLM): markets whose rules differ in one threshold or deadline, saved PROPOSED.

    Families found / saved / duplicates (already stored, left as they are) / deferred to the LLM
    proposers by reason. Nothing is traded or counted before it is verified (`apab discover verify`)."""
    from apab.discovery.ladders import DEFER_REASONS, build_code_ladders

    st = _state(ctx)
    settings = st.settings()
    db = st.db()
    try:
        report = build_code_ladders(db, settings, dry_run=dry_run)
    finally:
        db.close()
    if as_json:
        typer.echo(json.dumps(report.as_dict(), indent=2, sort_keys=True))
        return
    out = console()
    stats = report.stats
    verb = "would be saved" if dry_run else "saved"
    out.print(f"code ladders{' (dry run: nothing written)' if dry_run else ''}: [bold]{report.families}[/bold] "
              f"famil{'y' if report.families == 1 else 'ies'} -> {report.relationships} relationship(s), "
              f"{stats.get('links', 0)} link(s), {stats.get('markets_covered', 0)} market(s)")
    again = (f"; proposed again after a rules change or an automatic suspension: {report.reproposed}"
             if report.reproposed else "")
    out.print(f"  {verb}: [bold]{report.saved}[/bold]{again}; already stored: {report.duplicates}"
              f"{f' ({report.held} suspended/rejected, left as they are)' if report.held else ''}; "
              f"failed the deterministic checks: {report.check_failed}")
    for rel_id, problems in sorted(report.problems.items())[:10]:
        out.print(f"    [red]{escape(rel_id)}[/red]: {escape('; '.join(problems))}")
    for e in report.errors:
        err_console().print(f"[yellow]{escape(str(e))}[/yellow]")
    if report.deferred:
        t = Table(title=f"deferred to the LLM proposers ({sum(report.deferred.values())} famil"
                        f"{'y' if sum(report.deferred.values()) == 1 else 'ies'})")
        t.add_column("reason")
        t.add_column("families", justify="right")
        t.add_column("meaning")
        for reason, n in sorted(report.deferred.items(), key=lambda kv: (-kv[1], kv[0])):
            t.add_row(reason, str(n), DEFER_REASONS.get(reason, ""))
        out.print(t)
    if (report.saved or report.reproposed) and not dry_run:
        out.print("saved PROPOSED: verify them with `apab discover verify` (nothing is traded or counted before).")


@discover_app.command("prices")
def discover_prices(
    ctx: typer.Context,
    dry_run: Annotated[bool, typer.Option("--dry-run", help="Find and check the price links; save nothing.")] = False,
    as_json: Annotated[bool, typer.Option("--json", help="Print the report as JSON.")] = False,
) -> None:
    """Price links (no LLM): crypto price markets of different events linked in code, saved PROPOSED.

    Markets written from the fixed Binance-candle rule templates (reach / dip in a window, close
    above a price or in a bracket at noon) are read in full and linked where one implies or
    excludes another. Nothing is traded or counted before it is verified (`apab discover verify`)."""
    from apab.discovery.prices import DEFER_REASONS, build_price_links

    st = _state(ctx)
    settings = st.settings()
    db = st.db()
    try:
        report = build_price_links(db, settings, dry_run=dry_run)
    finally:
        db.close()
    if as_json:
        typer.echo(json.dumps(report.as_dict(), indent=2, sort_keys=True))
        return
    out = console()
    stats = report.stats
    verb = "would be saved" if dry_run else "saved"
    out.print(f"price links{' (dry run: nothing written)' if dry_run else ''}: {stats.get('read', 0)} of "
              f"{stats.get('price_markets', 0)} price market(s) read, {stats.get('series', 0)} series -> "
              f"[bold]{report.relationships}[/bold] relationship(s), {stats.get('links', 0)} link(s), "
              f"{stats.get('markets_covered', 0)} market(s)")
    again = (f"; proposed again after a rules change or an automatic suspension: {report.reproposed}"
             if report.reproposed else "")
    out.print(f"  {verb}: [bold]{report.saved}[/bold]{again}; already stored: {report.duplicates}"
              f"{f' ({report.held} suspended/rejected, left as they are)' if report.held else ''}; "
              f"failed the deterministic checks: {report.check_failed}")
    for rel_id, problems in sorted(report.problems.items())[:10]:
        out.print(f"    [red]{escape(rel_id)}[/red]: {escape('; '.join(problems))}")
    for e in report.errors:
        err_console().print(f"[yellow]{escape(str(e))}[/yellow]")
    if report.deferred:
        t = Table(title=f"price markets not read ({sum(report.deferred.values())}): left to the LLM proposers")
        t.add_column("reason")
        t.add_column("markets", justify="right")
        t.add_column("meaning")
        for reason, n in sorted(report.deferred.items(), key=lambda kv: (-kv[1], kv[0])):
            t.add_row(reason, str(n), DEFER_REASONS.get(reason, ""))
        out.print(t)
    if (report.saved or report.reproposed) and not dry_run:
        out.print("saved PROPOSED: verify them with `apab discover verify` (nothing is traded or counted before).")


@discover_app.command("numbers")
def discover_numbers(
    ctx: typer.Context,
    dry_run: Annotated[bool, typer.Option("--dry-run", help="Find and check the number links; save nothing.")] = False,
    as_json: Annotated[bool, typer.Option("--json", help="Print the report as JSON.")] = False,
) -> None:
    """Number links (no LLM): bracket lists about one number linked across events, saved PROPOSED.

    A negRisk bracket list ("less than A", "between A and B", ..., "Z or more") is linked to a second
    list with word-for-word the same rules ("... (Higher Brackets)") and, inside a known family, to the
    "above X" markets about the same number. Nothing is traded or counted before it is verified
    (`apab discover verify`)."""
    from apab.discovery.numbers import DEFER_REASONS, build_number_links

    st = _state(ctx)
    settings = st.settings()
    db = st.db()
    try:
        report = build_number_links(db, settings, dry_run=dry_run)
    finally:
        db.close()
    if as_json:
        typer.echo(json.dumps(report.as_dict(), indent=2, sort_keys=True))
        return
    out = console()
    stats = report.stats
    verb = "would be saved" if dry_run else "saved"
    out.print(f"number links{' (dry run: nothing written)' if dry_run else ''}: {stats.get('bracket_lists', 0)} "
              f"bracket list(s) and {stats.get('above_lists', 0)} above list(s) read, {report.families} pair(s) "
              f"about one number -> [bold]{report.relationships}[/bold] relationship(s), {stats.get('links', 0)} "
              f"link(s), {stats.get('markets_covered', 0)} market(s)")
    again = (f"; proposed again after a rules change or an automatic suspension: {report.reproposed}"
             if report.reproposed else "")
    out.print(f"  {verb}: [bold]{report.saved}[/bold]{again}; already stored: {report.duplicates}"
              f"{f' ({report.held} suspended/rejected, left as they are)' if report.held else ''}; "
              f"failed the deterministic checks: {report.check_failed}")
    for rel_id, problems in sorted(report.problems.items())[:10]:
        out.print(f"    [red]{escape(rel_id)}[/red]: {escape('; '.join(problems))}")
    for e in report.errors:
        err_console().print(f"[yellow]{escape(str(e))}[/yellow]")
    if report.deferred:
        t = Table(title=f"bracket lists not read ({sum(report.deferred.values())}): left to the LLM proposers")
        t.add_column("reason")
        t.add_column("lists", justify="right")
        t.add_column("meaning")
        for reason, n in sorted(report.deferred.items(), key=lambda kv: (-kv[1], kv[0])):
            t.add_row(reason, str(n), DEFER_REASONS.get(reason, ""))
        out.print(t)
    if (report.saved or report.reproposed) and not dry_run:
        out.print("saved PROPOSED: verify them with `apab discover verify` (nothing is traded or counted before).")


_BACKENDS = ("claude_cli", "anthropic_api", "none")
# `claude auth status` authMethod values. Only these draw on the Claude subscription; api_key /
# api_key_helper (and third_party: Bedrock, Vertex, ...) bill per token.
_SUBSCRIPTION_AUTH = ("claude.ai", "claudeai", "oauth_token", "oauth")
_API_BILLING_AUTH = ("api_key", "api_key_helper", "third_party")


async def _check_cli_auth(backend: Any) -> tuple[str, bool]:
    """How the Claude Code CLI is authenticated: (description, True if usage is confirmed to
    draw on the Claude subscription rather than per-token billing)."""
    status = await backend.auth_status()
    method = str(status.get("authMethod") or status.get("auth_method") or "unknown")
    if method in _SUBSCRIPTION_AUTH:
        return f"{method} - usage draws from your Claude subscription (Pro/Max plan limits apply)", True
    if method in _API_BILLING_AUTH:
        return f"{method} - WARNING: this bills per token (pay-per-use), not your Claude subscription", False
    return f"{method} - not recognised: cannot confirm that usage draws from your Claude subscription", False


def _api_billing_refusal(auth: str, what: str = "LLM discovery") -> str:
    return (
        f"Claude Code CLI auth: {auth}.\n"
        f"Refusing to run {what}: it makes many long model calls, and this login is not confirmed "
        "to draw on your Claude Pro/Max subscription. An API key (ANTHROPIC_API_KEY), an apiKeyHelper "
        "or a cloud provider bills every token to a pay-per-use account instead.\n"
        "Log in with your subscription (run `claude` and /login, or `claude setup-token` and set "
        "CLAUDE_CODE_OAUTH_TOKEN) and remove apiKeyHelper / ANTHROPIC_API_KEY from the Claude Code "
        "settings, or pass --allow-api-billing to accept pay-per-use charges."
    )


def _llm_backend(settings: Settings, backend: str | None, allow_api_billing: bool, what: str,
                 out: Console) -> tuple[Any, Settings]:
    """The LLM backend of a discovery command, past the billing guard: (the backend, or None for
    "none"; the settings with that backend). A claude_cli login not confirmed to draw on the
    Claude subscription (API key, apiKeyHelper, cloud provider, unknown) is refused unless
    ``allow_api_billing``."""
    from apab.discovery.llm import ClaudeCLIBackend, LLMAuthError, LLMError, make_backend

    name = backend or settings.discovery.llm_backend
    if name not in _BACKENDS:
        _fail(f"unknown backend {name!r}; choose one of {', '.join(_BACKENDS)}", EXIT_CONFIG)
    settings = settings.model_copy(
        update={"discovery": settings.discovery.model_copy(update={"llm_backend": name})}
    )
    try:
        llm = make_backend(settings)
    except (LLMError, ImportError, ValueError) as exc:
        _fail(f"cannot create the {name} backend: {exc}")
    if llm is None:
        return None, settings
    if isinstance(llm, ClaudeCLIBackend):
        try:
            auth, subscription = asyncio.run(_check_cli_auth(llm))
        except FileNotFoundError:
            _fail(f"Claude Code CLI not found at {llm.cli_path!r}. Install Claude Code and log in "
                  "(or set discovery.claude_cli_path).")
        except LLMAuthError as exc:
            _fail(f"{exc}\nLog in with `claude` on this machine, or run `claude setup-token` on a machine "
                  "with a browser and set CLAUDE_CODE_OAUTH_TOKEN here.")
        if not subscription and not allow_api_billing:
            _fail(_api_billing_refusal(auth, what))
        out.print(f"Claude Code CLI auth: {escape(auth)}")
    else:
        out.print(f"backend {llm.name}: billed per token to your Anthropic API account")
    return llm, settings


_BackendOption = Annotated[
    str | None, typer.Option("--backend", help="claude_cli (subscription) | anthropic_api (per token) | none.")
]
_BillingOption = Annotated[
    bool,
    typer.Option("--allow-api-billing",
                 help="claude_cli: run even if the CLI bills per token (API key / apiKeyHelper) "
                      "instead of your Claude subscription."),
]


_ProfileOption = Annotated[
    str | None, typer.Option("--profile", help="discovery.profile for this run: likely_x4 (the measured protocol), opus_all_x1 (a fork) "
                                               "| legacy (the settings as written).")
]
_WaitLockOption = Annotated[
    float, typer.Option("--wait-lock", help="Wait up to SECONDS for another discovery / verification run on this "
                                            "data directory to finish (default: fail at once).")
]


def _with_profile(settings: Settings, profile: str | None) -> Settings:
    """``settings`` under ``--profile`` (None: as they are)."""
    if profile is None:
        return settings
    from apab.config import DISCOVERY_PROFILES, discovery_with_profile

    if profile not in DISCOVERY_PROFILES:
        _fail(f"unknown profile {profile!r}; choose one of {', '.join(DISCOVERY_PROFILES)}", EXIT_CONFIG)
    try:
        d = discovery_with_profile(settings.discovery, profile)
    except ValidationError as exc:
        _fail(f"--profile {profile}: {exc}", EXIT_CONFIG)
    return settings.model_copy(update={"discovery": d})


def _discovery_lock(settings: Settings, wait_s: float) -> Any:
    """Take ``<data_dir>/discovery.lock`` (one discovery / verification run per data directory)."""
    from apab.discovery.runlock import DiscoveryBusy, DiscoveryLock, discovery_lock_path

    lock = DiscoveryLock(discovery_lock_path(settings.general.data_dir))
    try:
        lock.acquire(wait_s)
    except DiscoveryBusy as exc:
        _fail(str(exc))
    except OSError as exc:
        _fail(f"cannot take the discovery lock {lock.path}: {exc}")
    return lock


@discover_app.command("llm")
def discover_llm(
    ctx: typer.Context,
    max_groups: Annotated[int | None, typer.Option("--max-groups", help="Candidate groups to analyse.")] = None,
    backend: _BackendOption = None,
    allow_api_billing: _BillingOption = False,
    profile: _ProfileOption = None,
    json_summary: Annotated[Path | None, typer.Option(
        "--json-summary", help="Write a machine-readable summary of the run (stop reason, resume time, counts) "
                               "to PATH.")] = None,
    wait_lock: _WaitLockOption = 0.0,
    sample: Annotated[str | None, typer.Option(
        "--sample", help="Analyse only the groups of this sample (`apab discover sample`); no title screen.")] = None,
    until: Annotated[str | None, typer.Option(
        "--until", help="Start no group at or after this UTC time (HH:MM today, or YYYY-MM-DDTHH:MM); "
                        "default discovery.stop_at_utc.")] = None,
    strength: Annotated[str | None, typer.Option(
        "--strength", help="Analyse only the unseen screened-pair groups of this strength (likely | possible); "
                           "no title screen.")] = None,
) -> None:
    """Propose and verify relationships with an LLM (default: Claude Code CLI = subscription)."""
    from datetime import UTC, datetime

    from apab.config import stop_time_utc
    from apab.discovery.pipeline import STOP_DEADLINE, run_discovery, run_summary

    st = _state(ctx)
    out = console()
    if wait_lock < 0:
        _fail("--wait-lock must be >= 0 seconds", EXIT_CONFIG)
    settings = _with_profile(st.settings(), profile)
    if settings.discovery.profile == "legacy":
        out.print("[yellow]discovery.profile is \"legacy\": not the measured protocol (set profile = "
                  "\"likely_x4\" or pass --profile likely_x4).[/yellow]")
    llm, settings = _llm_backend(settings, backend, allow_api_billing, "LLM discovery", out)
    if llm is None:
        out.print("LLM backend is 'none': nothing to do (negRisk partitions and code ladders need no LLM: "
                  "`apab discover negrisk`, `apab discover ladders`).")
        return
    try:
        deadline = stop_time_utc(until, datetime.now(UTC)) if until is not None else None
    except ValueError as exc:
        _fail(str(exc), EXIT_CONFIG)
    if strength is not None and (strength not in ("likely", "possible") or sample is not None):
        _fail("--strength takes likely or possible, and not with --sample", EXIT_CONFIG)
    lock = _discovery_lock(settings, wait_lock)
    db = st.db()
    only_keys = None
    if strength is not None:
        from apab.discovery.fork import strength_keys

        only_keys = strength_keys(db, settings, strength)
    if sample is not None:
        from apab.discovery.sample import SampleError, load_sample

        try:
            only_keys = set(load_sample(db, sample)["strata"])
        except SampleError as exc:
            db.close()
            lock.release()
            _fail(str(exc))

    async def go() -> Any:
        gamma = make_gamma(settings)  # refreshes the clarifications of the markets it looks at
        try:
            return await run_discovery(db, settings, llm, max_groups=max_groups, gamma=gamma, screen=True,
                                       only_keys=only_keys, until=deadline)
        finally:
            await gamma.aclose()

    try:
        report = asyncio.run(go())
        changes = rules_change_notes(db, report.rules_changed)
    finally:
        db.close()
        lock.release()
    if json_summary is not None:
        json_summary.parent.mkdir(parents=True, exist_ok=True)
        json_summary.write_text(json.dumps(run_summary(report), indent=1, sort_keys=True) + "\n")
    t = Table(title=f"LLM discovery ({llm.name})")
    t.add_column("metric")
    t.add_column("value", justify="right")
    for k in ("groups_examined", "proposer_runs", "proposed", "pending", "verified", "activated", "rejected",
              "duplicates", "reverified", "template_reused", "template_audited", "template_disagreed",
              "llm_calls", "usage_limit_reached", "budget_exhausted"):
        t.add_row(k, str(getattr(report, k)))
    t.add_row("suspended_by_audit", str(len(report.suspended_by_audit)))
    if settings.discovery.code_ladders:  # code ladders (no LLM call), at the start of the run
        for k in ("ladder_families", "ladders_saved", "ladders_reproposed", "ladder_duplicates", "ladders_held",
                  "ladders_check_failed", "ladders_deferred"):
            t.add_row(k, str(getattr(report, k)))
    if settings.discovery.code_price_links:  # price links (no LLM call), right after the code ladders
        for k in ("price_families", "price_links_saved", "price_links_reproposed", "price_link_duplicates",
                  "price_links_held", "price_links_check_failed", "price_markets_deferred"):
            t.add_row(k, str(getattr(report, k)))
    if settings.discovery.code_number_links:  # number links (no LLM call), right after the price links
        for k in ("number_families", "number_links_saved", "number_links_reproposed", "number_link_duplicates",
                  "number_links_held", "number_links_check_failed", "number_lists_deferred"):
            t.add_row(k, str(getattr(report, k)))
    if settings.discovery.title_screen:  # title screen (before the groups)
        for k in ("screen_calls", "screen_events", "screen_pending", "screen_pairs"):
            t.add_row(k, str(getattr(report, k)))
    t.add_row("rules_changed", str(len(report.rules_changed)))
    t.add_row("groups_reopened", str(len(report.groups_reopened)))
    t.add_row("clarifications_failed", str(len(report.clarifications_failed)))
    t.add_row("groups_by_tier", summarize_mapping(report.groups_by_tier))
    t.add_row("cost_usd (API-equivalent)", f"{report.cost_usd:.4f}")
    t.add_row("day_cost_usd (API-equivalent, all runs)", f"{report.day_cost_usd:.4f}")
    t.add_row("profile", report.profile)
    t.add_row("groups_built / unseen at start", f"{report.groups_built} / {report.groups_unseen}")
    t.add_row("groups_skipped", summarize_mapping(report.groups_skipped))
    t.add_row("provenance (k/n runs)", summarize_mapping(report.provenance_histogram))
    t.add_row("stop_reason", report.stop_reason or "-")
    t.add_row("resume_after", report.resume_after or "-")
    t.add_row("remaining groups / proposer calls", f"{report.remaining_groups} / {report.remaining_calls}")
    out.print(t)
    for e in report.errors:
        err_console().print(f"[yellow]{escape(str(e))}[/yellow]")
    print_rules_changed(changes)
    if report.stop_reason == STOP_DEADLINE:
        out.print("[yellow]stop time reached - no group started after it; the next run goes on.[/yellow]")
    if report.usage_limit_reached:
        out.print("[yellow]Claude plan usage limit reached - unfinished groups will be retried next run.[/yellow]")
    if report.cost_cap:
        out.print(f"[yellow]stopped by the cost cap discovery.{escape(report.cost_cap)} (API-equivalent USD) - "
                  "the remaining groups wait for the next run.[/yellow]")
    if report.screen_pending:
        out.print(f"title screen: {report.screen_pending} event(s) not screened yet - the next run goes on "
                  "(no candidate group is analysed before the screen is complete).")
    if report.pending:
        out.print(f"{report.pending} relationship(s) saved PROPOSED (discovery.verify_mode = on_demand): "
                  "`apab discover verify` verifies them (those `apab observe` saw first).")
    if report.ladders_saved or report.ladders_reproposed:
        out.print(f"{report.ladders_saved + report.ladders_reproposed} code ladder(s) saved PROPOSED (verified on "
                  "demand in either verify_mode): `apab discover verify` verifies them.")
    if report.price_links_saved or report.price_links_reproposed:
        out.print(f"{report.price_links_saved + report.price_links_reproposed} price-link relationship(s) saved "
                  "PROPOSED (verified on demand in either verify_mode): `apab discover verify` verifies them.")
    if report.number_links_saved or report.number_links_reproposed:
        out.print(f"{report.number_links_saved + report.number_links_reproposed} number-link relationship(s) saved "
                  "PROPOSED (verified on demand in either verify_mode): `apab discover verify` verifies them.")


# ---------------------------------------------------------------- discover verify (verification on demand)


@discover_app.command("verify")
def discover_verify(
    ctx: typer.Context,
    observe_db: Annotated[Path | None, typer.Option(
        "--observe-db", help="observe.db whose windows order the queue (default: <data_dir>/observe.db; read-only).")]
    = None,
    include_all: Annotated[bool, typer.Option(
        "--all", help="Also every PROPOSED relationship without observation windows (top tier first, then by "
                      "event liquidity).")] = False,
    max_relationships: Annotated[int | None, typer.Option("--max", help="Relationships per pass (default: all).")]
    = None,
    loop: Annotated[float | None, typer.Option(
        "--loop", help="After a pass, wait SECONDS and read the queue again, until Ctrl-C.")] = None,
    dry_run: Annotated[bool, typer.Option("--dry-run", help="Show the queue; no LLM call, nothing written.")] = False,
    backend: _BackendOption = None,
    allow_api_billing: _BillingOption = False,
    as_json: Annotated[bool, typer.Option("--json", help="Print the report as JSON.")] = False,
    wait_lock: _WaitLockOption = 0.0,
    from_requests: Annotated[bool, typer.Option(
        "--from-requests", help="Answer the verification requests `apab observe` writes to observe.db (sample / near"
                                " / open), polling every --poll-s until Ctrl-C; results in verification_results.")]
    = False,
    poll_s: Annotated[float, typer.Option("--poll-s", help="--from-requests: seconds between polls.")] = 5.0,
    once: Annotated[bool, typer.Option("--once", help="--from-requests: one pass, then stop.")] = False,
) -> None:
    """Verify PROPOSED relationships on demand: those observed first (best window first), with --all
    the rest. Deterministic checks again, verdict-template reuse with audits, then num_verifiers
    verifiers; the discovery cost caps and max_llm_calls_per_run apply to the invocation. With
    --from-requests: answer the observer's requests instead (discovery.verify_max_per_day /
    verify_max_per_window relationships; the discovery lock is taken per verification)."""
    from apab.discovery.verify import VerifyReport, verify_relationships

    if from_requests:
        _verify_from_requests(ctx, observe_db, poll_s=poll_s, once=once, dry_run=dry_run,
                              backend=backend, allow_api_billing=allow_api_billing, as_json=as_json,
                              wait_lock=wait_lock)
        return
    if wait_lock < 0:
        _fail("--wait-lock must be >= 0 seconds", EXIT_CONFIG)
    if max_relationships is not None and max_relationships < 0:
        _fail("--max must be >= 0", EXIT_CONFIG)
    if loop is not None and not (loop >= 0):
        _fail("--loop must be >= 0 seconds", EXIT_CONFIG)
    st = _state(ctx)
    out = err_console() if as_json else console()
    settings = st.settings()
    llm: Any = None
    if not dry_run:
        llm, settings = _llm_backend(settings, backend, allow_api_billing, "on-demand verification", out)
        if llm is None:
            console().print("LLM backend is 'none': nothing to verify (use --dry-run to see the queue).")
            return
    path = observe_db if observe_db is not None else observe_db_path(settings)
    if observe_db is None and not path.is_file():
        out.print(f"no observation database at {path} (run `apab observe`): only --all queues anything",
                  markup=False)
        path = None
    lock = None if dry_run else _discovery_lock(settings, wait_lock)  # a dry run writes nothing
    db = st.db()
    report = VerifyReport()

    async def go() -> None:
        gamma = None if dry_run else make_gamma(settings)  # refreshes the clarifications before verifying
        try:
            await verify_relationships(db, settings, llm, observe_db=path, include_all=include_all,
                                       max_relationships=max_relationships, gamma=gamma, dry_run=dry_run,
                                       loop_seconds=loop, report=report)
        finally:
            if gamma is not None:
                await gamma.aclose()

    try:
        asyncio.run(go())
    except KeyboardInterrupt:
        out.print("stopped")
    finally:
        db.close()
        if lock is not None:
            lock.release()
    if as_json:
        typer.echo(json.dumps(vars(report), indent=2, default=str))
        return
    print_verify(console(), report)


def _verify_from_requests(ctx: typer.Context, observe_db: Path | None, *, poll_s: float, once: bool, dry_run: bool,
                          backend: Any, allow_api_billing: bool, as_json: bool, wait_lock: float) -> None:
    """`apab discover verify --from-requests` (apab.discovery.verify.verify_from_requests)."""
    from apab.discovery.verify import RequestReport, verify_from_requests

    if wait_lock < 0:
        _fail("--wait-lock must be >= 0 seconds", EXIT_CONFIG)
    if not (poll_s > 0):
        _fail("--poll-s must be > 0 seconds", EXIT_CONFIG)
    st = _state(ctx)
    out = err_console() if as_json else console()
    settings = st.settings()
    llm: Any = None
    if not dry_run:
        llm, settings = _llm_backend(settings, backend, allow_api_billing, "verification from requests", out)
        if llm is None:
            console().print("LLM backend is 'none': nothing to verify (use --dry-run to see the requests).")
            return
    path = observe_db if observe_db is not None else observe_db_path(settings)
    if not path.is_file():
        _fail(f"no observation database at {path} (run `apab observe`)")
    db = st.db()
    report = RequestReport()

    async def go() -> None:
        gamma = None if dry_run else make_gamma(settings)
        try:
            await verify_from_requests(db, settings, llm, observe_db=path, gamma=gamma, poll_s=poll_s, once=once,
                                       dry_run=dry_run, wait_lock_s=wait_lock, report=report)
        finally:
            if gamma is not None:
                await gamma.aclose()

    try:
        asyncio.run(go())
    except KeyboardInterrupt:
        out.print("stopped")
    finally:
        db.close()
    if as_json:
        typer.echo(json.dumps(vars(report), indent=2, default=str))
        return
    t = Table(title="verification from requests" + (" (dry run: nothing verified)" if dry_run else ""))
    t.add_column("metric")
    t.add_column("value", justify="right")
    for k in ("passes", "requests", "pending", "answered", "verified", "reused", "error_rows", "llm_calls",
              "lock_busy", "capped", "stopped"):
        t.add_row(k, escape(str(getattr(report, k))))
    for trig, n in report.by_trigger.items():  # the last pass, per trigger
        t.add_row(f"{trig}: answered / verified / waiting / allowed",
                  escape(f"{n['answered']} / {n['verified']} / {n['waiting']} / {'-' if n['allowed'] is None else n['allowed']}"))
    console().print(t)
    for item in report.items[:50]:
        console().print(escape(f"  {item['trigger']:<6} {item['rid']} (request {item['req_id']})"))


def _id_of_line(line: str) -> str:
    """A relationship id of a --from-file line: before a '#' comment and a tab (the reason column
    of ``study judge-sample``)."""
    return line.split("#", 1)[0].split("\t", 1)[0].strip()


def _write_rows(path: Path, rows: list[dict[str, Any]]) -> None:
    """Write the --out rows whole to a temporary file next to ``path``, then rename it over
    ``path`` (atomic): a reader, a kill or a power cut sees the old list or the new one, never
    half a file."""
    p = path.expanduser()
    tmp = p.with_name(p.name + ".part")
    tmp.write_text(json.dumps(rows, indent=2, default=str) + "\n", encoding="utf-8")
    os.replace(tmp, p)


def _judge_out_start(out_path: Path | None, resume: bool, model: str) -> tuple[dict[str, dict[str, Any]], set[str]]:
    """The rows an --out file already holds (id -> row) and the ids judged there (a verdict, no
    error). An existing non-empty file without --resume, a file that is not a list of rows, or
    rows of another judge model are refused (two models' verdicts in one file mix two opinions)."""
    if out_path is None:
        if resume:
            _fail("--resume needs --out FILE (the file to continue)", EXIT_CONFIG)
        return {}, set()
    p = out_path.expanduser()
    if not p.is_file() or not p.read_text(encoding="utf-8").strip():
        return {}, set()
    if not resume:
        _fail(f"--out {out_path} exists: add --resume to continue it, or give another path", EXIT_CONFIG)
    try:
        rows = json.loads(p.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        _fail(f"--out {out_path}: not readable as JSON: {exc}", EXIT_CONFIG)
    if not isinstance(rows, list) or not all(isinstance(r, dict) and r.get("id") for r in rows):
        _fail(f"--out {out_path}: not a list of judge rows", EXIT_CONFIG)
    others = sorted({str(r["judge_model"]) for r in rows if r.get("judge_model") and r["judge_model"] != model})
    if others:
        _fail(f"--out {out_path} holds rows of another judge model ({', '.join(others)}); this run's is {model}: "
              "use another file", EXIT_CONFIG)
    kept = {str(r["id"]): r for r in rows}
    done = {rid for rid, r in kept.items() if r.get("verdict") is not None and not r.get("error")}
    return kept, done


@discover_app.command("judge")
def discover_judge(
    ctx: typer.Context,
    ids: Annotated[list[str] | None, typer.Option("--id", help="A relationship id (repeat for several).")] = None,
    from_file: Annotated[Path | None, typer.Option("--from-file", help="A file of relationship ids, one per line "
                                                   "('#' starts a comment); added after the --id ones.")] = None,
    notes: Annotated[list[str] | None, typer.Option("--note", help="A verifier note added for this call only "
                                                    "(repeat for several), e.g. arrow_test; the config is not "
                                                    "changed.")] = None,
    out_path: Annotated[Path | None, typer.Option("--out", help="Also write the rows as JSON to this file "
                                                  "(with arrow_tests under the arrow_test note), rewritten after "
                                                  "each relationship: a stop leaves every row judged so far. An "
                                                  "existing file is only continued with --resume.")] = None,
    model: Annotated[str | None, typer.Option("--model", help="The judge's model for this call only, instead of "
                                              "discovery.verifier_model: a second opinion, kept in the --out "
                                              "file only (never stored as a verdict).")] = None,
    effort: Annotated[str | None, typer.Option("--effort", help="The judge's effort for this call only, instead of "
                                               "discovery.verifier_effort (low, medium, high, xhigh, max).")] = None,
    max_judged: Annotated[int | None, typer.Option("--max", min=0, help="Judge at most this many relationships; "
                                                   "the rest are reported as not judged.")] = None,
    resume: Annotated[bool, typer.Option("--resume", help="Continue the --out file: the ids it already holds with a "
                                         "verdict are skipped, the others judged and added.")] = False,
    backend: _BackendOption = None,
    allow_api_billing: _BillingOption = False,
    as_json: Annotated[bool, typer.Option("--json", help="Print the verdicts as JSON.")] = False,
) -> None:
    """The nightly judge on these relationships, whatever their status: decide only, one judge
    (discovery.verify_requests_num_verifiers), no template, no clarification fetch. Prints the
    verdict, failure category, confidence, issues and the judge's time; writes nothing but the
    llm_calls rows (no verification_results row, no status, no template). Judged as of its first
    request (the observation database's, else its creation): a check of the markets' state of
    today (closed, not tradeable) does not decide; each one skipped that way is printed.
    The judge is never shown how a market resolved, its prices or whether it is tradeable now.
    --note adds verifier notes for this call only (to try a note against the run's config).
    --model / --effort: another model judges (a second opinion): its rows go to --out only, the
    nightly judge's stored verdicts are never touched. --max N and --resume (with --out) let a
    long run stop and continue without judging an id twice."""
    from apab.config import PROMPT_NOTES
    from apab.discovery.verify import STATE_OF_TODAY, judge_relationships, with_judge_model

    wanted = list(ids or [])
    if from_file is not None:
        try:
            lines = from_file.expanduser().read_text(encoding="utf-8").splitlines()
        except OSError as exc:
            _fail(f"--from-file: {exc}", EXIT_CONFIG)
        wanted += [_id_of_line(x) for x in lines if _id_of_line(x)]
    wanted = list(dict.fromkeys(wanted))
    if not wanted:
        _fail("give the relationships to judge: --id and/or --from-file", EXIT_CONFIG)
    extra = list(dict.fromkeys(notes or []))
    bad = [n for n in extra if n not in PROMPT_NOTES]
    if bad:
        _fail(f"--note: unknown note(s) {', '.join(bad)}; known: {', '.join(PROMPT_NOTES)}", EXIT_CONFIG)
    st = _state(ctx)
    try:
        asked = with_judge_model(st.settings(), model, effort).discovery
    except ValueError as exc:
        _fail(str(exc), EXIT_CONFIG)
    kept, done = _judge_out_start(out_path, resume, asked.verifier_model)
    todo = [x for x in wanted if x not in done]
    out = err_console() if as_json else console()
    if done:
        out.print(f"--resume: {len(wanted) - len(todo)} of {len(wanted)} id(s) already judged in {out_path}, skipped",
                  markup=False)
    if not todo:
        out.print("nothing left to judge", markup=False)
        return
    llm, settings = _llm_backend(st.settings(), backend, allow_api_billing, "the judge", out)
    if llm is None:
        _fail("LLM backend is 'none': nothing to judge")
    path = observe_db_path(settings)  # the time of each one's first request (the prompt's "now")

    def keep(row: dict[str, Any]) -> None:  # every row judged, written at once (a stop keeps them)
        kept[str(row["id"])] = row
        if out_path is not None:
            _write_rows(out_path, list(kept.values()))

    db = st.db()
    try:
        rows = asyncio.run(judge_relationships(db, settings, llm, todo, observe_db=path if path.is_file() else None,
                                               notes=extra, model=model, effort=effort, max_judged=max_judged,
                                               on_row=keep))
    finally:
        db.close()
    left = [r for r in rows if r.get("not_judged")]
    if out_path is not None:
        out.print(f"{len(rows) - len(left)} row(s) written to {out_path} ({len(kept)} in the file); {len(left)} not judged"
                  + (" (run again with --resume)" if left else ""), markup=False)
    if as_json:
        typer.echo(json.dumps(rows, indent=2, default=str))
        return
    for r in rows:
        console().print(f"{r['id']} ({r.get('status')}): {r.get('title') or ''}", markup=False)
        if r.get("not_judged"):
            console().print(f"  not judged: {r.get('error')}", markup=False)
            continue
        skipped = [str(x).removeprefix(STATE_OF_TODAY + ": ") for x in r.get("state_of_today") or []]
        console().print(f"  skipped as state of today (not deciding): {'; '.join(skipped) or 'none'}", markup=False)
        if r.get("error"):
            console().print(f"  error: {r['error']}", markup=False)
            continue
        console().print(f"  verdict {r.get('verdict')}, {r.get('failure_category')}, confidence "
                        f"{r.get('confidence')}, {r.get('calls')} call(s), {r.get('judge_s')} s, "
                        f"model {r.get('model')}, tokens {r.get('input_tokens')}/{r.get('output_tokens')}, "
                        f"API-equivalent {r.get('api_cost_usd')} USD", markup=False)
        for issue in r.get("issues") or []:
            if not str(issue).startswith(STATE_OF_TODAY):  # printed above
                console().print(f"  - {issue}", markup=False)
        for t in r.get("arrow_tests") or []:
            console().print(f"  arrow {t.get('constraint')}: {'holds' if t.get('holds') else 'FAILS'} "
                            f"({t.get('test_world')})", markup=False)


@discover_app.command("judge-conflicts")
def discover_judge_conflicts(
    ctx: typer.Context,
    as_json: Annotated[bool, typer.Option("--json", help="Print the result as JSON.")] = False,
) -> None:
    """The consistency pass over the stored verdicts of the judge (verification_results), alone and
    read-only, no model call: the same implication (on condition ids, whatever the aliases) judged
    valid in one relationship and wrong_direction in another, and reversed implications both judged
    valid. Each is a conflict; prints the count, the ids and the implications."""
    from apab.discovery.verify import judge_conflicts

    st = _state(ctx)
    db = st.db()
    try:
        result = judge_conflicts(db)
    finally:
        db.close()
    if as_json:
        typer.echo(json.dumps(result, indent=2, default=str))
        return
    by = ", ".join(f"{k} {v}" for k, v in result["by_kind"].items())
    console().print(f"{result['conflicts']} conflict(s) among {result['verdicts']} verdict(s) ({by})", markup=False)
    for c in result["items"]:
        console().print(f"{c['id']}: valid {', '.join(c['valid'])}" + (f"; wrong_direction {c['other']}"
                                                                        if c["other"] else ""), markup=False)
        for rid, arrows in c["arrows"].items():
            console().print(f"  {rid}: {'; '.join(arrows)}", markup=False)


# ------------------------------------------------------------------- the judge on the first window

judge_open_app = typer.Typer(no_args_is_help=True,
                             help="The judge on the first window (docs/judge_open.md): watch (resident, the default "
                                  "mode), run (one tick, the fallback), pause, resume, status, install-launchd.")
discover_app.add_typer(judge_open_app, name="judge-open")


def _config_file(ctx: typer.Context) -> Path:
    st = _state(ctx)
    st.settings()  # fails cleanly on a bad config
    return st.config_path.expanduser().absolute()


@judge_open_app.command("watch")
def judge_open_watch(
    ctx: typer.Context,
    in_process: Annotated[bool, typer.Option("--in-process", help="Stay in this process (keeps the command "
                                             "line's imports resident) instead of handing over to the lean "
                                             "`python -m apab.discovery.judge_open watch`.")] = False,
) -> None:
    """The resident watcher: polls every discovery.judge_open_poll_s, starts a tick (a child
    process) when fresh open requests wait and every gate passes. Ends on SIGTERM / SIGINT (exit
    0), restarts itself cleanly above judge_open_rss_restart_mb or after judge_open_max_uptime_h
    (exit 0, KeepAlive starts it again). Exit 4: another watcher runs; 3: its watchdog ended a hung
    loop; 5: an unexpected error (the state file names it)."""
    from apab.discovery import judge_open

    path = _config_file(ctx)
    if not in_process and hasattr(os, "execv"):
        os.execv(sys.executable, [sys.executable, "-m", "apab.discovery.judge_open", "watch", "--config", str(path)])
    raise typer.Exit(judge_open.watch_main(path))


@judge_open_app.command("run")
def judge_open_run(
    ctx: typer.Context,
    as_json: Annotated[bool, typer.Option("--json", help="Print the tick's summary as JSON.")] = False,
    dry_run: Annotated[bool, typer.Option("--dry-run", help="The gates, the budgets and the queue only: no lock, "
                                          "no call, no write (the catalog is opened read-only).")] = False,
    max_judgements: Annotated[int | None, typer.Option("--max-judgements", min=0,
                                                       help="Judge at most K relationships (a trial run).")] = None,
) -> None:
    """One tick: the gates, then the fresh open requests judged until none is left or
    discovery.judge_open_max_tick_s. Exit 0 (any gate included), 1 when refused
    (verify_requests_change_status, or the backend's billing guard / login)."""
    from apab.discovery.judge_open_tick import tick_main

    raise typer.Exit(tick_main(_config_file(ctx), as_json=as_json, dry_run=dry_run, max_judgements=max_judgements))


@judge_open_app.command("pause")
def judge_open_pause(
    ctx: typer.Context,
    hours: Annotated[float | None, typer.Option("--hours", min=0.0, help="End the pause by itself after H "
                                                "hours (default: until `resume`).")] = None,
) -> None:
    """Pause the judge: nothing new starts (a judgement in flight ends). The observer is not touched."""
    from apab.discovery import judge_open

    data = judge_open.write_pause(_state(ctx).settings(), judge_open.wall_now_ms(), hours or None)
    console().print(f"judge on open paused (until {data['until'] or 'resume'})", markup=False)


@judge_open_app.command("resume")
def judge_open_resume(ctx: typer.Context) -> None:
    """Remove the pause file."""
    from apab.discovery import judge_open

    removed = judge_open.remove_pause(_state(ctx).settings())
    console().print("judge on open resumed" if removed else "judge on open was not paused", markup=False)


@judge_open_app.command("status")
def judge_open_status(
    ctx: typer.Context,
    as_json: Annotated[bool, typer.Option("--json", help="Print the state file and the gates now as JSON.")] = False,
) -> None:
    """The state file (written by the watcher and its ticks) and the gates as they are now."""
    from apab.discovery import judge_open

    info = judge_open.status(_state(ctx).settings())
    if as_json:
        typer.echo(json.dumps(info, indent=2, default=str))
        return
    console().print(judge_open.status_line(info), markup=False)


@judge_open_app.command("install-launchd")
def judge_open_install_launchd(
    ctx: typer.Context,
    mode: Annotated[str, typer.Option("--mode", help="watch: the resident watcher, KeepAlive (the default); tick: "
                                      "one tick every --every seconds (the fallback).")] = "watch",
    every: Annotated[float | None, typer.Option("--every", help="tick mode: seconds between ticks (default "
                                                "discovery.judge_open_interval_s).")] = None,
    print_only: Annotated[bool, typer.Option("--print", help="Print the plist instead of writing it.")] = False,
    replace: Annotated[bool, typer.Option("--replace", help="Overwrite a plist of this label that runs another "
                                          "config.")] = False,
    label: Annotated[str, typer.Option("--label", help="The LaunchAgent's label and file name (a trial from "
                                       "another config: its own label).")] = "com.apab.judge-open",
) -> None:
    """Write ~/Library/LaunchAgents/<label>.plist for the judge on the first window (docs/judge_open.md).
    Prints the launchctl bootstrap / bootout commands; never runs them, never sudo."""
    from apab.daily import EXIT_NOT_STARTED, install_judge_open_launchd

    try:
        install_judge_open_launchd(_state(ctx).settings(), _config_file(ctx), mode=mode, every=every,
                                   print_only=print_only, replace=replace, label=label)
    except ValueError as exc:
        err_console().print(str(exc), markup=False, style="red")
        raise typer.Exit(EXIT_NOT_STARTED) from exc


@discover_app.command("import-seed")
def discover_import_seed(
    ctx: typer.Context,
    source: Annotated[Path, typer.Option("--from", help="Benchmark directory with <sample>/pairs/gold.json and score "
                                                        "files (a coverage-benchmark directory); only read.")],
    name: Annotated[str, typer.Option("--name", help="Seed name: provenance label import:<name>.")] = "opus_only_v1",
    dry_run: Annotated[bool, typer.Option("--dry-run", help="Count and check; save nothing.")] = False,
    as_json: Annotated[bool, typer.Option("--json", help="Print the report as JSON.")] = False,
) -> None:
    """Import the judged-valid constraint atoms only the strongest proposer found in the benchmark:
    one relationship per atom whose legs are all open now, saved PROPOSED (REJECTED when the
    deterministic checks fail) with provenance import:<name>. A second import changes nothing."""
    from apab.discovery.seed import SeedError, import_seed

    st = _state(ctx)
    settings = st.settings()
    lock = None if dry_run else _discovery_lock(settings, 0.0)
    db = st.db()
    try:
        report = import_seed(db, settings, source, name=name, dry_run=dry_run)
    except SeedError as exc:
        _fail(str(exc), EXIT_CONFIG)
    finally:
        db.close()
        if lock is not None:
            lock.release()
    if as_json:
        typer.echo(json.dumps(report.as_dict(), indent=1, sort_keys=True))
        return
    out = console()
    verb = "would import" if dry_run else "imported"
    out.print(f"seed import:{escape(name)}{' (dry run: nothing written)' if dry_run else ''}: {report.atoms} atoms, "
              f"{report.judged_valid} judged valid, {report.live} live, {report.dead} dead -> "
              f"{report.relationships} relationship(s)")
    out.print(f"  {verb} [bold]{report.imported}[/bold] ({report.proposed} PROPOSED, {report.rejected} REJECTED by the "
              f"deterministic checks); already stored: {report.already}; by stratum: "
              f"{summarize_mapping(report.by_stratum)}")
    if report.not_valid:
        out.print(f"  not imported (judge): {summarize_mapping(report.not_valid)}")
    for sample, counts in report.samples.items():
        out.print(f"  {escape(sample)}: {summarize_mapping(counts)}")
    for example in report.dead_examples:
        out.print(f"  dead: {escape(example)}")
    if report.imported == 0 and report.already and not dry_run:
        out.print("nothing changed: every relationship of the seed was stored already")


@discover_app.command("plan")
def discover_plan(
    ctx: typer.Context,
    profile: _ProfileOption = None,
    as_json: Annotated[bool, typer.Option("--json", help="Print the plan as JSON.")] = False,
) -> None:
    """What `apab discover llm` would do, without any LLM call: events to screen and screen calls,
    candidate groups by kind and strength, proposer calls, and what is left of the whole pass."""
    from apab.discovery.plan import discovery_plan

    st = _state(ctx)
    settings = _with_profile(st.settings(), profile)
    db = st.db()
    try:
        plan = discovery_plan(db, settings)
    finally:
        db.close()
    if as_json:
        typer.echo(json.dumps(plan, indent=1, sort_keys=True))
        return
    t = Table(title=f"discovery plan (profile {plan['profile']}; no LLM call)")
    t.add_column("item")
    t.add_column("value", justify="right")
    for k, v in plan.items():
        t.add_row(k, escape(summarize_mapping(v) if isinstance(v, dict) else str(v)))
    console().print(t)


def print_verify(out: Console, report: Any) -> None:
    """`apab discover verify`: the counts, then (dry run) the queue."""
    t = Table(title="verification on demand" + (" (dry run: nothing verified)" if report.dry_run else ""))
    t.add_column("metric")
    t.add_column("value", justify="right")
    for k in ("queued", "from_observe", "examined", "verified", "activated", "rejected", "rejected_by_checks",
              "template_reused", "template_audited", "template_disagreed", "skipped", "llm_calls", "passes"):
        t.add_row(k, str(getattr(report, k)))
    t.add_row("suspended_by_audit", str(len(report.suspended_by_audit)))
    t.add_row("cost_usd (API-equivalent)", f"{report.cost_usd:.4f}")
    t.add_row("day_cost_usd (API-equivalent, all runs)", f"{report.day_cost_usd:.4f}")
    out.print(t)
    if report.observe_error:
        err_console().print(f"[yellow]observation database not read: {escape(report.observe_error)}[/yellow]")
    if report.dry_run and report.items:
        q = Table(title="queue")
        for col in ("#", "id", "reason", "windows", "peak profit", "duration s", "tier", "template", "title"):
            q.add_column(col, overflow="fold")
        for i, item in enumerate(report.items, 1):
            peak = item.get("peak_profit")
            q.add_row(str(i), escape(str(item["id"])), item["reason"], str(item["windows"]),
                      "-" if peak is None else f"{peak:.4f}", f"{item['duration_s']:.0f}", escape(item["tier"] or "-"),
                      escape(str(item.get("template"))), escape(_short(str(item.get("title") or ""))))
        out.print(q)
    for e in report.errors:
        err_console().print(f"[yellow]{escape(str(e))}[/yellow]")
    if report.cost_cap:
        out.print(f"[yellow]stopped by the cost cap discovery.{escape(report.cost_cap)} (API-equivalent USD) - "
                  "the rest waits for the next run.[/yellow]")
    elif report.stopped:
        out.print(f"[yellow]stopped early: {escape(report.stopped)}[/yellow]")


@discover_app.command("compare")
def discover_compare(
    ctx: typer.Context,
    groups: Annotated[int, typer.Option("--groups", help="Top-tier groups to compare (best first).")] = 20,
    backend: _BackendOption = None,
    allow_api_billing: _BillingOption = False,
    as_json: Annotated[bool, typer.Option("--json", help="Print the full result as JSON.")] = False,
) -> None:
    """Recall check: the bulk proposer (discovery.bulk_proposer_model) on top-tier groups the top
    proposer already analysed. Proposals only: nothing is verified or saved (only the LLM calls are
    recorded); the discovery cost caps and max_llm_calls_per_run apply."""
    from apab.discovery.compare import compare_proposers

    if groups < 0:
        _fail("--groups must be >= 0", EXIT_CONFIG)
    st = _state(ctx)
    out = console()
    llm, settings = _llm_backend(st.settings(), backend, allow_api_billing, "the proposer comparison",
                                 err_console() if as_json else out)
    if llm is None:
        out.print("LLM backend is 'none': nothing to compare.")
        return
    db = st.db()
    try:
        result = asyncio.run(compare_proposers(db, settings, llm, groups=groups))
    finally:
        db.close()
    if as_json:
        typer.echo(json.dumps(result, indent=2, default=str))
        return
    print_compare(out, result)


def _share_text(x: float | None) -> str:
    return "-" if x is None else f"{x * 100:.1f}%"


def print_compare(out: Console, res: Mapping[str, Any]) -> None:
    """`apab discover compare`: totals, then one row per group and the relationships found by one
    proposer only."""
    tot = res.get("totals") or {}
    effort = res.get("bulk_effort") or "default effort"
    t = Table(title=f"bulk proposer {escape(str(res.get('bulk_model')))} ({escape(str(effort))}) vs the top proposer")
    t.add_column("metric")
    t.add_column("value", justify="right")
    for label, value in (
        ("groups requested / eligible / compared",
         f"{res.get('groups_requested', 0)} / {res.get('groups_eligible', 0)} / {res.get('groups_compared', 0)}"),
        ("LLM calls", str(res.get("llm_calls", 0))),
        ("relationships proposed: top / bulk", f"{tot.get('top', 0)} / {tot.get('bulk', 0)}"),
        ("found by both", str(tot.get("both", 0))),
        ("only the top proposer", str(tot.get("only_top", 0))),
        ("only the bulk proposer", str(tot.get("only_bulk", 0))),
        ("recall (both / top)", _share_text(res.get("recall"))),
        ("recall on the top proposer's verified relationships",
         f"{_share_text(res.get('recall_verified'))} ({tot.get('top_verified_found', 0)}/{tot.get('top_verified', 0)})"),
        ("cost (API-equivalent USD)", f"{float(res.get('cost_usd') or 0.0):.4f}"),
        ("today, all runs (API-equivalent USD)", f"{float(res.get('day_cost_usd') or 0.0):.4f}"),
    ):
        t.add_row(label, value)
    out.print(t)
    entries = res.get("groups") or []
    if entries:
        g = Table(title="per group")
        for col in ("rank", "group", "markets", "both", "only top", "only bulk", "error"):
            g.add_column(col, overflow="fold")
        for e in entries:
            g.add_row(str(e.get("rank")), escape(str(e.get("key", ""))[:16]), str(e.get("markets")),
                      str(len(e.get("both", []))), str(len(e.get("only_top", []))), str(len(e.get("only_bulk", []))),
                      escape(str(e.get("error") or "")))
        out.print(g)
        for e in entries:
            for item in e.get("only_top", []):
                out.print(f"  missed by the bulk proposer: {escape(str(item.get('title') or item.get('id')))} "
                          f"({escape(str(item.get('status') or 'never saved'))})")
            for item in e.get("only_bulk", []):
                out.print(f"  only the bulk proposer: {escape(str(item.get('title') or item.get('id')))}")
    if res.get("stopped"):
        out.print(f"[yellow]stopped early: {escape(str(res['stopped']))}[/yellow]")
    for e in res.get("errors") or []:
        err_console().print(f"[yellow]{escape(str(e))}[/yellow]")


# ------------------------------------------------------------------ discover benchmark (gold sets, scoring)

benchmark_app = typer.Typer(
    no_args_is_help=True,
    help="Discovery benchmark: gold sets, prompt export, reply scoring, sampling, adjudication merge, live runs.",
)
discover_app.add_typer(benchmark_app, name="benchmark")
fork_cli.register(discover_app)  # discover fork / sample / sample-report (apab.discovery.fork_cli)

_GoldOption = Annotated[Path, typer.Option("--gold", help="Gold file (apab-discovery-gold JSON).")]


def _load_gold_or_fail(path: Path) -> Any:
    from apab.discovery.benchmark import BenchmarkError, load_gold

    try:
        return load_gold(path)
    except BenchmarkError as exc:
        _fail(str(exc), EXIT_CONFIG)


def _benchmark_notes(value: str | None, settings: Settings) -> list[str]:
    """--notes: comma-separated note names, "-" for none, omitted = discovery.prompt_notes."""
    from apab.config import PROMPT_NOTES

    if value is None:
        return list(settings.discovery.prompt_notes)
    notes = [] if value.strip() in ("", "-") else [x.strip() for x in value.split(",") if x.strip()]
    bad = [x for x in notes if x not in PROMPT_NOTES]
    if bad or len(set(notes)) != len(notes):
        _fail(f"--notes: distinct names of {', '.join(PROMPT_NOTES)} (or '-' for none)", EXIT_CONFIG)
    return notes


def _benchmark_now(value: str | None) -> Any:
    from apab.discovery.benchmark import BenchmarkError, parse_time

    try:
        return parse_time(value)
    except BenchmarkError as exc:
        _fail(f"--now: {exc}", EXIT_CONFIG)


@benchmark_app.command("export")
def benchmark_export(
    ctx: typer.Context,
    gold: _GoldOption,
    out_dir: Annotated[Path, typer.Option("--out", help="Directory for the prompt files and manifest.json.")],
    notes: Annotated[str | None, typer.Option(
        "--notes", help="Prompt notes, comma-separated (live_now, outcome_sets, shared_5050, deadlines, "
                        "number_lists, one_way, part_of_whole, who_and_when, after_the_event); '-' for none; "
                        "default: discovery.prompt_notes.")] = None,
    now: Annotated[str | None, typer.Option(
        "--now", help="Current time for the live_now note (ISO-8601; default: the gold file's as_of).")] = None,
) -> None:
    """One proposer prompt file per group (system text with the notes, user message, reply schema) and a
    manifest, for offline runs; their replies go to <replies>/<config>/<group>.r<k>.json."""
    from apab.discovery.benchmark import export_prompts

    gs = _load_gold_or_fail(gold)
    manifest = export_prompts(gs, out_dir, notes=_benchmark_notes(notes, _state(ctx).settings()),
                              now=_benchmark_now(now))
    console().print(f"{len(manifest['groups'])} prompt file(s) and manifest.json written to {out_dir} "
                    f"(notes: {', '.join(manifest['notes']) or 'none'}; current time: {manifest['now'] or '-'})",
                    markup=False)


def _pct(found: int, total: int) -> str:
    return f"{found}/{total} = {found / total:.0%}" if total else f"{found}/0"


@benchmark_app.command("score")
def benchmark_score(
    ctx: typer.Context,
    gold: _GoldOption,
    replies: Annotated[Path, typer.Option("--replies", help="Directory with one sub-directory per config.")],
    union: Annotated[list[str] | None, typer.Option(
        "--union", help="Also score configs together, e.g. haiku_v1+haiku_v2 (repeatable).")] = None,
    no_code: Annotated[bool, typer.Option("--no-code", help="Do not score the code ladders.")] = False,
    show_groups: Annotated[bool, typer.Option("--groups", help="Also print the recall per group.")] = False,
    as_json: Annotated[bool, typer.Option("--json", help="Print the full result as JSON.")] = False,
) -> None:
    """Score reply files against a gold file: recall per repeat and union@N, precision (supported / trap /
    unknown / malformed), mistakes (trap hits), cost, the code ladders and unions."""
    from apab.discovery.benchmark import UNION_SEP, BenchmarkError, load_replies, score

    gs = _load_gold_or_fail(gold)
    try:
        reps = load_replies(replies, gs)
        res = score(gs, reps, unions=[u.split(UNION_SEP) for u in union or []], settings=_state(ctx).settings(),
                    code=not no_code)
    except BenchmarkError as exc:
        _fail(str(exc), EXIT_CONFIG)
    if as_json:
        typer.echo(json.dumps(res, indent=2, default=str))
        return
    print_benchmark_score(console(), res, show_groups=show_groups)


def print_benchmark_score(out: Console, res: Mapping[str, Any], *, show_groups: bool = False) -> None:
    """`apab discover benchmark score`: one row per config, then the unions, trap hits and unknown proposals."""
    g = res["gold"]
    out.print(f"gold {escape(str(g['name']))}: {g['groups']} groups, {g['markets']} markets, {g['gold']} gold, "
              f"{g['traps']} traps, {g['unknown']} unknown (as of {escape(str(g.get('as_of') or '-'))})")
    t = Table(title=f"configs (recall = gold items implied, of {g['gold']})")
    for col in ("config", "reps", "found", "recall", "union@N", "sup/trap/unk/bad", "mistakes", "undec.", "USD"):
        t.add_column(col, overflow="fold")
    for name, c in res["configs"].items():
        p = c["precision"]
        cost = c["cost"]
        if cost["replies_priced"]:
            usd = f"{cost['usd']:.4f}" + (f" (+{cost['replies_unpriced']} unpriced)" if cost["replies_unpriced"] else "")
        else:
            usd = "-"
        if c["recall_mean"] is None:
            recall = "-"
        elif c["repeats"] > 1:
            recall = f"{c['recall_mean']:.0%} ({c['recall_min']:.0%}-{c['recall_max']:.0%})"
        else:
            recall = f"{c['recall_mean']:.0%}"
        t.add_row(escape(name), str(c["repeats"]), ",".join(map(str, c["found"])), recall,
                  ",".join(str(u["found"]) for u in c["union_at"]),
                  f"{p['supported']}/{p['trap']}/{p['unknown']}/{p['malformed']}",
                  ",".join(map(str, c["mistakes"])), str(c["undecided"]), usd)
    out.print(t)
    if res["unions"]:
        u = Table(title="unions (all repeats of each config)")
        for col in ("configs", "recall", "mistakes", "undecided"):
            u.add_column(col)
        for name, x in res["unions"].items():
            u.add_row(escape(name), _pct(x["found"], x["gold"]), str(x["mistakes"]), str(x["undecided"]))
        out.print(u)
    if res.get("code_error"):
        out.print(f"[yellow]{escape(res['code_error'])}[/yellow]")
    for name, c in res["configs"].items():
        for h in c["trap_hits"]:
            out.print(f"  [red]trap hit[/red] {escape(name)} r{h['repeat']} {escape(h['group'])}: "
                      f"{escape(str(h['trap']))} {escape(str(h.get('title') or ''))}")
        for e in c["missing"][:20]:
            out.print(f"  [yellow]missing reply[/yellow] {escape(name)} {escape(e['group'])} r{e['repeat']}")
        for e in c["errors"][:20]:
            out.print(f"  [yellow]failed reply[/yellow] {escape(name)} {escape(e['group'])} r{e['repeat']}: "
                      f"{escape(str(e['error']))}")
        for it in c["unknown_items"]:
            if it["listed"] is None:
                out.print(f"  unknown (to adjudicate) {escape(name)} r{it['repeat']} {escape(it['group'])}: "
                          f"{escape(_short(it['title'] or '', 70))} | {escape('; '.join(it['constraints']))}")
    if show_groups:
        gt = Table(title="found per group (per repeat)")
        names = list(res["configs"])
        gt.add_column("group")
        gt.add_column("gold", justify="right")
        for n in names:
            gt.add_column(escape(n))
        first = next(iter(res["configs"].values()), None)
        for gid in (first["groups"] if first else {}):
            row = [escape(gid), str(first["groups"][gid]["gold"])]
            row += [",".join(map(str, res["configs"][n]["groups"][gid]["found"])) for n in names]
            gt.add_row(*row)
        out.print(gt)


@benchmark_app.command("sample")
def benchmark_sample(
    ctx: typer.Context,
    db_path: Annotated[Path, typer.Option("--db", help="Catalog database to sample from (opened read-only).")],
    out_file: Annotated[Path, typer.Option("--out", help="New gold file (groups with empty gold / traps).")],
    groups: Annotated[int, typer.Option("--groups", help="Number of groups.")] = 30,
    seed: Annotated[int, typer.Option("--seed", help="Random seed (same catalog + seed = same sample).")] = 1,
    max_markets: Annotated[int, typer.Option("--max-markets", help="Markets per group at most.")] = 12,
    include_delayed: Annotated[bool, typer.Option(
        "--include-delayed", help="Keep taker-delayed (sports) markets.")] = False,
    name: Annotated[str | None, typer.Option("--name", help="Name of the gold set.")] = None,
) -> None:
    """Fresh candidate groups for a new gold file, stratified (intra / cross / mixed same-tag / mixed
    random), spread over event-liquidity buckets (< $1k included) and topics."""
    from apab.discovery.benchmark import BenchmarkError, ReadOnlyCatalog, sample_groups, save_gold

    if groups < 0 or max_markets < 2:
        _fail("--groups must be >= 0 and --max-markets >= 2", EXIT_CONFIG)
    if out_file.exists():
        _fail(f"{out_file} exists: choose another --out", EXIT_CONFIG)
    try:
        catalog = ReadOnlyCatalog(db_path)
    except BenchmarkError as exc:
        _fail(str(exc), EXIT_CONFIG)
    try:
        gs = sample_groups(catalog, _state(ctx).settings(), groups=groups, seed=seed, max_markets=max_markets,
                           include_delayed=include_delayed, name=name or "")
    finally:
        catalog.close()
    save_gold(gs, out_file)
    info = gs.extra["sample"]
    console().print(f"{len(gs.groups)} group(s) written to {out_file} (of {info['candidate_groups']} candidate "
                    f"groups): {summarize_mapping(info['picked'])}", markup=False)
    if info["shortfall"]:
        console().print(f"[yellow]too few groups for: {escape(summarize_mapping(info['shortfall']))}[/yellow]")


@benchmark_app.command("merge")
def benchmark_merge(
    gold: _GoldOption,
    adjudications: Annotated[Path, typer.Option(
        "--adjudications", help="JSON list of {group, markets, constraints, verdict, counterexample, by}.")],
    out_file: Annotated[Path, typer.Option("--out", help="Merged gold file.")],
) -> None:
    """Fold adjudicated claims into a gold file: valid -> gold, invalid / uncertain -> traps."""
    from apab.discovery.benchmark import BenchmarkError, merge_adjudications, save_gold

    gs = _load_gold_or_fail(gold)
    try:
        items = json.loads(adjudications.read_text())
    except (OSError, json.JSONDecodeError) as exc:
        _fail(f"cannot read {adjudications}: {exc}", EXIT_CONFIG)
    if not isinstance(items, list):
        _fail(f"{adjudications}: expected a JSON list", EXIT_CONFIG)
    try:
        merged, report = merge_adjudications(gs, items)
    except BenchmarkError as exc:
        _fail(str(exc), EXIT_CONFIG)
    save_gold(merged, out_file)
    console().print(f"merged into {out_file}: {len(report['gold'])} gold, {len(report['traps'])} trap(s), "
                    f"{len(report['duplicates'])} duplicate(s) skipped, {len(report['resolved_unknown'])} unknown "
                    "item(s) resolved", markup=False)


@benchmark_app.command("run")
def benchmark_run(
    ctx: typer.Context,
    gold: _GoldOption,
    configs: Annotated[list[str], typer.Option(
        "--config", help="NAME=model[:effort[:notes[:runs]]] (repeatable); notes comma-separated, '-' none.")],
    out_dir: Annotated[Path, typer.Option("--out", help="Replies directory (<config>/<group>.r<k>.json).")],
    repeats: Annotated[int, typer.Option("--repeats", help="Repeats per config and group.")] = 1,
    group: Annotated[list[str] | None, typer.Option("--group", help="Only these groups (repeatable).")] = None,
    now: Annotated[str | None, typer.Option(
        "--now", help="Current time for the live_now note (ISO-8601; default: the gold file's as_of).")] = None,
    backend: _BackendOption = None,
    allow_api_billing: _BillingOption = False,
    as_json: Annotated[bool, typer.Option("--json", help="Print the report as JSON.")] = False,
) -> None:
    """Live proposer runs on a gold file's groups. Existing reply files are kept (a re-run resumes); calls
    are recorded (purpose "benchmark") and the discovery cost caps and max_llm_calls_per_run apply."""
    from apab.discovery.benchmark import BenchmarkError, parse_run_config, run_benchmark

    if repeats < 1:
        _fail("--repeats must be >= 1", EXIT_CONFIG)
    st = _state(ctx)
    gs = _load_gold_or_fail(gold)
    try:
        parsed = [parse_run_config(c, st.settings().discovery.prompt_notes) for c in configs]
    except BenchmarkError as exc:
        _fail(str(exc), EXIT_CONFIG)
    if len({c.name for c in parsed}) != len(parsed):
        _fail("--config names must be distinct", EXIT_CONFIG)
    at = _benchmark_now(now)
    out = err_console() if as_json else console()
    llm, settings = _llm_backend(st.settings(), backend, allow_api_billing, "the benchmark run", out)
    if llm is None:
        out.print("LLM backend is 'none': nothing to run (export the prompts for an offline run instead).")
        return
    db = st.db()
    try:
        report = asyncio.run(run_benchmark(gs, parsed, repeats=repeats, out_dir=out_dir, backend=llm, db=db,
                                           settings=settings, now=at, group_ids=group))
    except BenchmarkError as exc:
        _fail(str(exc), EXIT_CONFIG)
    finally:
        db.close()
    if as_json:
        typer.echo(json.dumps(vars(report), indent=2, default=str))
        return
    out.print(f"benchmark run: {report.written} reply file(s) written, {report.skipped_existing} kept, "
              f"{report.failed} failed; {report.llm_calls} LLM call(s), {report.cost_usd:.4f} USD API-equivalent "
              f"(today, all runs: {report.day_cost_usd:.4f})", markup=False)
    for e in report.errors:
        err_console().print(f"[yellow]{escape(str(e))}[/yellow]")
    if report.stopped:
        out.print(f"[yellow]stopped early: {escape(report.stopped)} - re-run to continue.[/yellow]")



# ------------------------------------------------------------------------------------ relationships


def _parse_status(value: str | None) -> RelationshipStatus | None:
    if value is None:
        return None
    try:
        return RelationshipStatus(value.lower())
    except ValueError:
        _fail(f"unknown status {value!r}; choose one of {', '.join(s.value for s in RelationshipStatus)}",
              EXIT_CONFIG)


def _parse_kind(value: str | None) -> RelationshipKind | None:
    if value is None:
        return None
    v = value.lower().replace("-", "_")
    aliases = {"negrisk": "negrisk_partition", "intra": "intra_event", "cross": "cross_event"}
    try:
        return RelationshipKind(aliases.get(v, v))
    except ValueError:
        _fail(f"unknown kind {value!r}; choose one of {', '.join(k.value for k in RelationshipKind)}", EXIT_CONFIG)


@rel_app.command("list")
def rel_list(
    ctx: typer.Context,
    status: Annotated[str | None, typer.Option("--status", help="proposed|verified|active|rejected|...")] = None,
    kind: Annotated[str | None, typer.Option("--kind", help="negrisk_partition|intra_event|cross_event")] = None,
) -> None:
    """List relationships."""
    st = _state(ctx)
    db = st.db()
    try:
        rels = db.list_relationships(status=_parse_status(status), kind=_parse_kind(kind))
    finally:
        db.close()
    t = Table(title=f"relationships ({len(rels)})")
    for col in ("id", "kind", "status", "markets", "title", "approved_by"):
        t.add_column(col, overflow="fold")
    for r in rels:
        t.add_row(escape(r.id), str(r.kind), str(r.status), str(len(r.markets)), escape(_short(r.title, 50)),
                  escape(r.approved_by or ""))
    console().print(t)


@rel_app.command("show")
def rel_show(ctx: typer.Context, rel_id: Annotated[str, typer.Argument(help="Relationship id.")]) -> None:
    """Show one relationship in full."""
    st = _state(ctx)
    db = st.db()
    try:
        rel = db.get_relationship(rel_id)
        if rel is None:
            _fail(f"unknown relationship {rel_id}")
        markets = db.get_markets(rm.condition_id for rm in rel.markets)
    finally:
        db.close()
    out = console()
    out.print(f"[bold]{escape(rel.title)}[/bold]")
    out.print(f"id: {rel.id}\nkind: {rel.kind}\nstatus: {rel.status}\nsource: {rel.source}\n"
              f"approved: {rel.approved_by or '-'} {rel.approved_at or ''}\ncreated: {rel.created_at}  "
              f"updated: {rel.updated_at}", markup=False)
    out.print("[bold]constraints[/bold]")
    for c in rel.constraints:
        out.print(f"  {c}", markup=False)
    t = Table(title="markets")
    for col in ("alias", "condition_id", "question", "tradeable", "end"):
        t.add_column(col, overflow="fold")
    for rm in rel.markets:
        m = markets.get(rm.condition_id)
        t.add_row(escape(rm.alias), escape(rm.condition_id), escape(_short(m.question, 60)) if m else "(not in catalog)",
                  ("yes" if m.tradeable else "no") if m else "-", escape(m.end_date or "-") if m else "-")
    out.print(t)
    for rm in rel.markets:  # part of the rules: what the models saw (as of the last refresh)
        m = markets.get(rm.condition_id)
        if m is not None and m.clarifications:
            out.print(f"clarifications of {rm.alias}:", markup=False, style="bold")
            for text in m.clarifications:
                out.print(f"  - {text}", markup=False)
    if rel.reasoning:
        out.print("[bold]reasoning[/bold]")
        out.print(rel.reasoning, markup=False)
    if rel.risks:
        out.print("[bold]risks[/bold]")
        for r in rel.risks:
            out.print(f"  - {r}", markup=False)
    if rel.verification:
        out.print("[bold]verification[/bold]")
        out.print(json.dumps(rel.verification, indent=2, default=str), markup=False)


def _validate_for_trading(db: Database, settings: Settings, rel_ids: Iterable[str]) -> dict[str, str]:
    rels = [r for r in (db.get_relationship(i) for i in rel_ids) if r is not None]
    _, invalid = load_evaluators(db, settings, rels)
    return invalid


def _settle_rules_change(db: Database, rel_id: str, max_states: int) -> tuple[bool | None, str | None]:
    """Right after a person activated ``rel_id``: settle its rules-change record against the
    catalog of this moment (:func:`~apab.discovery.pipeline.settle_rules_change`), so a later
    return of a catalog state nobody reviewed is never taken as accepted. ``max_states``:
    ``strategy.max_states``, which the rules check enumerates negRisk worlds within. Returns (what
    ``settle_rules_change`` returned, the note the next rules check would suspend it with when
    the record was dropped - else None)."""
    from apab.discovery.pipeline import rules_changes, settle_rules_change

    try:
        settled = settle_rules_change(db, rel_id, max_states)
        pending = rules_changes(db, max_states).get(rel_id) if settled is False else None
    except Exception as exc:
        _fail(f"{rel_id}: activated, but its rules-change record could not be settled against the current catalog"
              f" ({type(exc).__name__}: {exc}): suspend it (apab rel suspend {rel_id}) and activate it again")
    return settled, pending


def _rules_change_note(rel: Any, settled: bool | None = None, pending: str | None = None) -> str | None:
    """A reminder when ``check_rules_changes`` suspended ``rel`` (as read before it was
    activated): why (the note of its suspension record - a rules change, new markets in a
    negRisk event, a failed exhaustiveness re-check or rules never recorded), and what the
    activation did with that record (``settled`` / ``pending``, see :func:`_settle_rules_change`):
    True - the catalog was still in the state it was suspended for, which is accepted; False -
    the catalog changed back or moved on since, so the rules it was verified on govern again
    (``pending``: why the next rules check suspends it again, if it does); None - the next rules
    check decides."""
    from apab.discovery.pipeline import RULES_CHANGE

    change = rel.verification.get(RULES_CHANGE) if isinstance(rel.verification, dict) else None
    if not isinstance(change, dict):
        return None
    note = " ".join(str(change.get("note") or "").split())
    if not note:  # a record of an earlier version: it named the changed aliases only
        aliases = ", ".join(str(a) for a in change.get("aliases") or []) or "some markets"
        note = f"the rules of {aliases} changed after it was verified"
    head = f"note: {rel.id} was suspended automatically ({change.get('at', '?')}): {note}\n"
    if settled is True:
        return (f"{head}The catalog is still in that state: the catalog changes it was suspended for are accepted (the"
                f" rules and negRisk event markets it is checked against from now on) - check them with"
                f" `apab rel show {rel.id}`")
    if settled is False:
        tail = (f" - the next rules check suspends it again: {pending} (resume it once that check has suspended it"
                " to accept the catalog as it is then)" if pending else " (the catalog matches them now)")
        return (f"{head}The catalog is no longer in the state it was suspended for, so nothing was accepted: it is"
                f" checked against the rules it was verified on again{tail}")
    return (f"{head}The next rules check decides whether the catalog changes it was suspended for are accepted - check"
            f" them with `apab rel show {rel.id}`")


@rel_app.command("approve")
def rel_approve(
    ctx: typer.Context,
    rel_ids: Annotated[list[str] | None, typer.Argument(help="Relationship ids.")] = None,
    all_verified: Annotated[bool, typer.Option("--all-verified", help="Approve every VERIFIED relationship.")] = False,
    kind: Annotated[str | None, typer.Option("--kind", help="With --all-verified: only this kind.")] = None,
    force: Annotated[bool, typer.Option("--force", help="Also approve PROPOSED/REJECTED/RETIRED ones.")] = False,
) -> None:
    """Activate relationships (the monitor trades ACTIVE ones only)."""
    st = _state(ctx)
    settings = st.settings()
    db = st.db()
    out = console()
    try:
        ids = list(rel_ids or [])
        if all_verified:
            ids += [r.id for r in db.list_relationships(status=RelationshipStatus.VERIFIED, kind=_parse_kind(kind))]
        ids = list(dict.fromkeys(ids))
        if not ids:
            _fail("nothing to approve: pass relationship ids or --all-verified")
        invalid = _validate_for_trading(db, settings, ids)
        approved = 0
        for rid in ids:
            rel = db.get_relationship(rid)
            shown = escape(rid)
            if rel is None:
                out.print(f"[red]{shown}: unknown relationship[/red]")
                continue
            if rel.status is RelationshipStatus.ACTIVE:
                out.print(f"{shown}: already active")
                continue
            if rel.status in (RelationshipStatus.PROPOSED, RelationshipStatus.REJECTED,
                              RelationshipStatus.RETIRED) and not force:
                out.print(f"[yellow]{shown}: status {rel.status} - not approved (use --force to override)[/yellow]")
                continue
            if rid in invalid:
                out.print(f"[red]{shown}: cannot be evaluated - not approved: {escape(invalid[rid])}[/red]")
                continue
            db.set_relationship_status(rid, RelationshipStatus.ACTIVE, approved_by="human", note="approved via CLI")
            settled = _settle_rules_change(db, rid, settings.strategy.max_states)
            approved += 1
            out.print(f"[green]{shown}: approved (active)[/green]")
            note = _rules_change_note(rel, *settled)
            if note:
                out.print(note, markup=False, style="yellow")
        out.print(f"approved {approved} of {len(ids)}")
    finally:
        db.close()
    if approved == 0:
        raise typer.Exit(1)


def _set_status(ctx: typer.Context, rel_id: str, status: RelationshipStatus, note: str,
                allowed_from: tuple[RelationshipStatus, ...] | None = None, approved_by: str | None = None) -> None:
    st = _state(ctx)
    db = st.db()
    try:
        rel = db.get_relationship(rel_id)
        if rel is None:
            _fail(f"unknown relationship {rel_id}")
        if allowed_from is not None and rel.status not in allowed_from:
            _fail(f"{rel_id}: status is {rel.status}; expected one of {', '.join(map(str, allowed_from))}")
        if status is RelationshipStatus.ACTIVE:
            invalid = _validate_for_trading(db, st.settings(), [rel_id])
            if invalid:
                _fail(f"{rel_id}: cannot be evaluated: {invalid[rel_id]}")
        db.set_relationship_status(rel_id, status, approved_by=approved_by, note=note)
        settled = (_settle_rules_change(db, rel_id, st.settings().strategy.max_states)
                   if status is RelationshipStatus.ACTIVE else (None, None))
    finally:
        db.close()
    console().print(f"{rel_id}: {status}", markup=False)
    reminder = _rules_change_note(rel, *settled) if status is RelationshipStatus.ACTIVE else None
    if reminder:
        console().print(reminder, markup=False, style="yellow")


@rel_app.command("reject")
def rel_reject(
    ctx: typer.Context,
    rel_id: Annotated[str, typer.Argument(help="Relationship id.")],
    reason: Annotated[str, typer.Option("--reason", help="Why (stored with the relationship).")],
) -> None:
    """Reject a relationship (never traded)."""
    _set_status(ctx, rel_id, RelationshipStatus.REJECTED, f"rejected via CLI: {reason}")


@rel_app.command("suspend")
def rel_suspend(ctx: typer.Context, rel_id: Annotated[str, typer.Argument(help="Relationship id.")]) -> None:
    """Temporarily stop trading a relationship."""
    _set_status(ctx, rel_id, RelationshipStatus.SUSPENDED, "suspended via CLI",
                allowed_from=(RelationshipStatus.ACTIVE, RelationshipStatus.VERIFIED, RelationshipStatus.PROPOSED))


@rel_app.command("resume")
def rel_resume(ctx: typer.Context, rel_id: Annotated[str, typer.Argument(help="Relationship id.")]) -> None:
    """Re-activate a suspended relationship."""
    _set_status(ctx, rel_id, RelationshipStatus.ACTIVE, "resumed via CLI",
                allowed_from=(RelationshipStatus.SUSPENDED,), approved_by="human")


# ------------------------------------------------------------------------------- positions


@positions_app.command("list")
def positions_list(
    ctx: typer.Context,
    mode: Annotated[str | None, typer.Option("--mode", help="paper (the only mode; default: every position).")] = None,
    closed: Annotated[bool, typer.Option("--closed", help="Closed positions too.")] = False,
) -> None:
    """List open positions (with --closed: every position)."""
    if mode not in (None, "paper"):
        _fail(f"--mode must be paper, not {mode!r}", EXIT_CONFIG)
    st = _state(ctx)
    db = st.db()
    try:
        rows = db.list_positions(mode=mode, status=None if closed else PositionStatus.OPEN)
    finally:
        db.close()
    t = Table(title=f"{'positions' if closed else 'open positions'} ({len(rows)})")
    for col in ("id", "mode", "status", "relationship", "entry cost", "guaranteed", "opened", "closed", "reason",
                "realised P&L"):
        t.add_column(col, overflow="fold")
    for p in rows:
        t.add_row(str(p.id), p.mode, str(p.status), escape(p.relationship_id), _fmt(p.entry_cost),
                  _fmt(p.guaranteed_payout), p.opened_at, p.closed_at or "", escape(p.close_reason or ""),
                  "-" if p.realized_pnl is None else f"{p.realized_pnl:+.4f}")
    console().print(t)


# ----------------------------------------------------------------------------------- paper


@paper_app.command("reset-consumed")
def paper_reset_consumed(
    ctx: typer.Context,
    yes: Annotated[bool, typer.Option("--yes", help="Really delete them (read the warning first).")] = False,
) -> None:
    """Delete the stored paper consumed-liquidity records (stop the monitor first).

    Paper remembers the book levels earlier runs bought, so a restarted monitor does not buy them
    again. When those records cannot be read, paper counts every level it first sees as already
    taken, run after run, until they are deleted. Deleting them lets paper buy again what earlier
    runs took, so its results can look better than real trading could do."""
    from apab.execution.paper import CONSUMED_KV_KEY

    st = _state(ctx)
    settings = st.settings()
    warning = (f"This deletes the paper consumed-liquidity records (database key {CONSUMED_KV_KEY!r}). Paper may then"
               " buy again liquidity that earlier runs already took, so its results can look better than real trading"
               " could do. Only do it when the monitor reports that the saved records cannot be read.")
    if not yes:
        _fail(f"{warning}\nNothing deleted: run it again with --yes to delete them.")
    lock = MonitorLock(settings.data_path / MONITOR_LOCK_FILENAME)
    try:
        lock.acquire()  # a running monitor would write its records back
    except MonitorAlreadyRunning as exc:
        _fail(f"{exc}. Nothing deleted.")
    except OSError as exc:
        _fail(f"cannot tell whether a monitor is running ({type(exc).__name__}: {exc}). Nothing deleted.")
    try:
        db = st.db()
        try:
            with db.transaction() as conn:
                deleted = conn.execute("DELETE FROM kv WHERE key = ?", (CONSUMED_KV_KEY,)).rowcount
        finally:
            db.close()
    finally:
        lock.release()
    out = console()
    out.print(warning, markup=False, style="yellow")
    out.print("deleted the paper consumed-liquidity records" if deleted else
              "nothing to delete: no paper consumed-liquidity records are stored", markup=False)


# ------------------------------------------------------------------------------------ scan


@app.command()
def scan(
    ctx: typer.Context,
    budget: Annotated[float | None, typer.Option("--budget", help="USDC per basket (default: per-trade limit).")] = None,
    near: Annotated[int, typer.Option("--near", help="How many near misses to show.")] = 10,
) -> None:
    """One-shot REST scan of every ACTIVE relationship: opportunities and best near misses."""
    from apab.monitor import scan_once  # trading code: `apab observe` never imports it

    st = _state(ctx)
    settings = st.settings()
    db = st.db()

    async def go() -> Any:
        clob = make_clob(settings)
        try:
            return await scan_once(settings, db, clob, budget=budget)
        finally:
            await clob.aclose()

    try:
        result = run_network(go(), "the CLOB API")
    finally:
        db.close()
    out = console()
    out.print(f"scanned {len(result.rows)} active relationships, {result.books}/{result.tokens} books, "
              f"budget {result.budget:g} USDC")
    for rid, why in result.invalid.items():
        err_console().print(f"[yellow]skipped {escape(rid)}: {escape(str(why))}[/yellow]")
    for cid, why in sorted(result.excluded.items()):
        err_console().print(f"[yellow]market {escape(cid)} not traded (CLOB check): {escape(str(why))}[/yellow]")
    opps = result.opportunities
    t = Table(title=f"opportunities ({len(opps)})")
    for col in ("relationship", "settlement", "cost", "guaranteed", "profit", "roi %", "legs"):
        t.add_column(col, overflow="fold")
    for r in opps:
        o = r.opportunity
        assert o is not None
        t.add_row(escape(r.relationship_id), str(o.settlement), _fmt(o.total_cost), _fmt(o.guaranteed_payout),
                  _fmt(o.guaranteed_profit), _fmt(o.roi * 100, 2), str(len(o.legs)))
    out.print(t)
    misses = result.near_misses(near)
    t = Table(title=f"best near misses ({len(misses)})")
    for col in ("relationship", "planned profit", "NO-basket gap", "reason"):
        t.add_column(col, overflow="fold")
    for r in misses:
        t.add_row(escape(r.relationship_id), _fmt(r.profit), _fmt(r.no_basket_gap), escape(r.reason))
    out.print(t)
    reasons: dict[str, int] = {}
    for r in result.rows:
        key = re.sub(r"[-+]?\d+(\.\d+)?", "#", r.reason)
        reasons[key] = reasons.get(key, 0) + 1
    out.print(f"reasons: {summarize_mapping(reasons)}", markup=False)


# ------------------------------------------------------------------------------------ monitor


@app.command()
def monitor(
    ctx: typer.Context,
    duration: Annotated[float | None, typer.Option("--duration", help="Seconds to run (default: until Ctrl-C).")] = None,
) -> None:
    """Run the trading monitor (WebSocket books -> detector -> paper executor: simulated fills)."""
    from apab.monitor import Monitor  # trading code: `apab observe` never imports it

    st = _state(ctx)
    settings = st.settings()
    db = st.db()
    out = console()
    out.print(f"monitor starting in [bold]{settings.execution.mode}[/bold] mode "
              "(simulated fills); Ctrl-C to stop "
              "(it first lets an order in flight finish; press Ctrl-C again to stop waiting)")
    db_path = settings.general.db_path
    out.print(f"database: {db_path if db_path == ':memory:' else Path(db_path).absolute()}; "
              f"kill switch: {settings.kill_switch_path.absolute()}", markup=False)

    async def go() -> None:
        gamma, clob = make_gamma(settings), make_clob(settings)
        try:
            await clob.server_time()  # reachability check before anything else starts
            mon = Monitor(settings, db, gamma=gamma, clob=clob, feed_factory=FEED_FACTORY,
                          install_signal_handlers=True)
            await mon.run(duration)
        finally:
            await gamma.aclose()
            await clob.aclose()

    try:
        run_network(go(), "the CLOB API")
    except MonitorAlreadyRunning as exc:
        _fail(str(exc))
    except KeyboardInterrupt:
        out.print("stopped")
    finally:
        db.close()


@observe_app.callback(invoke_without_command=True)
def observe(
    ctx: typer.Context,
    duration: Annotated[float | None, typer.Option("--duration", help="Seconds to run (default: until Ctrl-C).")] = None,
) -> None:
    """Record every arbitrage opportunity WITHOUT trading (observation study; never places orders).
    Without a subcommand: run the observer here (`apab observe supervise` keeps it running)."""
    if ctx.invoked_subcommand is not None:
        return
    st = _state(ctx)
    settings = st.settings()
    if duration is not None and not (duration >= 0):
        _fail("--duration must be >= 0 seconds", EXIT_CONFIG)
    db = st.db()
    out = console()
    out.print("observe mode: records every arbitrage opportunity and NEVER trades - no orders, no account, no "
              "credentials, no kill switch; Ctrl-C to stop")
    db_path = settings.general.db_path
    out.print(f"data dir: {settings.data_path.absolute()}; observations: {observe_db_path(settings).absolute()}; "
              f"catalog: {db_path if db_path == ':memory:' else Path(db_path).absolute()}", markup=False)
    if settings.observe.archive:
        from apab.observe.archive import ArchiveUnavailable, archive_directory, prepare_archive_dir

        try:
            archive_dir = prepare_archive_dir(archive_directory(settings))
        except ArchiveUnavailable as exc:
            db.close()
            _fail(str(exc), EXIT_CONFIG)
        out.print(f"raw-feed archive: {archive_dir.absolute()}", markup=False)

    async def go() -> None:
        gamma, clob = make_gamma(settings), make_clob(settings)
        try:
            await clob.server_time()  # reachability check before anything else starts
            if settings.observe.workers > 1:  # a coordinator and its worker processes (apab.observe.workers)
                from apab.observe.status import LOGS_DIRNAME, observe_dir
                from apab.observe.workers import Coordinator

                coordinator = Coordinator(settings, db, install_signal_handlers=True,
                                          log_dir=observe_dir(settings.general.data_dir) / LOGS_DIRNAME)
                await coordinator.run(duration)
                return
            runtime = ObserveRuntime(settings, db, gamma=gamma, clob=clob, feed_factory=FEED_FACTORY,
                                     store_factory=OBSERVE_STORE_FACTORY, observer_factory=OBSERVER_FACTORY,
                                     install_signal_handlers=True)
            await runtime.run(duration)
        finally:
            await gamma.aclose()
            await clob.aclose()

    # A study runs for weeks: one INFO line per REST request (the /books resync alone is ~2 a
    # second) would be most of the log. Failures still show (httpx warns; apab logs them).
    httpx_log = logging.getLogger("httpx")
    httpx_level = httpx_log.level
    if httpx_log.getEffectiveLevel() == logging.INFO:
        httpx_log.setLevel(logging.WARNING)
    from apab.observe.logs import install_json_logs, remove_json_logs
    from apab.observe.status import LOGS_DIRNAME, observe_dir

    json_logs = install_json_logs(observe_dir(settings.general.data_dir) / LOGS_DIRNAME,
                                  keep_days=settings.observe.log_keep_days, max_mb=settings.observe.log_max_mb)
    try:
        run_network(go(), "the CLOB API")
    except MonitorAlreadyRunning as exc:
        _fail(f"{exc} (apab observe takes the same lock: use a data directory of its own)")
    except KeyboardInterrupt:
        out.print("stopped")
    except Exception as exc:
        from apab.observe.archive import ArchiveUnavailable

        if not isinstance(exc, ArchiveUnavailable):
            raise
        _fail(str(exc), EXIT_CONFIG)
    finally:
        remove_json_logs(json_logs)
        httpx_log.setLevel(httpx_level)
        db.close()
    out.print(f"observations saved in {observe_db_path(settings).absolute()}", markup=False)


# ------------------------------------------------------------------------------------ report


@app.command()
def report(ctx: typer.Context, top: Annotated[int, typer.Option("--top", help="Best windows to list.")] = 5) -> None:
    """Opportunity windows, executions, positions / P&L by mode, LLM usage and cost."""
    from apab.discovery.pipeline import llm_usage_summary
    from apab.monitor import build_report  # trading code: `apab observe` never imports it

    st = _state(ctx)
    settings = st.settings()
    db = st.db()
    try:
        rep = build_report(db, top=top, settings=settings)
        usage = llm_usage_summary(db)
    finally:
        db.close()
    out = console()
    o = rep["opportunities"]
    med = o["median_duration_ms"]
    out.print(f"[bold]opportunity windows[/bold]: {o['windows']} ({summarize_mapping(o['by_status'])}); "
              f"median duration {'-' if med is None else f'{med / 1000:.2f} s'}")
    t = Table(title="best opportunity windows")
    for col in ("id", "relationship", "best profit", "roi %", "cost", "duration s", "obs", "status"):
        t.add_column(col, overflow="fold")
    for w in o["best"]:
        status = str(w["status"])
        if status == "executed" and w.get("note"):
            status += f" ({w['note']})"  # the execution's status: filled, partial, unwound
        t.add_row(str(w["id"]), escape(str(w["relationship_id"])), _fmt(w["best_profit"]), _fmt(w["best_roi"] * 100, 2),
                  _fmt(w["best_cost"]), _fmt(w["duration_ms"] / 1000, 2), str(w["observations"]), escape(status))
    out.print(t)

    t = Table(title="executions")
    for col in ("mode", "count", "by status", "planned cost", "actual cost"):
        t.add_column(col)
    for mode, s in sorted(rep["executions"].items()):
        t.add_row(mode, str(s["count"]), summarize_mapping(s["by_status"]), _fmt(s["planned_cost"]),
                  _fmt(s["actual_cost"]))
    out.print(t)

    t = Table(title="positions and P&L")
    for col in ("mode", "open", "exposure", "open guaranteed", "closed", "wins/losses", "partial exits",
                "realized P&L", "unwind losses", "net P&L"):
        t.add_column(col)
    for mode, s in sorted(rep["positions"].items()):
        t.add_row(mode, str(s["open"]), _fmt(s["exposure"]), _fmt(s["open_guaranteed_payout"]), str(s["closed"]),
                  f"{s['wins']}/{s['losses'] + s['losing_executions']}", str(s["realised_parts"]),
                  f"{s['realized_pnl']:+.4f}", _fmt(s["execution_losses"]), f"{s['net_pnl']:+.4f}")
    out.print(t)
    out.print("(partial exits: profit realised from part of a position before it closed; included in realized P&L."
              " unwind losses: what executions lost without leaving a position, e.g. a leg sold back after another"
              " leg failed; each counts as a loss in wins/losses. net P&L = realized P&L - unwind losses; open"
              " positions are not included)", markup=False)
    paper = rep["positions"].get("paper", {})
    if "paper_balance" in paper:
        out.print(f"paper balance: {paper['paper_balance']:.4f} (starting balance "
                  f"{settings.execution.paper_starting_balance_usd:g} + net P&L - open exposure)", markup=False)

    llm = rep["llm"]
    out.print(f"[bold]LLM usage[/bold]: {llm['calls']} calls ({llm['failures']} failed), "
              f"{llm['input_tokens']} in / {llm['output_tokens']} out tokens, "
              f"API cost {llm['cost_usd']:.4f} USD (subscription calls are recorded as 0)")
    print_llm_usage(out, usage)


def print_llm_usage(out: Console, usage: Mapping[str, Any]) -> None:
    """The "LLM usage (API-equivalent)" table of `apab report`: calls, tokens, billed and
    API-equivalent cost by purpose / tier / model, today (UTC) and in total."""
    if not usage["total"]["calls"]:
        out.print("[bold]LLM usage (API-equivalent)[/bold]: no LLM calls recorded")
        return
    t = Table(title="LLM usage (API-equivalent)")
    numeric = ("calls", "failed", "input tokens", "output tokens", "billed USD", "API-equivalent USD")
    for col in ("period", "purpose", "tier", "model", *numeric):
        t.add_column(col, justify="right" if col in numeric else "left", overflow="fold")
    for label, part in (("today (UTC)", usage["today"]), ("total", usage["total"])):
        for row in part["rows"]:
            t.add_row(label, escape(str(row["purpose"])), escape(str(row["tier"] or "-")), escape(str(row["model"])),
                      str(row["calls"]), str(row["failures"]), str(row["input_tokens"]), str(row["output_tokens"]),
                      f"{row['cost_usd']:.4f}", f"{row['api_cost_usd']:.4f}")
        t.add_row(f"[bold]{label}[/bold]", "[bold]all[/bold]", "", "", str(part["calls"]), str(part["failures"]),
                  str(part["input_tokens"]), str(part["output_tokens"]), f"{part['cost_usd']:.4f}",
                  f"[bold]{part['api_cost_usd']:.4f}[/bold]")
    out.print(t)
    out.print("(API-equivalent: the calls' tokens at Anthropic API list prices, whatever the backend - Claude "
              "subscription calls included; this is what the discovery cost caps count. billed: what was charged "
              "per token, 0 on a subscription)", markup=False)


# ------------------------------------------------------------------------------------ study

_StudyDb = Annotated[Path | None, typer.Option("--db", help="observe.db to read (default: <data_dir>/observe.db).")]
_Since = Annotated[str | None, typer.Option(
    "--since", help="Start: ISO 8601 date or time, UTC unless it has an offset (2026-11-08, 2026-11-08T14:00).")]
_Until = Annotated[str | None, typer.Option("--until", help="End (exclusive): ISO 8601 date or time.")]
_StudyCatalog = Annotated[Path | None, typer.Option(
    "--catalog", help="Catalog database that holds the relationship statuses and event tags (default: "
                      "general.db_path). The study counts only relationships verified or active there.")]
_IncludeUnverified = Annotated[bool, typer.Option(
    "--include-unverified", help="Also count PROPOSED relationships (provisional: nobody has verified them). "
                                 "Rejected, suspended, retired and unknown ones are never counted.")]


def _study_source(ctx: typer.Context, db_path: Path | None) -> tuple[Settings, Path]:
    settings = _state(ctx).settings()
    return settings, (db_path if db_path is not None else observe_db_path(settings))


def _study_catalog(settings: Settings, catalog: Path | None) -> str | Path | None:
    """The catalog the study reads statuses and tags from: ``--catalog``, else ``general.db_path``
    (None for an in-memory catalog: the study then runs unchecked and says so)."""
    if catalog is not None:
        return catalog
    path = settings.general.db_path
    return None if path == ":memory:" else path


def _study_range(since: str | None, until: str | None) -> tuple[int | None, int | None]:
    from apab.observe.analysis import parse_time

    try:
        lo = parse_time(since) if since else None
        hi = parse_time(until) if until else None
    except ValueError as exc:
        _fail(str(exc), EXIT_CONFIG)
    if lo is not None and hi is not None and hi <= lo:
        _fail("--until must be later than --since", EXIT_CONFIG)
    return lo, hi


@study_app.command("report")
def study_report(
    ctx: typer.Context,
    since: _Since = None,
    until: _Until = None,
    as_json: Annotated[bool, typer.Option("--json", help="Print the report as JSON.")] = False,
    db_path: _StudyDb = None,
    catalog_path: _StudyCatalog = None,
    include_unverified: _IncludeUnverified = False,
) -> None:
    """Coverage, opportunity windows (breakdowns, ladders, durations, gates), virtual positions and
    the near-miss landscape. Reads observe.db only (safe while `apab observe` runs). Counts only
    relationships verified or active now (status read from the catalog); what it leaves out is
    reported by status."""
    from apab.observe.analysis import StudyError, build_report, render_report

    settings, path = _study_source(ctx, db_path)
    lo, hi = _study_range(since, until)
    try:
        rep = build_report(path, since_ms=lo, until_ms=hi, catalog_path=_study_catalog(settings, catalog_path),
                           include_unverified=include_unverified)
    except StudyError as exc:
        _fail(str(exc))
    if as_json:
        typer.echo(json.dumps(rep, indent=2))
        return
    render_report(rep, console())


@study_app.command("verification")
def study_verification(
    ctx: typer.Context,
    as_json: Annotated[bool, typer.Option("--json", help="Print the study as JSON.")] = False,
    db_path: _StudyDb = None,
    catalog_path: _StudyCatalog = None,
) -> None:
    """Verification by a stronger model and ground truth: validity rate by provenance from the sample
    requests (stratified, with inclusion weights and 95% intervals), where the opportunity was when
    the verdict of a near / open request arrived (by queue wait and model time), and verdict x
    resolution state. Reads observe.db and the catalog's verification_results read-only."""
    import sqlite3

    from apab.observe.verify_study import format_study, read_results, verification_study

    settings, path = _study_source(ctx, db_path)
    catalog = _study_catalog(settings, catalog_path)
    try:
        results = read_results(catalog) if catalog is not None else []
        study = verification_study(path, results)
    except (OSError, sqlite3.Error) as exc:
        _fail(f"cannot read the verification study: {exc}")
    if as_json:
        typer.echo(json.dumps(study, indent=2, default=str))
        return
    typer.echo(format_study(study))


@study_app.command("judge")
def study_judge(
    ctx: typer.Context,
    as_json: Annotated[bool, typer.Option("--json", help="Print the study as JSON.")] = False,
    delays: Annotated[str, typer.Option(
        "--delays", help="Delays after the first window's opening, seconds, comma-separated.")] = "0,15,20,60,300",
    since: _Since = None,
    until: _Until = None,
    detail_dir: Annotated[list[Path] | None, typer.Option(
        "--detail-dir", help="Another directory with exported detail files (repeatable; the local archive "
                             "directory is always searched).")] = None,
    max_windows: Annotated[int | None, typer.Option("--max-windows", min=1, help="Read at most this many windows.")] = None,
    doubtful_roi: Annotated[str, typer.Option(
        "--doubtful-roi", help="A relationship judged valid whose largest window's peak_roi is above this is "
                               "'valid_doubtful' (kept apart); 0 or none: no such class.")] = "0.5",
    verdicts_from: Annotated[list[Path] | None, typer.Option(
        "--verdicts-from", help="A file (or a directory of *.json) written by 'discover judge --out': its verdicts "
                                "replace the catalog's (repeatable).")] = None,
    in_time_s: Annotated[str, typer.Option(
        "--in-time-s", help="A verdict is 'in time' when it was known at most this many seconds after the "
                            "relationship's first window opened (part 4).")] = "300",
    sample: Annotated[Path | None, typer.Option(
        "--sample", help="The ids file 'study judge-sample' wrote: the second-opinion table is split by its "
                         "reasons (top / random / disputed).")] = None,
    benchmark: Annotated[Path | None, typer.Option(
        "--benchmark", help="A test set 'study judge-sample --benchmark' wrote: the --verdicts-from run and the "
                            "nightly judge are scored against it.")] = None,
    cases_from: Annotated[list[Path] | None, typer.Option(
        "--cases-from", help="A file (or a directory of *.json) written by 'discover judge --note cases --out': "
                             "the windows of a relationship it rejects with a case checked 'breaks' take the class "
                             "of their own basket (valid_basket / valid_remote / invalid; repeatable).")] = None,
    db_path: _StudyDb = None,
    catalog_path: _StudyCatalog = None,
) -> None:
    """The judge's verdicts against the recorded windows: how much of the recorded profit sits on
    relationships judged invalid, what a judge started when the first window opens would leave
    (per delay, as measured, next night), what judging beforehand would cost (counts), and when
    each recorded verdict was known: judged in time, and the profit after it, by source. Reads
    observe.db, its detail files and the catalog read-only (safe while the observer and the nightly
    job run)."""
    import sqlite3

    from apab.observe.archive import archive_directory
    from apab.observe.judge_study import (
        format_judge_study,
        judge_study,
        parse_delays,
        parse_doubtful_roi,
        parse_in_time,
    )

    settings, path = _study_source(ctx, db_path)
    lo, hi = _study_range(since, until)
    try:
        delays_s = parse_delays(delays)
        threshold = parse_doubtful_roi(doubtful_roi)
        in_time = parse_in_time(in_time_s)
    except ValueError as exc:
        _fail(str(exc), EXIT_CONFIG)
    missing = [str(p) for p in verdicts_from or [] if not p.expanduser().exists()]
    if missing:
        _fail(f"--verdicts-from: not found: {', '.join(missing)}", EXIT_CONFIG)
    missing = [str(p) for p in cases_from or [] if not p.expanduser().exists()]
    if missing:
        _fail(f"--cases-from: not found: {', '.join(missing)}", EXIT_CONFIG)
    for name, given in (("--sample", sample), ("--benchmark", benchmark)):
        if given is not None and not given.expanduser().is_file():
            _fail(f"{name}: not found: {given}", EXIT_CONFIG)
    dirs = [archive_directory(settings), *(detail_dir or [])]
    try:
        study = judge_study(path, _study_catalog(settings, catalog_path), delays_s=delays_s, since_ms=lo, until_ms=hi,
                            detail_dirs=dirs, max_windows=max_windows, doubtful_roi=threshold,
                            verdicts_from=list(verdicts_from or []), in_time_s=in_time, sample=sample,
                            benchmark=benchmark, cases_from=list(cases_from or []))
    except ValueError as exc:  # a --benchmark file of another kind
        _fail(str(exc), EXIT_CONFIG)
    except (OSError, sqlite3.Error) as exc:
        _fail(f"cannot read the judge study: {exc}")
    if as_json:
        typer.echo(json.dumps(study, indent=2, default=str))
        return
    typer.echo(format_judge_study(study))


@study_app.command("judge-sample")
def study_judge_sample(
    ctx: typer.Context,
    out_path: Annotated[Path | None, typer.Option(
        "--out", help="The ids file to write: one 'id<TAB>reason' per line ('discover judge --from-file' reads it).")] = None,
    since: _Since = None,
    until: _Until = None,
    verdict_class: Annotated[str, typer.Option(
        "--class", help="The stored verdict of the relationships drawn: valid (the doubtful ones included), "
                        "invalid or uncertain.")] = "valid",
    top_money: Annotated[int, typer.Option("--top-money", min=0, help="The N with the largest recorded peak "
                                           "profit in the period.")] = 0,
    random_n: Annotated[int, typer.Option("--random", min=0, help="N more drawn at random from the rest of the "
                                          "class.")] = 0,
    seed: Annotated[int, typer.Option("--seed", help="The seed of the random draw.")] = 0,
    disputed: Annotated[bool, typer.Option("--disputed", help="Add every relationship with a window in the period "
                                           "whose stored verdict was replaced by a recheck, that is part of a "
                                           "conflict, or is valid_doubtful.")] = False,
    doubtful_roi: Annotated[str, typer.Option(
        "--doubtful-roi", help="The valid_doubtful threshold of --disputed (as 'study judge').")] = "0.5",
    bench_out: Annotated[Path | None, typer.Option(
        "--benchmark", help="Write the fixed test set (JSON) instead: the relationships whose right answer is known "
                            "from evidence other than one model's word.")] = None,
    answers: Annotated[Path | None, typer.Option(
        "--answers", help="With --benchmark: answers given by hand, lines 'id<TAB>valid|invalid<TAB>why'.")] = None,
    held_max: Annotated[int | None, typer.Option(
        "--held-max", min=0, help="With --benchmark: at most this many 'held at resolution' ones, drawn with "
                                  "--seed.")] = None,
    as_json: Annotated[bool, typer.Option("--json", help="Print the result as JSON.")] = False,
    db_path: _StudyDb = None,
    catalog_path: _StudyCatalog = None,
) -> None:
    """A sample of relationships for a second model to judge ('discover judge --model M --from-file
    IDS --out RUN.json', then 'study judge --verdicts-from RUN.json --sample IDS'), or with
    --benchmark a fixed test set to score any judging run against. Reads observe.db and the catalog
    read-only; writes only the file asked for."""
    import sqlite3

    from apab.observe.judge_study import (
        format_sample,
        judge_benchmark,
        judge_sample,
        parse_doubtful_roi,
        read_answers,
        sample_text,
    )

    settings, path = _study_source(ctx, db_path)
    if not path.is_file():
        _fail(f"no observation database at {path}", EXIT_CONFIG)
    catalog = _study_catalog(settings, catalog_path)
    if bench_out is None and out_path is None:
        _fail("give --out IDS.txt (a sample) or --benchmark OUT.json (the test set)", EXIT_CONFIG)
    if verdict_class not in ("valid", "invalid", "uncertain"):
        _fail(f"--class: {verdict_class!r} is not valid, invalid or uncertain", EXIT_CONFIG)
    try:
        threshold = parse_doubtful_roi(doubtful_roi)
        given = read_answers(answers) if answers is not None else None
    except (ValueError, OSError) as exc:
        _fail(str(exc), EXIT_CONFIG)
    lo, hi = _study_range(since, until)
    try:
        if bench_out is not None:
            bench = judge_benchmark(path, catalog, answers=given, held_max=held_max, seed=seed)
            bench_out.expanduser().write_text(json.dumps(bench, indent=2, default=str) + "\n", encoding="utf-8")
            if out_path is not None:  # the test set's ids, ready for 'discover judge --from-file'
                out_path.expanduser().write_text(
                    "# study judge-sample --benchmark: id<TAB>reason\n"
                    + "".join(f"{x['id']}\tbenchmark-{x['reason']}\n" for x in bench["items"]), encoding="utf-8")
            if as_json:
                typer.echo(json.dumps({k: v for k, v in bench.items() if k != "items"}, indent=2, default=str))
                return
            typer.echo(f"benchmark: {len(bench['items'])} relationships written to {bench_out} "
                       f"({bench['expected']['invalid']} invalid, {bench['expected']['valid']} valid; "
                       + ", ".join(f"{k} {n}" for k, n in bench["counts"].items())
                       + f"; held available {bench['held_available']})"
                       + (f"; stored verdicts not read: {bench['disputes_error']}" if bench["disputes_error"] else ""))
            return
        sample = judge_sample(path, catalog, since_ms=lo, until_ms=hi, verdict_class=verdict_class, top=top_money,
                              random_n=random_n, seed=seed, disputed=disputed, doubtful_roi=threshold)
    except (OSError, sqlite3.Error) as exc:
        _fail(f"cannot read the judge sample: {exc}")
    assert out_path is not None
    out_path.expanduser().write_text(sample_text(sample), encoding="utf-8")
    if as_json:
        typer.echo(json.dumps(sample, indent=2, default=str))
        return
    typer.echo(format_sample(sample))
    typer.echo(f"{len(sample['items'])} id(s) written to {out_path}")


@study_app.command("estimates")
def study_estimates(
    ctx: typer.Context,
    since: _Since = None,
    until: _Until = None,
    by: Annotated[str | None, typer.Option(
        "--by", help="Domains of the tables: one (a one-way table) or two separated by a comma (a two-way table), "
                     "among kind, shape, provenance, liquidity, volume, tag (default: every one-way table).")] = None,
    as_json: Annotated[bool, typer.Option("--json", help="Print the estimates as JSON.")] = False,
    min_clusters: Annotated[int, typer.Option(
        "--min-clusters", min=1, help="A cell with fewer clusters is marked unstable (no interval under 3).")] = 10,
    db_path: _StudyDb = None,
    catalog_path: _StudyCatalog = None,
) -> None:
    """The estimates of the observation test from the panel: onset rates, time in an opportunity,
    durations (Kaplan-Meier), profit, closeness, validity by provenance and ground truth, with
    cluster-jackknife 95% intervals (docs/observe_estimators.md). Reads observe.db and the catalog
    read-only (safe while `apab observe` runs)."""
    import sqlite3

    from apab.observe.analysis import StudyError
    from apab.observe.estimate_report import estimates, format_estimates

    settings, path = _study_source(ctx, db_path)
    lo, hi = _study_range(since, until)
    domains = [d.strip() for d in by.split(",") if d.strip()] if by else None
    if domains is not None and not 1 <= len(domains) <= 2:
        _fail("--by takes one or two domains", EXIT_CONFIG)
    try:
        rep = estimates(path, _study_catalog(settings, catalog_path), since_ms=lo, until_ms=hi, by=domains,
                        min_clusters=min_clusters)
    except ValueError as exc:
        _fail(str(exc), EXIT_CONFIG)
    except (StudyError, OSError, sqlite3.Error) as exc:
        _fail(f"cannot compute the estimates: {exc}")
    if as_json:
        typer.echo(json.dumps(rep, indent=2, default=str))
        return
    typer.echo(format_estimates(rep))


@study_app.command("export")
def study_export(
    ctx: typer.Context,
    directory: Annotated[Path, typer.Argument(help="Directory for the CSV files (created if missing).")],
    db_path: _StudyDb = None,
    catalog_path: _StudyCatalog = None,
) -> None:
    """One CSV per observe.db table, plus README.txt describing every column. Every row is
    exported; the window, position and landscape tables get a `status` column (the relationship's
    current status in the catalog) to filter on."""
    from apab.observe.analysis import StudyError, export_tables

    settings, path = _study_source(ctx, db_path)
    try:
        written = export_tables(path, directory, catalog_path=_study_catalog(settings, catalog_path))
    except StudyError as exc:
        _fail(str(exc))
    except OSError as exc:
        _fail(f"cannot write the export to {directory}: {exc}")
    out = console()
    t = Table(title="study export")
    for col in ("table", "rows", "file"):
        t.add_column(col, justify="right" if col == "rows" else "left", overflow="fold")
    for w in written:
        t.add_row(w["table"], str(w["rows"]), escape(w["file"]))
    out.print(t)
    out.print(f"columns described in {directory / 'README.txt'}", markup=False)


@study_app.command("replay")
def study_replay(
    ctx: typer.Context,
    capital: Annotated[float, typer.Option("--capital", help="Starting capital, USDC.")] = 100.0,
    per_trade: Annotated[float, typer.Option("--per-trade", help="Largest ladder budget per trade, USDC.")] = 25.0,
    delay_ms: Annotated[int, typer.Option(
        "--delay-ms", help="Reaction delay: an order fills this long after the window opened, if it is still open.")
    ] = 500,
    rule: Annotated[str, typer.Option(
        "--rule", help="Which window first when several open in the same second: first | profit | roi | "
                       "annualized | fastest, or all (side by side).")] = "all",
    exit_at: Annotated[float | None, typer.Option(
        "--exit-at", help="Sell early at this share of the locked profit: 0 (break-even), 0.25, 0.5, 0.75, 0.9 or 1 "
                          "(default: hold to resolution).")] = None,
    since: _Since = None,
    until: _Until = None,
    as_json: Annotated[bool, typer.Option("--json", help="Print the result, every trade included, as JSON.")] = False,
    db_path: _StudyDb = None,
    catalog_path: _StudyCatalog = None,
    include_unverified: _IncludeUnverified = False,
) -> None:
    """Portfolio simulation over the recorded windows in time order (no look-ahead): trades,
    realized and locked P&L, capital utilization, windows missed for capital or delay. Simulates
    only windows of relationships verified or active now, like `study report`."""
    from apab.observe.analysis import RULES, ReplayParams, StudyError, render_replay, replay

    if rule != "all" and rule not in RULES:
        _fail(f"--rule must be one of {', '.join(RULES)} or all", EXIT_CONFIG)
    params = ReplayParams(capital=capital, per_trade=per_trade, delay_ms=delay_ms, exit_at=exit_at)
    try:
        params.check()
    except ValueError as exc:
        _fail(str(exc), EXIT_CONFIG)
    settings, path = _study_source(ctx, db_path)
    lo, hi = _study_range(since, until)
    try:
        res = replay(path, params, rules=RULES if rule == "all" else (rule,), since_ms=lo, until_ms=hi,
                     catalog_path=_study_catalog(settings, catalog_path), include_unverified=include_unverified)
    except StudyError as exc:
        _fail(str(exc))
    if as_json:
        typer.echo(json.dumps(res, indent=2))
        return
    render_replay(res, console())


@study_app.command("economics")
def study_economics(
    ctx: typer.Context,
    as_json: Annotated[bool, typer.Option("--json", help="Print the study as JSON.")] = False,
    since: _Since = None,
    until: _Until = None,
    doubtful_roi: Annotated[str, typer.Option(
        "--doubtful-roi", help="A relationship judged valid whose largest window's peak_roi is above this is "
                               "'valid_doubtful' (as study judge); 0 or none: no such class.")] = "0.5",
    verdicts_from: Annotated[list[Path] | None, typer.Option(
        "--verdicts-from", help="A file (or a directory of *.json) written by 'discover judge --out': its verdicts "
                                "replace the catalog's (repeatable).")] = None,
    detail_dir: Annotated[list[Path] | None, typer.Option(
        "--detail-dir", help="Another directory with exported detail files (repeatable; the local archive "
                             "directory is always searched).")] = None,
    max_windows: Annotated[int | None, typer.Option("--max-windows", min=1, help="Read at most this many windows.")] = None,
    roi_floors: Annotated[str, typer.Option(
        "--roi-floors", help="Capacity floors: returns after fees, comma-separated.")] = "0.0025,0.005,0.01,0.02",
    pocket_shares: Annotated[str, typer.Option(
        "--pocket-shares", help="Time to pocket: shares x of the entry gap, comma-separated.")] = "0,0.25,0.5,0.75,1",
    band: Annotated[str, typer.Option(
        "--band", help="Capital model: opening returns LO:HI traded (plain valid only).")] = "0.005:0.10",
    entry_delay_s: Annotated[float, typer.Option(
        "--entry-delay-s", min=0.0, help="Capital model: entry this many seconds after a window opens.")] = 5.0,
    first_delay_s: Annotated[float, typer.Option(
        "--first-delay-s", min=0.0, help="Capital model: entry delay of a relationship's first window ever "
                                         "(the judge's time).")] = 300.0,
    cap_per_rel: Annotated[float, typer.Option(
        "--cap-per-rel", min=0.0, help="Capital model: share of capital per relationship.")] = 0.02,
    caps: Annotated[str, typer.Option(
        "--caps", help="Capital model: the caps per relationship compared, comma-separated.")] = "0.005,0.01,0.02,0.05,0.10",
    cap_per_event: Annotated[float | None, typer.Option(
        "--cap-per-event", min=0.0, help="Capital model: share of capital per event (default: twice the "
                                         "relationship cap).")] = None,
    capitals: Annotated[str, typer.Option(
        "--capitals", help="Capital model: capitals K in USDC, comma-separated (inf allowed).")
    ] = "1000,5000,20000,100000,inf",
    exits: Annotated[str, typer.Option(
        "--exits", help="Capital model: exit rules, hold and/or narrow:x, comma-separated.")] = "hold,narrow:0.5",
    error_rates: Annotated[str, typer.Option(
        "--error-rates", help="Capital model: judge error rates, comma-separated.")] = "0,0.0025,0.005,0.01,0.02",
    seed: Annotated[int, typer.Option("--seed", help="Seed of the wrong trades drawn for the judge-error rows.")] = 1,
    max_days: Annotated[str, typer.Option(
        "--max-days", help="Capital model: only trades whose resolution date is at most this many days after "
                           "entry (none: any).")] = "none",
    max_days_sweep: Annotated[str, typer.Option(
        "--max-days-sweep", help="Capital model: the strategy table's max days, comma-separated (none allowed).")
    ] = "1,3,7,30,90,none",
    settle_h: Annotated[float | None, typer.Option(
        "--settle-h", min=0.0, help="Capital model: hours from a market's end date to its payout when the "
                                    "resolution was not seen (default: the median measured in the data, else 2).")
    ] = None,
    only: Annotated[str | None, typer.Option(
        "--only", help="Parts 3, 4, 5, 7 and 8 only for these groups of relationships, comma-separated: KIND or "
                       "KIND:SHAPE (cross_event, intra_event, negrisk_partition, unknown; ladder, pair, other, "
                       "partition, unknown), e.g. cross_event or cross_event:pair. Parts 1, 2, 6, 9 stay whole.")
    ] = None,
    cases_from: Annotated[list[Path] | None, typer.Option(
        "--cases-from", help="A file (or a directory of *.json) written by 'discover judge --note cases --out': "
                             "the windows of a relationship it rejects with a case checked 'breaks' take the class "
                             "of their own basket (valid_basket / valid_remote / invalid; repeatable).")] = None,
    trade_classes: Annotated[str, typer.Option(
        "--trade-classes", help="Capital model (part 7, part 9's first table): the classes traded, "
                                "valid[,valid_basket][,valid_remote] (the last two need --cases-from).")] = "valid",
    db_path: _StudyDb = None,
    catalog_path: _StudyCatalog = None,
) -> None:
    """What the recorded windows are worth to a trader: counts, profit sums and distributions by
    verdict class, capacity by ladder budget, time to pocket and to resolution, bands of the gap,
    the judge against how markets resolved, and a capital model with caps and judge-error
    sensitivity (docs/study_economics.md). Reads observe.db, its detail files and the catalog
    read-only (safe while the observer and the nightly job run)."""
    import sqlite3

    from apab.observe.archive import archive_directory
    from apab.observe.economics_study import (
        UnknownGroup,
        economics_study,
        format_economics,
        parse_band,
        parse_exits,
        parse_floats,
        parse_max_days,
        parse_max_days_sweep,
        parse_only,
        parse_trade_classes,
    )
    from apab.observe.judge_study import parse_doubtful_roi

    settings, path = _study_source(ctx, db_path)
    lo, hi = _study_range(since, until)
    try:
        kw = {"doubtful_roi": parse_doubtful_roi(doubtful_roi),
              "roi_floors": parse_floats(roi_floors, (), "--roi-floors", lo=-1.0),
              "pocket_shares": parse_floats(pocket_shares, (), "--pocket-shares"),
              "band": parse_band(band), "caps": parse_floats(caps, (), "--caps"),
              "capitals": parse_floats(capitals, (), "--capitals", allow_inf=True),
              "exits": parse_exits(exits), "error_rates": parse_floats(error_rates, (), "--error-rates"),
              "max_days": parse_max_days(max_days), "max_days_sweep": parse_max_days_sweep(max_days_sweep),
              "only": parse_only(only), "trade_classes": parse_trade_classes(trade_classes)}
        if kw["trade_classes"] != ("valid",) and not cases_from:
            raise ValueError("--trade-classes beyond valid needs --cases-from (the classes come from its files)")
        if any(x > 1 for x in kw["pocket_shares"]) or any(x > 1 for x in kw["error_rates"]):
            raise ValueError("--pocket-shares and --error-rates take values from 0 to 1")
        if any(k <= 0 for k in kw["capitals"]):
            raise ValueError("--capitals must be > 0")
    except ValueError as exc:
        _fail(str(exc), EXIT_CONFIG)
    missing = [str(p) for p in verdicts_from or [] if not p.expanduser().exists()]
    if missing:
        _fail(f"--verdicts-from: not found: {', '.join(missing)}", EXIT_CONFIG)
    missing = [str(p) for p in cases_from or [] if not p.expanduser().exists()]
    if missing:
        _fail(f"--cases-from: not found: {', '.join(missing)}", EXIT_CONFIG)
    dirs = [archive_directory(settings), *(detail_dir or [])]
    try:
        study = economics_study(path, _study_catalog(settings, catalog_path), since_ms=lo, until_ms=hi,
                                detail_dirs=dirs, max_windows=max_windows, verdicts_from=list(verdicts_from or []),
                                entry_delay_s=entry_delay_s, first_delay_s=first_delay_s, cap_per_rel=cap_per_rel,
                                cap_per_event=cap_per_event, seed=seed, settle_h=settle_h,
                                cases_from=list(cases_from or []), **kw)
    except UnknownGroup as exc:
        _fail(str(exc), EXIT_CONFIG)
    except (OSError, sqlite3.Error) as exc:
        _fail(f"cannot read the economics study: {exc}")
    if as_json:
        typer.echo(json.dumps(study, indent=2, default=str))
        return
    typer.echo(format_economics(study))


# ------------------------------------------------------------------------------------ diagnostics


@dataclass
class MirrorCheck:
    """YES book vs the mirrored NO book: YES bid (p, s) <-> NO ask (1-p, s) and vice versa."""

    levels: int
    matched: int
    mismatches: list[str]

    @property
    def identical(self) -> bool:
        return self.levels > 0 and self.matched == self.levels and not self.mismatches


def compare_mirror(yes: BookSnapshot, no: BookSnapshot, *, size_tol: float = 1e-6) -> MirrorCheck:
    """Compare a YES book with its complementary NO book level by level."""
    mismatches: list[str] = []
    levels = matched = 0
    for label, src, dst in (("YES bid/NO ask", yes.bids, no.asks), ("YES ask/NO bid", yes.asks, no.bids)):
        expected = {round(1.0 - lv.price, 6): lv.size for lv in src}
        actual = {round(lv.price, 6): lv.size for lv in dst}
        for price in sorted(set(expected) | set(actual)):
            levels += 1
            e, a = expected.get(price), actual.get(price)
            if e is not None and a is not None and abs(e - a) <= size_tol:
                matched += 1
            else:
                mismatches.append(f"{label} @ {price:g}: expected {e}, got {a}")
    return MirrorCheck(levels, matched, mismatches)


async def _sample_markets(settings: Settings, db: Database, n: int, *, prefer_fees: bool = False) -> list[Market]:
    markets = [m for m in db.list_markets(active_only=True) if m.tradeable]
    if not markets:
        from apab.polymarket.gamma import parse_event

        gamma = make_gamma(settings)
        try:
            async for raw in gamma.iter_events(closed=False, limit=20):
                try:
                    _, ms = parse_event(raw)
                except ValueError:
                    continue
                markets.extend(m for m in ms if m.tradeable)
                if len(markets) >= n * 3:
                    break
        finally:
            await gamma.aclose()
    if prefer_fees:
        markets.sort(key=lambda m: (not m.fees_enabled, m.condition_id))
    return markets[:n]


@diag_app.command("mirror")
def diag_mirror(
    ctx: typer.Context,
    markets: Annotated[int, typer.Option("--markets", help="Markets to check.")] = 20,
) -> None:
    """Live check that each market's YES book equals the mirrored NO book (needs network)."""
    st = _state(ctx)
    settings = st.settings()
    db = st.db()

    async def go() -> tuple[list[Market], dict[str, BookSnapshot]]:
        sample = await _sample_markets(settings, db, markets)
        clob = make_clob(settings)
        try:
            books = await clob.get_books([t for m in sample for t in (m.yes_token_id, m.no_token_id)])
        finally:
            await clob.aclose()
        return sample, books

    try:
        sample, books = run_network(go())
    finally:
        db.close()
    out = console()
    checked = identical = levels = matched = 0
    t = Table(title="YES vs mirrored NO books")
    for col in ("market", "levels", "matched", "first mismatch"):
        t.add_column(col, overflow="fold")
    for m in sample:
        yes, no = books.get(m.yes_token_id), books.get(m.no_token_id)
        if yes is None or no is None:
            t.add_row(escape(_short(m.question, 50)), "-", "-", "book missing")
            continue
        res = compare_mirror(yes, no)
        checked += 1
        identical += int(res.identical)
        levels += res.levels
        matched += res.matched
        t.add_row(escape(_short(m.question, 50)), str(res.levels), str(res.matched),
                  escape(res.mismatches[0]) if res.mismatches else "")
    out.print(t)
    pct = 100.0 * matched / levels if levels else 0.0
    out.print(f"markets checked {checked}/{len(sample)}; identical mirrors {identical}; "
              f"levels matched {matched}/{levels} ({pct:.1f}%)")
    out.print("(REST books are fetched one chunk at a time, so a few mismatches can be timing noise.)")


@diag_app.command("fees")
def diag_fees(
    ctx: typer.Context,
    markets: Annotated[int, typer.Option("--markets", help="Markets to check.")] = 15,
) -> None:
    """Compare the Gamma fee schedule with CLOB /clob-markets fee data for a sample (needs network)."""
    st = _state(ctx)
    settings = st.settings()
    db = st.db()

    async def go() -> list[tuple[Market, Any]]:
        sample = await _sample_markets(settings, db, markets, prefer_fees=True)
        clob = make_clob(settings)
        try:
            return [(m, await clob.get_market_info(m.condition_id)) for m in sample]
        finally:
            await clob.aclose()

    try:
        rows = run_network(go())
    finally:
        db.close()
    t = Table(title="Gamma fee schedule vs CLOB fd")
    for col in ("market", "gamma rate/exp", "clob rate/exp", "taker only", "negRisk", "tick", "match"):
        t.add_column(col, overflow="fold")
    agree = 0
    for m, info in rows:
        g_rate = m.fee_rate if m.fees_enabled else 0.0
        if info is None:
            t.add_row(escape(_short(m.question, 40)), f"{g_rate:g}/{m.fee_exponent:g}", "missing", "-", "-", "-", "NO")
            continue
        ok = (abs(g_rate - info.fee_rate) <= 1e-9
              and (g_rate == 0 or abs(m.fee_exponent - info.fee_exponent) <= 1e-9)
              and m.neg_risk == info.neg_risk)
        agree += int(ok)
        t.add_row(escape(_short(m.question, 40)), f"{g_rate:g}/{m.fee_exponent:g}", f"{info.fee_rate:g}/{info.fee_exponent:g}",
                  f"{m.fee_taker_only}/{info.fee_taker_only}", f"{m.neg_risk}/{info.neg_risk}",
                  f"{m.tick_size:g}/{info.tick_size:g}", "yes" if ok else "NO")
    out = console()
    out.print(t)
    out.print(f"agreement: {agree}/{len(rows)} markets")


if __name__ == "__main__":  # pragma: no cover
    app()
