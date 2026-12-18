"""The operations commands of ``apab observe`` (docs/observe_operations.md, docs/observe_runbook.md):
``status``, ``doctor`` (the preflight and health check, :mod:`apab.observe.doctor`), ``supervise``,
``start`` / ``stop`` / ``restart`` (the supervisor's control file), ``install-launchd``,
``dashboard`` (a local web page, :mod:`apab.observe.dashboard`) and ``sample-rate list|set`` (the
verification sample's per-group rates). The CLI registers them on its ``observe`` group
(:func:`register`); the dashboard uses the same commands."""

from __future__ import annotations

import json
import os
import sys
import time
from pathlib import Path
from typing import Annotated, Any

import typer
from rich.console import Console
from rich.markup import escape

from apab.observe.status import (
    LOGS_DIRNAME,
    STATUS_FILENAME,
    assess,
    control_doc,
    judge_open_status,
    observe_dir,
    read_json,
    render,
    supervisor_summary,
)

SUPERVISOR_STOP_MARGIN_S = 5.0  # the supervisor waits this much longer than the observer's own stop deadline


def _root(ctx: typer.Context) -> Any:
    return ctx.find_root().obj


def _settings(ctx: typer.Context) -> Any:
    obj = _root(ctx)
    getter = getattr(obj, "settings", None)
    if callable(getter):
        return getter()
    from apab.config import load_settings  # noqa: PLC0415 - the app run on its own (tests)

    return load_settings()


def _err(message: str, code: int = 1) -> typer.Exit:
    Console(stderr=True, highlight=False).print(f"[red]{escape(message)}[/red]")
    return typer.Exit(code)


def _config_args(ctx: typer.Context) -> list[str]:
    """``--config <absolute path>`` (when a config file is used) and ``--log-level``, for a
    child ``apab`` started from another directory or by launchd."""
    obj = _root(ctx)
    out: list[str] = []
    path = getattr(obj, "config_path", None)
    if path is not None and Path(path).exists():
        out += ["--config", str(Path(path).resolve())]
    level = getattr(obj, "log_level", None)
    if level:
        out += ["--log-level", str(level)]
    return out


def apab_command(ctx: typer.Context, *args: str) -> list[str]:
    """This interpreter running ``apab`` with the same configuration, then ``args``."""
    return [sys.executable, "-m", "apab.cli", *_config_args(ctx), *args]


def register(observe_app: typer.Typer) -> None:
    observe_app.command("status")(status)
    observe_app.command("supervise", context_settings={"allow_extra_args": True, "ignore_unknown_options": True})(
        supervise)
    observe_app.command("start")(start)
    observe_app.command("stop")(stop)
    observe_app.command("restart")(restart)
    observe_app.command("pause")(pause)
    observe_app.command("resume")(resume)
    observe_app.command("install-launchd")(install_launchd)
    observe_app.command("dashboard")(dashboard)
    observe_app.command("dashboard-compare")(dashboard_compare)
    observe_app.command("doctor")(doctor)
    observe_app.command("db-size")(db_size)
    observe_app.add_typer(sample_rate_app, name="sample-rate")
    observe_app.add_typer(detail_app, name="detail")


def status(ctx: typer.Context,
           as_json: Annotated[bool, typer.Option("--json", help="Print the status as JSON.")] = False) -> None:
    """Is the observer alive and healthy? Exit 0 healthy, 1 stale / dead / stopped, 2 no status file."""
    settings = _settings(ctx)
    od = observe_dir(settings.general.data_dir)
    path = od / STATUS_FILENAME
    doc = read_json(path)
    now = int(time.time() * 1000)
    verdict = assess(doc, now_ms=now, control=control_doc(od))
    sup = supervisor_summary(od)
    judge = judge_open_status(settings, now)
    if as_json:
        out = {**(doc or {}), "path": str(path.absolute()), **verdict, "supervisor": sup}
        if judge is not None:
            out["judge_open"] = judge
        typer.echo(json.dumps(out, indent=1, default=str))
    else:
        for line in render(doc, verdict, sup, path.absolute(), judge):
            typer.echo(line)
    raise typer.Exit(verdict["exit_code"])


def supervise(ctx: typer.Context) -> None:
    """Run the observer as a child and keep it alive: restart after a crash or a hang, obey
    `apab observe start|stop|restart`, keep the machine awake (macOS). Arguments after `--` go to `apab observe`."""
    from apab.observe.logs import install_json_logs, remove_json_logs  # noqa: PLC0415
    from apab.observe.supervisor import Supervisor, SupervisorAlreadyRunning  # noqa: PLC0415

    settings = _settings(ctx)
    obs = settings.observe
    od = observe_dir(settings.general.data_dir).absolute()
    command = apab_command(ctx, "observe", *ctx.args)
    sup = Supervisor(command, od, hang_timeout_s=obs.hang_timeout_s,
                     stop_timeout_s=obs.stop_timeout_s + SUPERVISOR_STOP_MARGIN_S, cwd=os.getcwd(),
                     rss_restart_mb=obs.rss_restart_mb, rss_restart_min_s=obs.worker_rss_restart_min_s)
    handler = install_json_logs(od / LOGS_DIRNAME, keep_days=obs.log_keep_days, max_mb=obs.log_max_mb,
                                prefix="supervisor-")
    try:
        typer.echo(f"supervising: {' '.join(command)} (state in {od / 'supervisor.json'}; Ctrl-C stops both)")
        sup.run()
    except SupervisorAlreadyRunning as exc:
        raise _err(str(exc)) from None
    finally:
        remove_json_logs(handler)


def _control(ctx: typer.Context, action: str, resume_at_ms: int | None = None) -> None:
    from apab.observe.supervisor import write_control  # noqa: PLC0415

    settings = _settings(ctx)
    od = observe_dir(settings.general.data_dir)
    doc = write_control(od, action, resume_at_ms=resume_at_ms)
    sup = supervisor_summary(od)
    if sup is None or not sup.get("alive") or sup.get("state") == "exited":
        raise _err(f"{action}: recorded in {od / 'control.json'} (want {doc['want']}), but no supervisor is running "
                   "here: start one with `apab observe supervise` (or the LaunchAgent, `apab observe install-launchd`)")
    until = ""
    if action == "pause":
        until = (" until `apab observe resume`" if resume_at_ms is None else
                 time.strftime(" until %H:%M UTC (then it starts again by itself)", time.gmtime(resume_at_ms / 1000)))
    typer.echo(f"{action}: asked the supervisor (pid {sup.get('pid')}) - want {doc['want']}{until}; it acts within a "
               "second (`apab observe status` shows the result)")


def start(ctx: typer.Context) -> None:
    """Ask the supervisor to run the observer (now, without waiting for a backoff)."""
    _control(ctx, "start")


def stop(ctx: typer.Context) -> None:
    """Ask the supervisor to stop the observer cleanly and keep it stopped (the supervisor stays)."""
    _control(ctx, "stop")


def restart(ctx: typer.Context) -> None:
    """Ask the supervisor to stop the observer cleanly and start it again."""
    _control(ctx, "restart")


def pause(ctx: typer.Context, minutes: Annotated[float | None, typer.Option(
        "--minutes", min=0.1, help="Start again by itself after this many minutes (default: until `apab observe resume`).")
        ] = None) -> None:
    """The operator's pause: stop the observer cleanly (recorded as `pause`, not a fault) and keep it
    stopped until `apab observe resume`, or for --minutes."""
    _control(ctx, "pause", None if minutes is None else int(time.time() * 1000 + minutes * 60_000))


def resume(ctx: typer.Context) -> None:
    """End a pause: run the observer again (the same as `apab observe start`)."""
    _control(ctx, "resume")


def install_launchd(
    ctx: typer.Context,
    print_only: Annotated[bool, typer.Option("--print", help="Print the plist instead of writing it.")] = False,
    for_dashboard: Annotated[bool, typer.Option("--dashboard", help="Instead: a LaunchAgent that keeps the "
                                                "dashboard running on 127.0.0.1 (read history while nobody looks).")
                             ] = False,
) -> None:
    """Write a per-user LaunchAgent (~/Library/LaunchAgents) that starts `apab observe supervise`
    at login and keeps it running. Prints the launchctl commands; never runs them, never sudo."""
    from apab.observe.supervisor import LAUNCHD_LABEL, launchctl_commands, launchd_plist  # noqa: PLC0415

    settings = _settings(ctx)
    config = getattr(_root(ctx), "config_path", None)
    if config is None or not Path(config).exists():
        raise _err("install-launchd needs a config file (apab --config <file> observe install-launchd): launchd "
                   "starts in another directory")
    config = Path(config).resolve()
    od = observe_dir(settings.general.data_dir).absolute()
    label, make_plist, command = LAUNCHD_LABEL, launchd_plist, apab_command(ctx, "observe", "supervise")
    if for_dashboard:
        from apab.observe import dashboard as dash  # noqa: PLC0415

        label, make_plist = dash.DASHBOARD_LAUNCHD_LABEL, dash.launchd_plist
        command = apab_command(ctx, "observe", "dashboard", "--host", "127.0.0.1")
    plist = make_plist(program=command, working_dir=config.parent, log_dir=od / LOGS_DIRNAME)
    path = Path.home() / "Library" / "LaunchAgents" / f"{label}.plist"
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
    typer.echo(f"load (start now and at every login):  {load}")
    typer.echo(f"unload (stop the {'dashboard' if for_dashboard else 'supervisor and the observer'}):  {unload}")


def dashboard(
    ctx: typer.Context,
    host: Annotated[str, typer.Option(help="Interface to listen on; 0.0.0.0 lets other machines of the "
                                           "network look (read-only unless --allow-control).")] = "127.0.0.1",
    port: Annotated[int, typer.Option(help="TCP port.")] = 8765,
    allow_control: Annotated[bool, typer.Option("--allow-control", help="Keep the Start / Stop / Restart "
                                                "buttons when listening on a non-loopback interface.")] = False,
) -> None:
    """A local web page of the run (state, numbers, charts, recent windows) with Start / Stop /
    Restart buttons that write the supervisor's control file. Reads only; Ctrl-C stops it."""
    from apab.observe.dashboard import serve, thresholds_from  # noqa: PLC0415

    settings = _settings(ctx)
    catalog = settings.general.db_path
    try:
        serve(settings.general.data_dir, host=host, port=port, allow_control=allow_control,
              catalog=None if catalog == ":memory:" else catalog, thresholds=thresholds_from(settings), settings=settings,
              ready=lambda url: typer.echo(f"dashboard: {url} (data dir {Path(settings.general.data_dir).absolute()}; "
                                           "Ctrl-C stops it)"))
    except OSError as exc:
        raise _err(f"dashboard: cannot listen on {host}:{port}: {exc}") from None


def dashboard_compare(
    ctx: typer.Context,
    start: Annotated[str, typer.Option("--from", help="Start: ISO time (UTC unless it says otherwise, e.g. "
                                       "2026-11-24T21:00) or epoch ms.")],
    end: Annotated[str, typer.Option("--to", help="End, the same way.")],
    as_json: Annotated[bool, typer.Option("--json", help="Print JSON.")] = False,
) -> None:
    """The dashboard's "compare a period" from its history file: the period against the same
    length before and after (lag, reconnects, outages, controller, sheds, CPU, memory, heat,
    other traffic). Reads only; no dashboard needs to run."""
    from apab.observe.dashboard import compare_offline, parse_time, render_compare  # noqa: PLC0415

    settings = _settings(ctx)
    try:
        result = compare_offline(settings.general.data_dir, parse_time(start), parse_time(end))
    except ValueError as exc:
        raise _err(f"dashboard-compare: {exc}") from None
    if as_json:
        typer.echo(json.dumps(result, indent=1, default=str))
    else:
        for line in render_compare(result):
            typer.echo(line)


# ------------------------------------------------------------------------------------- doctor


def _doctor_settings(ctx: typer.Context) -> tuple[Any, str | None, str | None]:
    """(settings or None, the error, the config file used): a config that does not load is a
    FAIL line of the doctor, not an exit before the other checks."""
    from apab.config import Settings, load_settings  # noqa: PLC0415

    obj = _root(ctx)
    path = getattr(obj, "config_path", None)
    explicit = bool(getattr(obj, "explicit", path is not None))
    if path is None or not Path(path).exists():
        if explicit and path is not None:
            return None, f"config file not found: {path}", str(path)
        return Settings(), None, None
    try:
        return load_settings(path), None, str(Path(path).absolute())
    except Exception as exc:  # TOML or validation: the messages never quote values
        text = " ".join(line for line in str(exc).splitlines() if "errors.pydantic.dev" not in line)
        return None, f"{type(exc).__name__}: {' '.join(text.split())}", str(Path(path).absolute())


def db_size(ctx: typer.Context,
            as_json: Annotated[bool, typer.Option("--json", help="Print the table as JSON.")] = False) -> None:
    """What observe.db is made of: MB, rows and MB a day per table, results / telemetry.
    Read-only (it walks every page: seconds on a large file)."""
    from apab.observe.dbsize import render as render_sizes  # noqa: PLC0415
    from apab.observe.dbsize import table_sizes  # noqa: PLC0415
    from apab.observe.doctor import OBSERVE_DB  # noqa: PLC0415

    path = Path(_settings(ctx).general.data_dir) / OBSERVE_DB
    if not path.exists():
        raise _err(f"no {path}")
    rep = table_sizes(path)
    if as_json:
        typer.echo(json.dumps(rep, indent=1))
    else:
        for line in render_sizes(rep):
            typer.echo(line)


def doctor(
    ctx: typer.Context,
    as_json: Annotated[bool, typer.Option("--json", help="Print the checks as JSON.")] = False,
    offline: Annotated[bool, typer.Option("--offline", help="Skip the clock check (the only network call).")] = False,
    port: Annotated[int, typer.Option(help="The dashboard port to check.")] = 8765,
) -> None:
    """Preflight and health check: settings, keys, catalog, panel, sample rates, disk, shipping,
    OS limits, clock, a running observer, the dashboard port. Read-only; starts nothing.
    Exit 0 when no check FAILs, else 1."""
    from apab.observe import doctor as doc  # noqa: PLC0415

    settings, error, config = _doctor_settings(ctx)
    checks = doc.run_checks(settings, error=error, config_path=config, offline=offline, port=port)
    if as_json:
        typer.echo(json.dumps(doc.report(checks), indent=1, default=str))
    else:
        for line in doc.render_lines(checks):
            typer.echo(line)
        r = doc.report(checks)
        typer.echo(f"{r['counts']['OK']} ok, {r['counts']['WARN']} warning(s), {r['counts']['FAIL']} failure(s)")
    raise typer.Exit(doc.exit_code(checks))


# ------------------------------------------------------------------------------------- sample rates

sample_rate_app = typer.Typer(no_args_is_help=True, help="The verification sample's rate q per provenance group "
                              "(observe.db obs_verify_sample_rates, append-only).")


def _iso(ms: Any) -> str:
    from datetime import UTC, datetime  # noqa: PLC0415

    return "-" if not isinstance(ms, int) else datetime.fromtimestamp(ms / 1000, UTC).strftime("%Y-%m-%d %H:%M UTC")


def _sample_info(settings: Any) -> tuple[Path, dict[str, Any] | None]:
    from apab.observe.doctor import OBSERVE_DB, read_observe_db  # noqa: PLC0415

    path = Path(settings.general.data_dir) / OBSERVE_DB
    return path, read_observe_db(path)


@sample_rate_app.command("list")
def sample_rate_list(ctx: typer.Context,
                     as_json: Annotated[bool, typer.Option("--json", help="Print JSON.")] = False) -> None:
    """Per group: the rate q in force, the panel members now, the expected sample size (q x
    members), when and why q was set."""
    from apab.observe.doctor import sample_rate_rows  # noqa: PLC0415

    settings = _settings(ctx)
    path, info = _sample_info(settings)
    if info is not None and info.get("error"):
        raise _err(f"cannot read {path}: {info['error']}")
    rows = sample_rate_rows(info)
    if as_json:
        typer.echo(json.dumps({"observe_db": str(path), "per_group_target": settings.observe.verify_sample_per_group,
                               "groups": rows}, indent=1))
        return
    if info is None:
        typer.echo(f"no observe.db at {path}: the rates are fixed at the first universe load")
        return
    if not rows:
        typer.echo("no verification group recorded yet")
        return
    typer.echo(f"{'group':<24} {'q':>8} {'members':>8} {'keys':>6} {'expected':>9}  {'set':<21} reason")
    for r in rows:
        q = "-" if r["q"] is None else f"{r['q']:.4g}"
        exp = "-" if r["expected"] is None else f"{r['expected']:.1f}"
        typer.echo(f"{r['group']:<24} {q:>8} {r['members']:>8,} {r['keys']:>6,} {exp:>9}  {_iso(r['set_ms']):<21} "
                   f"{r['reason'] or '-'}")
    typer.echo("members: panel relationships of the group; keys: their panel keys that can be sampled "
               "(negRisk partitions never are); expected = q x keys")
    typer.echo(f"target per group (observe.verify_sample_per_group): {settings.observe.verify_sample_per_group}")


def parse_rate(text: str) -> float:
    """``0.25`` or ``40/160``; ValueError outside (0, 1]."""
    try:
        if "/" in text:
            num, den = text.split("/", 1)
            q = float(num) / float(den)
        else:
            q = float(text)
    except (ValueError, ZeroDivisionError):
        raise ValueError(f"not a rate: {text!r}") from None
    if not (q > 0.0 and q <= 1.0):  # (also NaN)
        raise ValueError(f"the rate must be in (0, 1], not {q:g}")
    return q


@sample_rate_app.command("set")
def sample_rate_set(
    ctx: typer.Context,
    group: Annotated[str, typer.Argument(help="The provenance group (as `sample-rate list` shows it).")],
    q: Annotated[str, typer.Argument(help="The new rate in (0, 1], e.g. 0.25 or 40/160.")],
    yes: Annotated[bool, typer.Option("--yes", help="Do not ask for confirmation.")] = False,
) -> None:
    """Change one group's verification sample rate (append-only history; a lowered rate drops
    keys from the sample, a raised one adds keys). A running observer uses it from its next
    start. Do it between tests only (docs/observe_runbook.md)."""
    from apab.observe.doctor import sample_rate_rows  # noqa: PLC0415
    from apab.observe.store import ObservationStore  # noqa: PLC0415
    from apab.observe.verify_requests import set_sample_rate  # noqa: PLC0415

    try:
        rate = parse_rate(q)
    except ValueError as exc:
        raise _err(f"sample-rate set: {exc}", 2) from None
    settings = _settings(ctx)
    path, info = _sample_info(settings)
    if info is None:
        raise _err(f"no observe.db at {path}: nothing to change (rates are fixed at the first universe load)")
    if info.get("error"):
        raise _err(f"cannot read {path}: {info['error']}")
    rows = {r["group"]: r for r in sample_rate_rows(info)}
    if group not in rows:
        raise _err(f"unknown group {group!r}; known: {', '.join(sorted(rows)) or 'none'}", 2)
    old = rows[group]["q"]
    keys = rows[group]["keys"]
    now_ms = int(time.time() * 1000)
    typer.echo(f"group {group}: q {'-' if old is None else f'{old:g}'} -> {rate:g} from {_iso(now_ms)}; expected "
               f"sample {rate * keys:.1f} of {keys:,} key(s); a running observer uses it from its next start")
    if old is not None and rate == old:
        typer.echo("unchanged: nothing recorded")
        return
    if not yes and not typer.confirm("record it?", default=False):
        raise _err("not changed", 1)
    store = ObservationStore(path)
    try:
        set_sample_rate(store, group, rate, now_ms)
    finally:
        store.close()
    typer.echo(f"recorded in {path} (obs_verify_sample_rates, reason command)")


# ---------------------------------------------------------------------- the detail roll-off
detail_app = typer.Typer(no_args_is_help=True, help="observe.db's detail rolled off to files beside the raw archive "
                         "(docs/observe_archive.md, `Detail files`).")


def _detail_paths(ctx: typer.Context) -> tuple[Any, Path, Path]:
    from apab.observe.archive import archive_directory  # noqa: PLC0415
    from apab.observe.doctor import OBSERVE_DB  # noqa: PLC0415

    settings = _settings(ctx)
    return settings, Path(settings.general.data_dir) / OBSERVE_DB, archive_directory(settings)


@detail_app.command("status")
def detail_status(ctx: typer.Context, as_json: Annotated[bool, typer.Option("--json")] = False) -> None:
    """The detail held in observe.db (first UTC day per table), the files exported, the days rolled off,
    the files that wait for a verified ship (their rows stay in the database)."""
    from apab.observe import detail  # noqa: PLC0415

    _s, db, root = _detail_paths(ctx)
    if not db.exists():
        raise _err(f"no {db}")
    st = detail.status(db, root, count_summary=True)
    if as_json:
        typer.echo(json.dumps(st, indent=1))
        return
    typer.echo(f"detail held in observe.db from {st['held_from_day'] or '-'} (UTC day); {st['files']} file(s) exported")
    typer.echo(f"rolled off (in files, not in the database): {', '.join(st['rolled_off_days']) or 'none'} "
               f"({st['rolled_off_rows']:,} rows)")
    typer.echo(f"waiting for a verified ship: {len(st['waiting_ship'])} file(s), {st['waiting_ship_bytes'] / 1e6:.1f} MB"
               + (f"; exported, rows still in the database: {len(st['waiting_delete'])}" if st['waiting_delete'] else ""))
    days, uni = st.get("intervals_rolled_off_days") or [], st.get("universe_rolled_off_days") or []
    if days or uni:  # the closed coverage intervals and the superseded universe rows leave with the detail
        typer.echo(f"coverage intervals in files: {len(days)} UTC day(s)" + (f" ({days[0]} .. {days[-1]})" if days else "")
                   + f", their daily summary here ({st.get('intervals_summary_rows') or 0:,} rows in obs_coverage_days); "
                   f"superseded universe rows in files: {len(uni)} day(s)")


@detail_app.command("roll")
def detail_roll(ctx: typer.Context,
                dry_run: Annotated[bool, typer.Option("--dry-run", help="Say what would be done.")] = False,
                as_json: Annotated[bool, typer.Option("--json")] = False) -> None:
    """Export the closed days older than observe.db_detail_keep_days, and delete from observe.db the rows
    of every exported file that `apab archive ship` shipped and verified (what the daily job's `detail`
    and `rolloff` steps do around its `ship`). Safe while the observer runs and safe to repeat."""
    from apab.observe import detail  # noqa: PLC0415

    settings, db, root = _detail_paths(ctx)
    if not db.exists():
        raise _err(f"no {db}")
    root.mkdir(parents=True, exist_ok=True)
    res = detail.roll(db, root, keep_days=settings.observe.db_detail_keep_days, dry_run=dry_run)
    if as_json:
        typer.echo(json.dumps(res, indent=1))
    else:
        typer.echo(f"exported {len(res['exported'])} day(s){' (would: ' + ', '.join(res['would_export']) + ')' if dry_run else ''}; "
                   f"deleted the rows of {len(res['deleted'])} shipped file(s); {len(res['waiting'])} wait for a ship; "
                   f"longest lock hold {res['lock_hold_ms_max']} ms")
        for e in res["errors"]:
            typer.echo(f"ERROR {e}")
    if res["errors"]:
        raise typer.Exit(1)


@detail_app.command("import")
def detail_import(
    ctx: typer.Context,
    source: Annotated[Path, typer.Option("--from", help="A directory with detail files (the share's copy of the "
                                                       "archive, or an archive directory).")],
    into: Annotated[Path, typer.Option("--into", help="The observe.db to load them into: a COPY (never the running "
                                                     "observer's file); made from it when it does not exist.")],
    as_json: Annotated[bool, typer.Option("--json")] = False,
) -> None:
    """Put rolled-off detail back into a copy of observe.db, for a whole-run study (`apab study report
    --db COPY`). Files whose rows the copy still holds, or already imported, are skipped."""
    from apab.observe import detail  # noqa: PLC0415
    from apab.observe.doctor import OBSERVE_DB  # noqa: PLC0415

    live = Path(_settings(ctx).general.data_dir) / OBSERVE_DB
    if live.exists() and into.resolve() == live.resolve():
        raise _err(f"--into {into} is the observer's own observe.db: import into a copy")
    if not into.exists():  # a consistent copy of the live file (its WAL included), made by SQLite's backup
        if not live.exists():
            raise _err(f"no {into} and no {live} to copy it from")
        import sqlite3  # noqa: PLC0415

        src, dst = sqlite3.connect(f"file:{live}?mode=ro", uri=True), sqlite3.connect(into)
        try:
            src.backup(dst)
        finally:
            src.close()
            dst.close()
        typer.echo(f"copied {live} to {into}")
    res = detail.import_files(into, source)
    if as_json:
        typer.echo(json.dumps(res, indent=1))
    else:
        typer.echo(f"imported {len(res['imported'])} file(s) ({sum(x['rows'] for x in res['imported']):,} rows); "
                   f"skipped {len(res['skipped'])}; errors {len(res['errors'])}")
        for e in res["errors"]:
            typer.echo(f"ERROR {e['file']}: {e['error']}")
    if res["errors"]:
        raise typer.Exit(1)
