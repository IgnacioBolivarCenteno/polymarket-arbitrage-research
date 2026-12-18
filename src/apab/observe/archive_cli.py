"""``apab archive ...``: the raw-feed archive of ``apab observe`` (``observe.archive``).

``archive_app`` is a typer sub-app (the CLI registers it as ``apab archive``). The archive
directory comes from the settings like every other command (``observe.archive_dir``, or
``<general.data_dir>/archive``); ``--dir`` reads another copy. ``stats``, ``verify`` and
``status`` only read; ``ship`` copies closed files to another machine (and writes receipts),
``prune`` deletes shipped files older than N days (:mod:`apab.observe.archive_ship`).
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Annotated, Any

import typer
from pydantic import ValidationError
from rich.console import Console
from rich.markup import escape

from apab.config import load_settings
from apab.observe.archive import GB, KINDS, archive_directory, stats, verify
from apab.observe.archive_ship import ShipError, prune, ship, status

archive_app = typer.Typer(no_args_is_help=True,
                          help="The raw-feed archive of `apab observe` (observe.archive): coverage, checks, "
                               "shipping and pruning.")

DirOption = Annotated[
    Path | None,
    typer.Option("--dir", help="Archive directory (default: observe.archive_dir, or <data_dir>/archive)."),
]


def _console() -> Console:
    return Console(highlight=False, soft_wrap=True)  # long paths stay on one line


def _settings(ctx: typer.Context) -> Any:
    """The settings of the root command (``apab --config ...``), or ``load_settings()``
    ($APAB_CONFIG, ./config.toml, else the defaults) when the app runs on its own."""
    obj = ctx.find_root().obj
    getter = getattr(obj, "settings", None)
    if callable(getter):
        return getter()
    try:
        return load_settings()
    except (OSError, ValueError, ValidationError) as exc:
        Console(stderr=True, highlight=False).print(f"[red]cannot load the settings: {escape(str(exc))}[/red]")
        raise typer.Exit(2) from exc


def _directory(ctx: typer.Context, override: Path | None) -> Path:
    return override if override is not None else archive_directory(_settings(ctx))


def _utc(ms: int | None) -> str:
    if ms is None:
        return "-"
    return datetime.fromtimestamp(ms / 1000, UTC).strftime("%Y-%m-%d %H:%M:%S UTC")


def _bytes(n: float) -> str:
    for unit, size in (("GB", 1e9), ("MB", 1e6), ("KB", 1e3)):
        if n >= size:
            return f"{n / size:.2f} {unit}"
    return f"{n:.0f} B"


def _duration(seconds: float) -> str:
    seconds = int(round(seconds))
    h, rest = divmod(seconds, 3600)
    m, s = divmod(rest, 60)
    return f"{h}h{m:02d}m{s:02d}s" if h else (f"{m}m{s:02d}s" if m else f"{s}s")


def _kinds(kinds: dict[str, int]) -> str:
    order = [k for k in KINDS if k in kinds] + sorted(k for k in kinds if k not in KINDS)
    return ", ".join(f"{k} {kinds[k]:,}" for k in order) or "-"


@archive_app.command("stats")
def stats_cmd(ctx: typer.Context, directory: DirOption = None) -> None:
    """Days and hours covered, records by kind, raw and on-disk size, compression ratio, gaps
    between files and records dropped."""
    root = _directory(ctx, directory)
    out = _console()
    s = stats(root)
    out.print(f"archive: {root}", markup=False)
    if not s["files"]:
        out.print("no archive files yet (observe.archive = true records them while `apab observe` runs)")
        return
    unfinished = f", {len(s['unfinished'])} unfinished (being written, or left by a crash)" if s["unfinished"] else ""
    out.print(f"files: {s['files']}{unfinished}")
    days = ", ".join(f"{d} ({h}h)" for d, h in s["days"].items())
    out.print(f"covered: {_utc(s['first_ms'])} .. {_utc(s['last_ms'])}; {len(s['days'])} day(s), {s['hours']} hour(s): "
              f"{days}", markup=False)
    out.print(f"records: {s['records']:,} ({_kinds(s['kinds'])})", markup=False)
    ratio = f"{s['ratio']:.1f}x" if s["ratio"] else "-"
    out.print(f"size: {_bytes(s['raw_bytes'])} raw, {_bytes(s['file_bytes'])} on disk (compression {ratio})")
    if s["gaps"]:
        longest = max(s["gaps"], key=lambda g: g["seconds"])
        out.print(f"gaps between files: {len(s['gaps'])} (longest {_duration(longest['seconds'])} from "
                  f"{_utc(longest['from_ms'])})", markup=False)
        for g in s["gaps"][:20]:
            out.print(f"  {_utc(g['from_ms'])} .. {_utc(g['to_ms'])} ({_duration(g['seconds'])})", markup=False)
        if len(s["gaps"]) > 20:
            out.print(f"  ... {len(s['gaps']) - 20} more")
    else:
        out.print("gaps between files: none")
    out.print(f"dropped: {s['dropped']:,} record(s) (the writer fell behind)" if s["dropped"] else "dropped: none")
    if s["missing"]:
        out.print(f"[yellow]{len(s['missing'])} file(s) in index.jsonl are missing: "
                  f"{escape(', '.join(s['missing'][:5]))}[/yellow]")


@archive_app.command("verify")
def verify_cmd(
    ctx: typer.Context,
    deep: Annotated[bool, typer.Option("--deep", help="Also parse every record and check its time order (slow).")] = False,
    directory: DirOption = None,
) -> None:
    """Check that every file decompresses and matches index.jsonl; --deep also checks every
    record's JSON and that times never go back within a file. Exit code 1 on any error."""
    root = _directory(ctx, directory)
    out = _console()

    def progress(r: dict[str, Any]) -> None:
        if r["status"] == "error":
            out.print(f"[red]ERROR {escape(r['path'])}: {escape('; '.join(r['problems']))}[/red]")
        elif r["status"] == "unfinished":
            out.print(f"[yellow]unfinished {escape(r['path'])}: {r['records']:,} record(s) readable up to its last "
                      "flush (being written, or left by a crash)[/yellow]")

    out.print(f"archive: {root}" + (" (deep)" if deep else ""), markup=False)
    v = verify(root, deep=deep, progress=progress)
    for e in v["errors"]:
        if e["error"] == "indexed but missing":
            out.print(f"[red]ERROR {escape(e['path'])}: listed in index.jsonl but missing[/red]")
    summary = (f"{v['files']} file(s): {v['ok']} ok, {len(v['unfinished'])} unfinished, {len(v['errors'])} error(s); "
               f"{v['records']:,} records, {_bytes(v['raw_bytes'])} raw")
    if v["errors"]:
        out.print(f"[red]{escape(summary)}[/red]")
        raise typer.Exit(1)
    out.print(summary, markup=False)


@archive_app.command("ship")
def ship_cmd(
    ctx: typer.Context,
    to: Annotated[str | None, typer.Option("--to", help="Destination: a directory (e.g. the receiver's shared "
                                           "folder mounted here) or user@host:/path (rsync over SSH). Default: "
                                           "observe.archive_ship_to.")] = None,
    verify_mode: Annotated[str | None, typer.Option("--verify", help="readback (directory) or remote-sha "
                                                    "(user@host:/path); default by destination.")] = None,
    bwlimit: Annotated[str | None, typer.Option("--bwlimit", help="At most this many bytes/s, e.g. 20M or 500K "
                                                "(a plain number is KiB/s).")] = None,
    allow_same_drive: Annotated[bool, typer.Option("--allow-same-drive", help="Allow a destination on the "
                                                   "archive's own drive (normally a sign the share is not "
                                                   "mounted).")] = False,
    directory: DirOption = None,
) -> None:
    """Copy every closed archive file without a receipt to --to, verify the copy's SHA-256 and
    write a receipt (receipts.jsonl) plus MANIFEST.sha256 at the destination. Exit code 3 when
    the destination is unreachable (nothing deleted), 1 when a file failed, 2 on bad options."""
    settings = _settings(ctx)
    root = directory if directory is not None else archive_directory(settings)
    dest = to or str(getattr(settings.observe, "archive_ship_to", "") or "")
    out = _console()
    if not dest:
        out.print("[red]no destination: pass --to DIR or user@host:/path (or set observe.archive_ship_to)[/red]")
        raise typer.Exit(2)
    try:
        res = ship(root, dest, verify=verify_mode, bwlimit=bwlimit, allow_same_drive=allow_same_drive)
    except ShipError as exc:
        out.print(f"[red]archive ship: {escape(str(exc))}[/red]")
        raise typer.Exit(2) from exc
    if res.unreachable is not None:
        out.print(f"archive ship: destination unreachable: {res.unreachable}; {res.pending} file(s) wait, nothing "
                  "deleted", markup=False)
        raise typer.Exit(res.exit_code)
    for f in res.failed:
        out.print(f"[red]FAILED {escape(f['file'])}: {escape(f['error'])}[/red]")
    for x in res.set_aside:
        out.print(f"[yellow]a destination file had a wrong hash and was kept aside as {escape(x)}[/yellow]")
    for w in res.warnings:
        out.print(f"[yellow]{escape(w)}[/yellow]")
    out.print(f"archive ship to {dest}: {len(res.shipped)} file(s), {_bytes(res.bytes)} shipped and verified "
              f"({res.verify}); {len(res.already)} already there; {len(res.failed)} failed", markup=False)
    raise typer.Exit(res.exit_code)


@archive_app.command("prune")
def prune_cmd(
    ctx: typer.Context,
    keep_days: Annotated[float | None, typer.Option("--keep-days", help="Keep this many days locally "
                                                    "(default: observe.archive_keep_days).")] = None,
    dry_run: Annotated[bool, typer.Option("--dry-run", help="Only show what would be deleted.")] = False,
    force_unshipped: Annotated[bool, typer.Option("--force-unshipped", help="Also delete old files that were "
                                                  "NEVER shipped (their raw data is lost).")] = False,
    directory: DirOption = None,
) -> None:
    """Delete closed archive files older than --keep-days that have a shipping receipt."""
    settings = _settings(ctx)
    root = directory if directory is not None else archive_directory(settings)
    days = keep_days if keep_days is not None else float(settings.observe.archive_keep_days)
    out = _console()
    res = prune(root, days, dry_run=dry_run, force_unshipped=force_unshipped)
    verb = "would delete" if dry_run else "deleted"
    for d in res.deleted:
        mark = "" if d["shipped"] else " (UNSHIPPED)"
        out.print(f"{verb} {d['path']} ({_bytes(d['bytes'])}){mark}", markup=False)
    if res.kept_unshipped:
        out.print(f"[yellow]kept {len(res.kept_unshipped)} old file(s) without a receipt (ship them first, or "
                  "--force-unshipped)[/yellow]")
    out.print(f"{verb} {len(res.deleted)} file(s), {'would free' if dry_run else 'freed'} {_bytes(res.bytes)}",
              markup=False)


@archive_app.command("status")
def status_cmd(
    ctx: typer.Context,
    as_json: Annotated[bool, typer.Option("--json", help="Machine-readable output.")] = False,
    directory: DirOption = None,
) -> None:
    """Files, bytes, shipped vs unshipped, last ship, free disk, guard state and the days until
    the budget is hit at the last 24 h write rate."""
    settings = _settings(ctx)
    root = directory if directory is not None else archive_directory(settings)
    obs = settings.observe
    s = status(root, max_bytes=obs.archive_max_gb * GB, min_free_bytes=obs.archive_min_free_gb * GB,
               keep_days=obs.archive_keep_days)
    out = _console()
    if as_json:
        out.print(json.dumps(s, indent=1), markup=False)
        return
    out.print(f"archive: {root}", markup=False)
    out.print(f"files: {s['files']} ({_bytes(s['bytes'])}), {s['oldest_hour'] or '-'} .. {s['newest_hour'] or '-'}",
              markup=False)
    out.print(f"shipped: {s['shipped']['files']} ({_bytes(s['shipped']['bytes'])}); unshipped: "
              f"{s['unshipped']['files']} ({_bytes(s['unshipped']['bytes'])})", markup=False)
    last = s["last_ship"]
    out.print("last ship: " + (f"{_utc(last['finished_ms'])} {last['result']} to {last['dest']}" if last else "never"),
              markup=False)
    free = s["free_bytes"]
    out.print(f"free on the drive: {_bytes(free) if free is not None else '?'}", markup=False)
    g = s["guard"]
    out.print("guard: " + ("not running" if not g else ("PAUSED: " + str(g.get("pause_reason")) if g.get("paused")
                                                        else "archiving")), markup=False)
    sc = s.get("scope")
    out.print("scope: " + ("everything subscribed (no scope recorded)" if not sc else
                           f"{sc.get('scope')}" + (f", {sc.get('tokens')} token(s) archived" if sc.get("tokens") is not None
                                                   else "") + f" since {_utc(sc.get('since_ms'))}"), markup=False)
    days = s["days_until_budget"]
    rate = s["write_bytes_per_day"]
    out.print(f"write rate: {_bytes(rate) + '/day' if rate else '-'}; budget hit in "
              f"{f'{days:.1f} day(s)' if days is not None else '-'} if nothing is pruned", markup=False)
