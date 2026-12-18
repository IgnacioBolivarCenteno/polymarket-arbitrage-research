"""`apab discover fork`, `apab discover sample`, `apab discover sample-report`,
`apab discover merge-fork`, `apab discover fork-refresh` (``docs/discovery_fork.md``). Registered on the `discover` group by ``register``."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Annotated, Any

import typer
from rich.markup import escape
from rich.table import Table


def _cli() -> Any:
    from apab import cli  # noqa: PLC0415 - cli imports this module

    return cli


def fork(
    ctx: typer.Context,
    into: Annotated[Path, typer.Option("--into", help="The fork's catalog file (a new file, in a directory of its "
                                                      "own, e.g. ~/apab-opus/data/apab.db).")],
    label: Annotated[str, typer.Option("--label", help="A name for the fork (stored in its kv catalog.fork).")],
    as_json: Annotated[bool, typer.Option("--json")] = False,
) -> None:
    """Copy the catalog of the current config into a NEW file for a second proposer (the source is
    only read): the copy keeps the title screen, relationships and provenance, and forgets the
    analysed-group marks, the model-call history and the per-group bookkeeping."""
    from apab.discovery.fork import ForkError, fork_catalog  # noqa: PLC0415

    c = _cli()
    settings = c._state(ctx).settings()
    try:
        res = fork_catalog(settings.general.db_path, into, label=label, data_dir=settings.general.data_dir)
    except ForkError as exc:
        c._fail(str(exc))
    if as_json:
        typer.echo(json.dumps(res, indent=1, sort_keys=True))
        return
    out = c.console()
    out.print(f"forked {escape(res['source'])} ({res['source_bytes'] / 1e6:.1f} MB) into {escape(res['into'])} "
              f"({res['fork_bytes'] / 1e6:.1f} MB), label {escape(res['baseline']['label'])}")
    out.print("kept: " + ", ".join(f"{k} {v}" for k, v in res["kept"].items()))
    out.print(f"reset: {res['reset']['group_marks']} analysed-group marks, {res['reset']['llm_calls']} llm_calls rows, "
              "kv " + ", ".join(f"{k}* {v}" for k, v in res["reset"]["kv"].items()))
    out.print(f"baseline (kv catalog.fork): max proposer_event {res['baseline']['max_proposer_event']}, "
              f"max relationship rowid {res['baseline']['max_relationship_rowid']}")
    out.print("[yellow]Point a config of its own at it (general.data_dir / db_path in the fork's directory) - never "
              "the config of the running observer or of its nightly job.[/yellow]")


def sample(
    ctx: typer.Context,
    name: Annotated[str, typer.Option("--name", help="The sample's name (kv discovery.sample.NAME).")],
    likely: Annotated[int, typer.Option("--likely", help="Groups of LIKELY pairs to draw.")] = 40,
    possible: Annotated[int, typer.Option("--possible", help="Groups of POSSIBLE pairs to draw.")] = 40,
    seed: Annotated[int, typer.Option("--seed", help="Seed of random.Random (same catalog + seed: same sample).")] = 1,
    profile: Annotated[str | None, typer.Option("--profile", help="Rank as this profile would (default: the "
                                                                  "config's).")] = None,
    replace: Annotated[bool, typer.Option("--replace", help="Draw a sample of this name again.")] = False,
    as_json: Annotated[bool, typer.Option("--json")] = False,
) -> None:
    """Draw a stratified sample of the unseen screened-pair groups (likely / possible) for
    `apab discover llm --sample NAME`. No model call."""
    from apab.discovery.sample import SampleError, draw_sample  # noqa: PLC0415

    c = _cli()
    st = c._state(ctx)
    settings = c._with_profile(st.settings(), profile)
    db = st.db()
    try:
        rec = draw_sample(db, settings, name=name, likely=likely, possible=possible, seed=seed, replace=replace)
    except SampleError as exc:
        c._fail(str(exc))
    finally:
        db.close()
    if as_json:
        typer.echo(json.dumps(rec, indent=1, sort_keys=True))
        return
    drawn = {s: sum(v == s for v in rec["strata"].values()) for s in ("likely", "possible")}
    c.console().print(f"sample {escape(name)} (seed {seed}, profile {rec['profile']}, model {escape(rec['model'])}): "
                      f"{drawn['likely']} likely of {rec['unseen_at_draw']['likely']} unseen, {drawn['possible']} "
                      f"possible of {rec['unseen_at_draw']['possible']} unseen. Run it: apab discover llm --sample "
                      f"{escape(name)}")


def sample_report(
    ctx: typer.Context,
    name: Annotated[str, typer.Argument(help="The sample's name.")],
    profile: Annotated[str | None, typer.Option("--profile", help="The profile whose proposer is reported "
                                                                  "(default: the config's).")] = None,
    as_json: Annotated[bool, typer.Option("--json")] = False,
) -> None:
    """Cost, calls, tokens, seconds and yield per sampled group and per stratum, and the
    extrapolation to the whole pass. No model call."""
    from apab.discovery.sample import SampleError  # noqa: PLC0415
    from apab.discovery.sample import sample_report as build  # noqa: PLC0415

    c = _cli()
    st = c._state(ctx)
    settings = c._with_profile(st.settings(), profile)
    db = st.db()
    try:
        rep = build(db, settings, name)
    except SampleError as exc:
        c._fail(str(exc))
    finally:
        db.close()
    if as_json:
        typer.echo(json.dumps(rep, indent=1, sort_keys=True))
        return
    out = c.console()
    t = Table(title=f"sample {escape(name)}: {escape(rep['model'])} (profile {rep['profile']})")
    t.add_column("figure")
    for s in rep["strata"]:
        t.add_column(s, justify="right")
    keys = [k for k in next(iter(rep["strata"].values())) if k not in ("states", "extrapolated")]
    for k in keys:
        t.add_row(k, *(escape(str(r[k])) for r in rep["strata"].values()))
    t.add_row("states", *(escape(c.summarize_mapping(r["states"])) for r in rep["strata"].values()))
    for k in ("groups", "calls", "api_cost_usd", "group_hours", "wall_hours_at_parallel", "new_relationships"):
        t.add_row(f"whole pass: {k}", *(str((r["extrapolated"] or {}).get(k, "-")) for r in rep["strata"].values()))
    out.print(t)
    out.print("whole pass, both strata: " + ", ".join(f"{k} {v}" for k, v in rep["extrapolated_total"].items()))
    out.print("[yellow]Not known to this report:[/yellow]")
    for line in rep["cannot_know"]:
        out.print(f"  - {escape(line)}")


def merge_fork(
    ctx: typer.Context,
    fork_path: Annotated[Path, typer.Option("--fork", help="The fork's catalog file (read only).")],
    label: Annotated[str | None, typer.Option("--label", help="The merge's name (kv catalog.merge.NAME; default "
                                                              "the fork's label).")] = None,
    dry_run: Annotated[bool, typer.Option("--dry-run", help="Report what would be merged; write nothing.")] = False,
    implied: Annotated[bool, typer.Option("--implied", help="Match a new relationship to an existing one on the "
                                                            "same markets whose logic is equal.")] = False,
    as_json: Annotated[bool, typer.Option("--json")] = False,
) -> None:
    """Merge a fork's proposer pass into THIS config's catalog (run 2's copy of the run's catalog):
    provenance added to the relationships it has, new relationships re-checked and inserted
    PROPOSED / REJECTED. Never into a catalog an observer or nightly job runs on."""
    from apab.discovery.merge import MergeError, report_lines  # noqa: PLC0415
    from apab.discovery.merge import merge_fork as run  # noqa: PLC0415

    c = _cli()
    settings = c._state(ctx).settings()
    lock = c._discovery_lock(settings, 0.0)
    try:
        db = c._state(ctx).db()
        try:
            rep = run(db, settings, fork_path, label=label, dry_run=dry_run, implied=implied,
                      data_dir=settings.general.data_dir)
        except MergeError as exc:
            c._fail(str(exc))
        finally:
            db.close()
    finally:
        lock.release()
    if as_json:
        typer.echo(json.dumps(rep.as_dict(), indent=1, sort_keys=True))
        return
    out = c.console()
    for line in report_lines(rep):
        out.print(escape(line))
    if dry_run:
        out.print("[yellow]dry run: nothing written[/yellow]")


def fork_refresh(
    ctx: typer.Context,
    source: Annotated[Path, typer.Option("--from", help="The run's catalog (read only), e.g. ~/apab/data/apab.db.")],
    any_source: Annotated[bool, typer.Option("--any-source", help="Refresh from a catalog other than the one the "
                                                                  "fork was made from.")] = False,
    as_json: Annotated[bool, typer.Option("--json")] = False,
) -> None:
    """Bring THIS config's fork up to the run's catalog without the network: events, markets,
    clarification check times and the title screen's work (no relationship, provenance, mark,
    kv or model call is copied). Run with the FORK's config, between its sessions."""
    from apab.discovery.fork import ForkError, fork_baseline, refresh_fork  # noqa: PLC0415

    c = _cli()
    settings = c._state(ctx).settings()
    lock = c._discovery_lock(settings, 0.0)
    try:
        db = c._state(ctx).db()
        try:
            is_fork = fork_baseline(db) is not None
        finally:
            db.close()
        if not is_fork:
            c._fail(f"{settings.general.db_path} is not a fork: run fork-refresh with the FORK's config")
        try:
            res = refresh_fork(settings.general.db_path, source, any_source=any_source)
        except ForkError as exc:
            c._fail(str(exc))
    finally:
        lock.release()
    if as_json:
        typer.echo(json.dumps(res, indent=1, sort_keys=True))
        return
    c.console().print(f"refreshed {escape(res['fork'])} from {escape(res['source'])}: "
                      + ", ".join(f"{escape(k)} {v}" for k, v in res["rows"].items()) + " row(s)")


def register(discover_app: typer.Typer) -> None:
    discover_app.command("merge-fork")(merge_fork)
    discover_app.command("fork-refresh")(fork_refresh)
    discover_app.command("fork")(fork)
    discover_app.command("sample")(sample)
    discover_app.command("sample-report")(sample_report)
