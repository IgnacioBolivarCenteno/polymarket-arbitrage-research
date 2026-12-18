"""``apab panel ...``: the core panel of ``apab observe`` (``observe.panel_rates``).

``panel_app`` is a typer sub-app (the CLI registers it as ``apab panel``; ``apab observe`` is a
command of its own, so the group sits next to it). ``plan`` reads the relationship database and
proposes rates for a token budget; ``show`` prints the panel recorded in ``observe.db``; ``rates``
records the configured rates in ``observe.db`` - refusing a LOWERED rate unless ``--force``
(``apab observe`` refuses to start on one: members would leave the panel mid-test).
"""

from __future__ import annotations

import json
import sqlite3
import time
from pathlib import Path
from typing import Annotated, Any

import typer
from pydantic import ValidationError
from rich.console import Console
from rich.markup import escape
from rich.table import Table

from apab.config import load_settings
from apab.observe.panel import PanelRates, PanelRatesLowered, PanelState, plan_rates, rates_toml

panel_app = typer.Typer(no_args_is_help=True,
                        help="The core panel of `apab observe` (observe.panel_rates): plan rates, show, record rates.")

JsonOption = Annotated[bool, typer.Option("--json", help="Print JSON instead of tables.")]


def _console() -> Console:
    return Console(highlight=False, soft_wrap=True)


def _settings(ctx: typer.Context) -> Any:
    obj = ctx.find_root().obj
    getter = getattr(obj, "settings", None)
    if callable(getter):
        return getter()
    try:
        return load_settings()
    except (OSError, ValueError, ValidationError) as exc:
        Console(stderr=True, highlight=False).print(f"[red]cannot load the settings: {escape(str(exc))}[/red]")
        raise typer.Exit(2) from exc


def _database(ctx: typer.Context, settings: Any) -> Any:
    obj = ctx.find_root().obj
    getter = getattr(obj, "db", None)
    if callable(getter):
        return getter()
    from apab.storage.db import Database  # noqa: PLC0415

    return Database(settings.general.db_path)


def _observe_db(settings: Any) -> Path:
    from apab.observe.runtime import observe_db_path  # noqa: PLC0415

    return observe_db_path(settings)


@panel_app.command("plan")
def plan_cmd(
    ctx: typer.Context,
    budget_tokens: Annotated[int, typer.Option("--budget-tokens", help="Tokens (2 per market) the panel may use.")],
    as_json: JsonOption = False,
) -> None:
    """Propose observe.panel_rates for a token budget: equal precision per stratum (the same
    expected number of members in each, so small strata get higher rates), computed with the
    real hash on the relationships observable now (a market shared by panel relationships counts
    once)."""
    from apab.observe.universe import panel_frame  # noqa: PLC0415

    if budget_tokens <= 0:
        Console(stderr=True).print("[red]--budget-tokens must be > 0[/red]")
        raise typer.Exit(2)
    settings = _settings(ctx)
    db = _database(ctx, settings)
    try:
        frame, skipped = panel_frame(db, settings, int(time.time() * 1000))
    finally:
        db.close()
    plan = plan_rates(frame, budget_tokens, settings.observe.panel_seed)
    plan["skipped"] = dict(sorted(skipped.items()))
    plan["toml"] = rates_toml(plan["rates"])
    if as_json:
        typer.echo(json.dumps(plan, indent=2, sort_keys=True))
        return
    out = _console()
    out.print(f"{plan['relationships']:,} observable relationship(s) in {len(plan['strata'])} strata; budget "
              f"{budget_tokens:,} tokens; seed {settings.observe.panel_seed!r}", markup=False)
    t = Table(title="proposed panel")
    for col in ("stratum", "relationships", "markets", "tokens", "pi", "expected members", "members (now)",
                "member tokens"):
        t.add_column(col, justify="left" if col == "stratum" else "right")
    for s in plan["strata"]:
        t.add_row(escape(s["stratum"]), f"{s['relationships']:,}", f"{s['markets']:,}", f"{s['tokens']:,}",
                  f"{s['pi']:.4f}", f"{s['expected_members']:.1f}", f"{s['members']:,}", f"{s['member_tokens']:,}")
    out.print(t)
    out.print(f"panel: {plan['panel_members']:,} relationship(s), {plan['panel_tokens']:,} tokens with this seed "
              f"(shared markets once; expected over other seeds {plan['expected_panel_tokens']:,.0f})")
    if plan["skipped"]:
        out.print("not observable now: " + ", ".join(f"{k} {v:,}" for k, v in plan["skipped"].items()), markup=False)
    out.print("for config.toml [observe]:", markup=False)
    out.print(plan["toml"], markup=False)


def _read_panel(path: Path) -> dict[str, Any]:
    """The recorded panel, read-only (empty when observe.db or its panel tables do not exist)."""
    if not path.is_file():
        return {"seed": None, "rates": {}, "decisions": {}, "tracked": {}}
    conn = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=5.0)
    try:
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
        if "obs_panel" not in tables:
            return {"seed": None, "rates": {}, "decisions": {}, "tracked": {}}
        seed = conn.execute("SELECT value FROM obs_meta WHERE key = 'panel_seed'").fetchone()
        rates = dict(conn.execute("SELECT stratum, pi FROM obs_panel_rates").fetchall())
        decisions = {r[0]: (r[1], r[2]) for r in conn.execute("SELECT relationship_id, stratum, u FROM obs_panel")}
        last = conn.execute("SELECT MAX(session_id) FROM obs_universe WHERE valid_from_ms IS NOT NULL").fetchone()[0]
        tracked: dict[str, int] = {}
        if last is not None:
            for rid, on in conn.execute("SELECT relationship_id, tracked FROM obs_universe WHERE session_id = ? AND "
                                        "panel = 1 AND valid_to_ms IS NULL", (last,)):
                tracked[rid] = int(on or 0)
        return {"seed": seed[0] if seed else None, "rates": rates, "decisions": decisions, "tracked": tracked,
                "session_id": last}
    finally:
        conn.close()


@panel_app.command("show")
def show_cmd(ctx: typer.Context, as_json: JsonOption = False) -> None:
    """The panel recorded in observe.db by stratum: relationships decided, rate in force,
    members, and members tracked in the latest session's current universe."""
    settings = _settings(ctx)
    path = _observe_db(settings)
    p = _read_panel(path)
    strata: dict[str, dict[str, Any]] = {}
    for rid, (stratum, u) in p["decisions"].items():
        s = strata.setdefault(stratum, {"stratum": stratum, "relationships": 0, "members": 0, "tracked": 0,
                                        "pi": p["rates"].get(stratum, 0.0)})
        s["relationships"] += 1
        if u < s["pi"]:
            s["members"] += 1
            s["tracked"] += p["tracked"].get(rid, 0)
    rows = [strata[k] for k in sorted(strata)]
    if as_json:
        typer.echo(json.dumps({"observe_db": str(path), "seed": p["seed"], "strata": rows}, indent=2, sort_keys=True))
        return
    out = _console()
    out.print(f"observe.db: {path}; seed {p['seed']!r}", markup=False)
    if not rows:
        out.print("no panel recorded yet (set observe.panel_rates and run `apab observe`)")
        return
    t = Table(title="core panel")
    for col in ("stratum", "relationships", "pi", "members", "tracked now"):
        t.add_column(col, justify="left" if col == "stratum" else "right")
    for s in rows:
        t.add_row(escape(s["stratum"]), f"{s['relationships']:,}", f"{s['pi']:.4f}", f"{s['members']:,}",
                  f"{s['tracked']:,}")
    out.print(t)
    out.print(f"members: {sum(s['members'] for s in rows):,} of {sum(s['relationships'] for s in rows):,}")


@panel_app.command("rates")
def rates_cmd(
    ctx: typer.Context,
    force: Annotated[bool, typer.Option("--force", help="Record LOWERED rates too (members leave the panel).")] = False,
) -> None:
    """Record the configured observe.panel_rates in observe.db. A lowered rate (or a new
    panel_seed) is refused unless --force: it drops members, so do it between tests only."""
    from apab.observe.store import ObservationStore  # noqa: PLC0415

    settings = _settings(ctx)
    obs = settings.observe
    out = _console()
    store = ObservationStore(_observe_db(settings))
    try:
        state = PanelState.from_stored(store.load_panel(), seed=obs.panel_seed)
        config = PanelRates(obs.panel_rates)
        lowered, _raised = state.rate_changes(config)
        try:
            changes = state.apply_config(config, obs.panel_seed, force=force)
        except PanelRatesLowered as exc:
            out.print(f"[red]{escape(str(exc))}[/red]")
            raise typer.Exit(1) from exc
        for s, old, new in changes:
            out.print(f"{'LOWERED' if (s, old, new) in lowered else 'raised'} {s}: {old:g} -> {new:g}", markup=False)
        rates, decisions = state.take_unsaved()
        store.save_panel(seed=state.seed, rates=rates, decisions=decisions, session_id=None,
                         now_ms=int(time.time() * 1000))
        store.flush()
        if not changes and not decisions:
            out.print("the recorded rates already match observe.panel_rates" if state.rates
                      else "no panel recorded yet: nothing to change")
    finally:
        store.close()
