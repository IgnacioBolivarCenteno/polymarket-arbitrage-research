"""The study counts only verified relationships: ``apab study report|export|replay`` read the
CURRENT status of every observed relationship from the catalog database and count only those that
are verified or active; the rest is reported by status. Synthetic observe.db files from
``test_observe_study.build_study`` (windows 1-5 of R1/R2/R3, three virtual positions, four
relationship-hours of landscape); only the statuses in the catalog differ here."""

from __future__ import annotations

import csv
import hashlib
import json
import sqlite3
from pathlib import Path

import httpx
import pytest
from rich.console import Console
from test_observe_study import T0, H, build_study
from typer.testing import CliRunner

import apab.cli as cli
from apab.observe.analysis import (
    ReplayParams,
    build_report,
    catalog_statuses,
    export_tables,
    render_replay,
    render_report,
    replay,
)

# Windows: 1 R1, 2 R2, 3 R1, 4 R3, 5 R2.  Positions: 1 R1, 2 R2, 3 R2.  Landscape relationship-hours:
# R1 (two rows of one hour, merged) 1, R2 2, R3 1.


def set_status(catalog: Path, **statuses: str | None) -> None:
    """Set (or, with None, remove) the catalog status of R1/R2/R3."""
    conn = sqlite3.connect(catalog)
    for rid, status in statuses.items():
        if status is None:
            conn.execute("DELETE FROM relationships WHERE id = ?", (rid,))
        else:
            conn.execute("UPDATE relationships SET status = ? WHERE id = ?", (status, rid))
    conn.commit()
    conn.close()


@pytest.fixture
def mixed(tmp_path):
    """R1 active, R2 proposed, R3 rejected."""
    obs, catalog = build_study(tmp_path)
    set_status(catalog, R1="active", R2="proposed", R3="rejected")
    return obs, catalog


def window_ids(rep) -> int:
    return rep["windows"]["total"]


# ---------------------------------------------------------------------------------------- the default


def test_default_counts_only_verified_and_active_windows(mixed):
    obs, catalog = mixed
    rep = build_report(obs, catalog_path=catalog)
    sel = rep["selection"]
    assert sel["mode"] == "verified" and sel["include_unverified"] is False
    assert sel["counted_statuses"] == ["verified", "active"]
    assert "verified or active now" in sel["rule"]
    assert rep["windows"]["total"] == 2  # windows 1 and 3 (R1)
    assert rep["windows"]["excluded"] == {
        "counted": 2, "excluded": 3, "counted_by_status": {"active": 2},
        "excluded_by_status": {"proposed": 2, "rejected": 1}}
    assert sel["windows"] == rep["windows"]["excluded"]
    assert rep["virtual_positions"]["total"] == 1
    assert rep["virtual_positions"]["excluded"]["excluded_by_status"] == {"proposed": 2}
    assert rep["landscape"]["rel_hours"] == 1 and rep["landscape"]["relationships"] == 1
    assert rep["landscape"]["excluded"]["excluded"] == 3
    assert rep["landscape"]["excluded"]["excluded_by_status"] == {"proposed": 2, "rejected": 1}
    assert sel["relationships"] == {
        "counted": 1, "excluded": 2, "counted_by_status": {"active": 1},
        "excluded_by_status": {"proposed": 1, "rejected": 1}}
    assert sel["catalog"] == str(catalog) and sel["note"] is None


def test_every_section_excludes_consistently(mixed):
    obs, catalog = mixed
    rep = build_report(obs, catalog_path=catalog)
    # the counted windows are R1's only; their breakdowns and the daily table agree
    assert sum(g["windows"] for g in rep["windows"]["breakdowns"]["stratum"]) == 2
    assert sum(d["windows"] for d in rep["windows"]["per_day"]) == 2
    status = {g["key"]: g["windows"] for g in rep["windows"]["breakdowns"]["status"]}
    assert status == {"active": 2}
    assert rep["landscape"]["groups"]["stratum"][0]["key"] == "top"
    assert [g["key"] for g in rep["landscape"]["groups"]["stratum"]] == ["top"]
    assert {x["relationship_id"] for x in rep["landscape"]["closest"]} == {"R1"}
    assert rep["windows"]["ladder_windows"] == 1  # window 1 has the ladder; window 3 none
    assert rep["landscape"]["rows"] == 2  # R1's two rows of one hour
    assert rep["landscape"]["merged_rows"] == 1


def test_coverage_is_not_filtered(mixed, tmp_path):
    obs, catalog = mixed
    filtered = build_report(obs, catalog_path=catalog)["coverage"]
    everything = build_report(obs, catalog_path=catalog, include_unverified=True)["coverage"]
    assert filtered == everything
    assert filtered["sessions"] == 2 and filtered["observed_h"] == pytest.approx(25.0)


def test_include_unverified_adds_proposed_only(mixed):
    obs, catalog = mixed
    rep = build_report(obs, catalog_path=catalog, include_unverified=True)
    sel = rep["selection"]
    assert sel["mode"] == "include_unverified" and sel["counted_statuses"] == ["verified", "active", "proposed"]
    assert "PLUS proposed" in sel["rule"] and "provisional" in sel["rule"]
    assert rep["windows"]["total"] == 4  # R1 + R2; R3 is rejected
    assert rep["windows"]["excluded"]["excluded_by_status"] == {"rejected": 1}
    assert {g["key"]: g["windows"] for g in rep["windows"]["breakdowns"]["status"]} == {"active": 2, "proposed": 2}
    assert rep["virtual_positions"]["total"] == 3 and rep["landscape"]["rel_hours"] == 3


@pytest.mark.parametrize("status", ["rejected", "suspended", "retired", None])
def test_rejected_suspended_retired_and_unknown_are_never_counted(tmp_path, status):
    obs, catalog = build_study(tmp_path)
    set_status(catalog, R2=status)  # None: R2 is not in the catalog at all
    label = status or "unknown"
    for include in (False, True):
        rep = build_report(obs, catalog_path=catalog, include_unverified=include)
        assert rep["windows"]["total"] == 3  # R1 x2 + R3
        assert rep["windows"]["excluded"]["excluded_by_status"] == {label: 2}
        assert rep["selection"]["relationships"]["excluded_by_status"] == {label: 1}
        assert rep["virtual_positions"]["excluded"]["excluded_by_status"] == {label: 2}


def test_status_is_the_current_one_not_the_one_at_observation_time(mixed):
    obs, catalog = mixed
    assert build_report(obs, catalog_path=catalog)["windows"]["total"] == 2
    set_status(catalog, R2="verified")  # verified after it was observed: counts from now on
    rep = build_report(obs, catalog_path=catalog)
    assert rep["windows"]["total"] == 4 and rep["windows"]["excluded"]["excluded_by_status"] == {"rejected": 1}
    assert {g["key"]: g["windows"] for g in rep["windows"]["breakdowns"]["status"]} == {"active": 2, "verified": 2}
    set_status(catalog, R1="suspended")  # suspended after: stops counting
    rep = build_report(obs, catalog_path=catalog)
    assert rep["windows"]["total"] == 2
    assert rep["windows"]["excluded"]["excluded_by_status"] == {"rejected": 1, "suspended": 2}


def test_all_excluded_gives_the_zero_window_picture(tmp_path):
    obs, catalog = build_study(tmp_path)
    set_status(catalog, R1="proposed", R2="proposed", R3="proposed")
    rep = build_report(obs, catalog_path=catalog)
    assert rep["windows"]["total"] == 0 and rep["virtual_positions"]["total"] == 0
    assert rep["landscape"]["rel_hours"] == 0
    assert rep["windows"]["excluded"]["excluded_by_status"] == {"proposed": 5}
    con = Console(record=True, width=220)
    render_report(rep, con)
    text = con.export_text()
    assert "0 opportunity windows" in text and "windows excluded by current status: 5 excluded (proposed 5)" in text
    json.dumps(rep)


def test_range_limits_the_exclusion_counts_too(mixed):
    obs, catalog = mixed
    rep = build_report(obs, catalog_path=catalog, since_ms=T0 + 11 * H, until_ms=T0 + 24 * H)
    # window 5 (R2, proposed) is the only one in range
    assert rep["windows"]["total"] == 0
    assert rep["windows"]["excluded"] == {"counted": 0, "excluded": 1, "counted_by_status": {},
                                          "excluded_by_status": {"proposed": 1}}
    assert rep["selection"]["relationships"]["excluded"] == 2  # R2 (window, position) and R3 (landscape, 14 h)


# ---------------------------------------------------------------------------------------- no catalog


def test_without_a_catalog_everything_is_counted_and_labelled(mixed, tmp_path):
    obs, _ = mixed
    for catalog in (None, tmp_path / "missing.db", ":memory:"):
        rep = build_report(obs, catalog_path=catalog)
        sel = rep["selection"]
        assert sel["mode"] == "unchecked" and "NOT FILTERED" in sel["rule"]
        assert sel["note"] and sel["counted_statuses"] == []
        assert rep["windows"]["total"] == 5 and rep["windows"]["excluded"]["excluded"] == 0
        assert {g["key"] for g in rep["windows"]["breakdowns"]["status"]} == {"unchecked"}
        con = Console(record=True, width=220)
        render_report(rep, con)
        text = con.export_text()
        assert "WARNING" in text and "NOT FILTERED" in text and "Do not read these numbers as verified-only" in text
        assert "excluded by current status" not in text  # nothing was checked, so no exclusion claim


def test_a_catalog_without_the_relationships_table_is_unusable(mixed, tmp_path):
    obs, _ = mixed
    bad = tmp_path / "not_a_catalog.db"
    sqlite3.connect(bad).execute("CREATE TABLE t (x)").connection.close()
    rep = build_report(obs, catalog_path=bad)
    assert rep["selection"]["mode"] == "unchecked" and "unreadable" in rep["selection"]["note"]
    assert rep["windows"]["total"] == 5
    (tmp_path / "junk.db").write_bytes(b"not a database" * 200)
    assert build_report(obs, catalog_path=tmp_path / "junk.db")["selection"]["mode"] == "unchecked"


def test_an_empty_catalog_means_every_relationship_is_unknown(tmp_path):
    obs, _ = build_study(tmp_path)
    from apab.storage.db import Database

    empty = tmp_path / "empty.db"
    Database(empty).close()
    rep = build_report(obs, catalog_path=empty)
    assert rep["selection"]["mode"] == "verified" and rep["windows"]["total"] == 0
    assert rep["windows"]["excluded"]["excluded_by_status"] == {"unknown": 5}


def test_catalog_statuses_reads_only_what_it_is_asked_for(mixed, tmp_path):
    _, catalog = mixed
    statuses, note = catalog_statuses(catalog, ["R1", "R2", "nope"])
    assert note is None and statuses == {"R1": "active", "R2": "proposed"}
    assert catalog_statuses(None, [])[0] is None
    assert catalog_statuses(tmp_path / "x.db", ["R1"])[0] is None
    many = [f"R{i}" for i in range(2000)]  # more ids than one SQL statement takes
    got, _ = catalog_statuses(catalog, many)
    assert got is not None and set(got) == {"R1", "R2", "R3"}


# ---------------------------------------------------------------------------------------- text, determinism


def test_the_report_header_states_the_rule_and_the_exclusions(mixed):
    obs, catalog = mixed
    # wide enough that no line wraps whatever the temporary path's length (macOS: long), and the
    # whitespace flattened: independent of the console's width
    con = Console(record=True, width=100_000)
    render_report(build_report(obs, catalog_path=catalog), con)
    text = " ".join(con.export_text().split())
    assert "counted: relationships verified or active now" in text
    assert f"status read from {catalog}" in text
    assert "windows 3 excluded (proposed 2, rejected 1)" in text
    assert "relationships 2 excluded (proposed 1, rejected 1)" in text
    assert "2 opportunity windows" in text
    assert "windows excluded by current status: 3 excluded (proposed 2, rejected 1)" in text
    assert "positions excluded by current status: 2 excluded (proposed 2)" in text
    assert "relationship-hours excluded by current status: 3 excluded (proposed 2, rejected 1)" in text
    assert "by current status" in text  # the window breakdown
    con = Console(record=True, width=100_000)
    render_report(build_report(obs, catalog_path=catalog, include_unverified=True), con)
    text = " ".join(con.export_text().split())
    assert "PLUS proposed" in text and "provisional" in text and "4 opportunity windows" in text


def test_report_is_deterministic(mixed):
    obs, catalog = mixed
    a = build_report(obs, catalog_path=catalog, now_ms=1)
    b = build_report(obs, catalog_path=catalog, now_ms=1)
    assert json.dumps(a, sort_keys=False) == json.dumps(b, sort_keys=False)
    assert list(a["selection"]["windows"]["excluded_by_status"]) == ["proposed", "rejected"]  # fixed order


def test_reading_statuses_never_writes_either_database(mixed):
    obs, catalog = mixed
    before = (hashlib.sha256(obs.read_bytes()).hexdigest(), hashlib.sha256(catalog.read_bytes()).hexdigest())
    build_report(obs, catalog_path=catalog)
    replay(obs, ReplayParams(), catalog_path=catalog)
    export_tables(obs, obs.parent / "csv", catalog_path=catalog)
    after = (hashlib.sha256(obs.read_bytes()).hexdigest(), hashlib.sha256(catalog.read_bytes()).hexdigest())
    assert before == after


# ---------------------------------------------------------------------------------------- export


def read_csv(path: Path) -> list[dict[str, str]]:
    with path.open(newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def test_export_adds_a_status_column_and_keeps_every_row(mixed, tmp_path):
    obs, catalog = mixed
    out = tmp_path / "csv"
    written = {w["table"]: w for w in export_tables(obs, out, catalog_path=catalog)}
    wins = read_csv(out / "obs_windows.csv")
    assert len(wins) == 5 == written["obs_windows"]["rows"]  # nothing filtered
    assert [(w["id"], w["relationship_id"], w["status"]) for w in wins] == [
        ("1", "R1", "active"), ("2", "R2", "proposed"), ("3", "R1", "active"), ("4", "R3", "rejected"),
        ("5", "R2", "proposed")]
    assert written["obs_windows"]["columns"][-1] == "status"
    assert [v["status"] for v in read_csv(out / "obs_vpositions.csv")] == ["active", "proposed", "proposed"]
    assert sorted(x["status"] for x in read_csv(out / "obs_landscape.csv")) == [
        "active", "active", "proposed", "proposed", "rejected"]
    assert "status" not in read_csv(out / "obs_gaps.csv")[0]  # no relationship there
    assert "status" not in written["obs_gaps"]["columns"] and "status" not in written["obs_universe"]["columns"]
    set_status(catalog, R3=None)
    export_tables(obs, out, catalog_path=catalog)
    assert read_csv(out / "obs_windows.csv")[3]["status"] == "unknown"
    readme = (out / "README.txt").read_text(encoding="utf-8")
    assert "status  " in readme or " status " in readme
    assert "verified and active only" in readme and f"relationship statuses read from {catalog}" in readme
    assert "unchecked = no catalog was available" in readme


def test_export_without_a_catalog_says_unchecked(mixed, tmp_path):
    obs, _ = mixed
    out = tmp_path / "csv"
    export_tables(obs, out)
    assert {w["status"] for w in read_csv(out / "obs_windows.csv")} == {"unchecked"}
    assert "no relationship statuses" in (out / "README.txt").read_text(encoding="utf-8")


# ---------------------------------------------------------------------------------------- replay


def test_replay_simulates_only_counted_windows(mixed):
    obs, catalog = mixed
    params = ReplayParams(capital=100, per_trade=25, delay_ms=500)
    res = replay(obs, params, catalog_path=catalog)
    assert res["windows"] == 2
    assert res["selection"]["mode"] == "verified"
    assert res["selection"]["windows"]["excluded_by_status"] == {"proposed": 2, "rejected": 1}
    assert {t["relationship_id"] for r in res["rules"].values() for t in r["trade_list"]} <= {"R1"}
    full = replay(obs, params, catalog_path=catalog, include_unverified=True)
    assert full["windows"] == 4 and full["selection"]["windows"]["excluded_by_status"] == {"rejected": 1}
    unchecked = replay(obs, params)
    assert unchecked["windows"] == 5 and unchecked["selection"]["mode"] == "unchecked"
    json.dumps(res)
    con = Console(record=True, width=240)
    render_replay(res, con)
    text = con.export_text()
    assert "counted: relationships verified or active now" in text and "3 excluded (proposed 2, rejected 1)" in text
    con = Console(record=True, width=240)
    render_replay(unchecked, con)
    assert "NOT FILTERED" in con.export_text()


def test_replay_positions_of_excluded_relationships_do_not_feed_the_history(mixed):
    obs, catalog = mixed
    params = ReplayParams(capital=100, per_trade=25, delay_ms=500, exit_at=0.5)
    res = replay(obs, params, rules=("fastest",), catalog_path=catalog)
    assert res["windows"] == 2 and res["rules"]["fastest"]["windows"] == 2


# ---------------------------------------------------------------------------------------- CLI

ENV = {"COLUMNS": "250"}


def _no_network(request: httpx.Request) -> httpx.Response:
    raise httpx.ConnectError("network disabled in tests", request=request)


@pytest.fixture
def run(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    for var in ("APAB_CONFIG", "ANTHROPIC_API_KEY"):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setattr(cli, "HTTP_TRANSPORT", httpx.MockTransport(_no_network))
    cfg = tmp_path / "config.toml"
    runner = CliRunner()

    def invoke(*args: str, code: int | None = 0):
        res = runner.invoke(cli.app, ["--config", str(cfg), *args], env=ENV)
        if code is not None:
            assert res.exit_code == code, res.output
        return res

    invoke("init")
    return invoke


def test_cli_report_counts_verified_only_by_default(run, tmp_path):
    _, catalog = build_study(tmp_path / "data")
    set_status(catalog, R1="active", R2="proposed", R3="rejected")
    rep = json.loads(run("study", "report", "--json").stdout)
    assert rep["windows"]["total"] == 2 and rep["selection"]["mode"] == "verified"
    out = run("study", "report").output
    assert "counted: relationships verified or active now" in out and "windows 3 excluded" in out
    rep = json.loads(run("study", "report", "--json", "--include-unverified").stdout)
    assert rep["windows"]["total"] == 4 and rep["selection"]["mode"] == "include_unverified"
    assert "PLUS proposed" in run("study", "report", "--include-unverified").output


def test_cli_catalog_option_reads_another_catalog(run, tmp_path):
    build_study(tmp_path / "data")
    other = tmp_path / "other"
    other.mkdir()
    _, other_catalog = build_study(other)
    set_status(other_catalog, R1="retired", R2="retired", R3="verified")
    rep = json.loads(run("study", "report", "--json", "--catalog", str(other_catalog)).stdout)
    assert rep["windows"]["total"] == 1 and rep["selection"]["catalog"] == str(other_catalog)
    assert rep["selection"]["windows"]["excluded_by_status"] == {"retired": 4}
    # the default catalog (general.db_path) has all three verified or active
    assert json.loads(run("study", "report", "--json").stdout)["windows"]["total"] == 5


def test_cli_without_a_catalog_warns_and_counts_everything(run, tmp_path):
    obs, catalog = build_study(tmp_path / "data")
    catalog.unlink()
    out = run("study", "report").output
    assert "WARNING" in out and "NOT FILTERED" in out and "5 opportunity windows" in out
    assert json.loads(run("study", "report", "--json").stdout)["selection"]["mode"] == "unchecked"
    assert "NOT FILTERED" in run("study", "replay").output


def test_cli_export_and_replay(run, tmp_path):
    _, catalog = build_study(tmp_path / "data")
    set_status(catalog, R2="proposed")
    run("study", "export", str(tmp_path / "csv"))
    assert {w["status"] for w in read_csv(tmp_path / "csv" / "obs_windows.csv")} == {"active", "proposed", "verified"}
    res = json.loads(run("study", "replay", "--json").stdout)
    assert res["windows"] == 3 and res["selection"]["windows"]["excluded_by_status"] == {"proposed": 2}
    res = json.loads(run("study", "replay", "--json", "--include-unverified").stdout)
    assert res["windows"] == 5
    assert "excluded" in run("study", "replay").output
