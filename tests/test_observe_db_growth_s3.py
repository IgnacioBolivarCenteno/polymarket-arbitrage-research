"""observe.db's size and growth in the status and the doctor: the database is not
shipped and grew 0.9 GB a day in the dry run; past ``observe.max_db_gb`` samples, ladders and marks
stop being written."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

from apab.observe.doctor import (
    GB,  # noqa: E402
    WARN,
    check_disk,
    check_observe_db,
    db_growth_gb_per_day,
)
from apab.observe.status import DB_GROWTH_SAMPLE_S, db_growth, render
from apab.observe.store import ObservationStore


def test_growth_per_day_is_the_slope_over_the_day_seen_else_the_average_since_the_first_session(tmp_path):
    store = ObservationStore(tmp_path / "observe.db")
    sid = store.start_session(apab_version="t", settings={}, started_ms=1_000_000_000_000)
    store.flush()
    cache: dict = {}
    t = 1_000_000_000.0 + 2 * 86_400.0  # two days after the session's start
    first = db_growth(store, 2_000_000_000, cache, now=t)
    assert first["observe_db_growth_basis"] == "since the first session"
    assert round(first["observe_db_growth_mb_per_day"]) == 1000  # 2 GB over 2 days
    for i in range(1, 13):  # then 10 MB per 10 minutes: 1.44 GB a day
        out = db_growth(store, 2_000_000_000 + i * 10_000_000, cache, now=t + i * DB_GROWTH_SAMPLE_S)
    assert out["observe_db_growth_basis"] == "last 2.0 h" and round(out["observe_db_growth_mb_per_day"]) == 1440
    assert out["observe_db_free_bytes"] == 0
    assert sid is not None
    store.close()


def test_the_doctor_warns_a_week_before_the_database_limit_and_counts_its_growth_on_the_disk():
    obs = SimpleNamespace(max_db_gb=5.0, archive_min_free_gb=5.0, archive_max_gb=100.0, archive_keep_days=1.0,
                          archive_resume_margin_gb=1.0)
    status = {"storage": {"observe_db_growth_mb_per_day": 900.0, "observe_db_growth_basis": "last 24.0 h"}}
    rate, how = db_growth_gb_per_day(status, None)
    assert rate == 0.9 and how.startswith("measured")
    (c,) = check_observe_db(int(1.65 * GB), obs, rate, how)
    assert c.level == WARN and c.data["days_to_max"] == 3.7
    assert db_growth_gb_per_day(None, 33_200)[0] > 2.0  # the real run's estimate: 2.2 GB a day
    (d,) = check_disk(20 * GB, obs, 2.0, True, db_gb_per_day=2.0)
    assert d.data["days_fit"] == 3.75 and "observe.db's 2.00 GB/day" in d.detail


def test_observe_status_shows_the_database_growth():
    status = {"storage": {"observe_db_bytes": 2 * GB, "observe_db_growth_mb_per_day": 1500.0,
                          "observe_db_growth_basis": "last 24.0 h", "archive_gb": 1.0, "free_disk_gb": 20.0}}
    text = "\n".join(render(status, {"healthy": True}, None, Path("status.json")))
    assert "observe.db 2.00 GB (+1.50 GB/day, last 24.0 h)" in text


def test_db_size_names_each_tables_bytes_rows_per_day_and_class(tmp_path):
    from apab.observe.dbsize import render as render_sizes
    from apab.observe.dbsize import table_sizes

    store = ObservationStore(tmp_path / "observe.db")
    for i in range(500):
        store.insert("obs_samples", {"window_id": 1, "ts_ms": 1_800_000_000_000 + i * 10_000, "cost": 1.0,
                                     "payout": 1.1, "profit": 0.1, "roi": 0.1, "book_age_ms": 5.0})
    store.flush()
    store.close()
    rep = table_sizes(tmp_path / "observe.db")
    s = rep["tables"]["obs_samples"]
    assert s["class"] == "results" and s["rows"] == 500 and s["bytes"] > 0
    assert s["rows_per_day"] == round(500 / (4_990_000 / 86_400_000))
    assert rep["tables"]["obs_controller"]["class"] == "telemetry"
    assert any("obs_samples" in line for line in render_sizes(rep))


def test_the_memory_guards_hold_the_footprint_where_the_system_gives_it():
    """On macOS the rss (2.9-3.8 GB in the dry run) understates the footprint (6.8-8.1 GB); the guards read the
    footprint there (macOS ``ri_phys_footprint``), the resident size elsewhere."""
    from apab.observe.status import darwin_memory_bytes, guarded_mb

    class Lib:
        def proc_pid_rusage(self, pid, flavor, buf):
            info = buf._obj
            info.ri_resident_size, info.ri_phys_footprint = 3_000_000_000, 7_000_000_000
            return 0

    assert darwin_memory_bytes(1, lib=Lib()) == (3_000_000_000, 7_000_000_000)
    assert guarded_mb({"rss_mb": 3000.0, "footprint_mb": 7000.0}) == 7000.0
    assert guarded_mb({"rss_mb": 3000.0, "footprint_mb": None}) == 3000.0


def test_the_convoy_bench_runs_its_cases_offline():
    from apab.observe.convoy_bench import ConvoyBench

    rows = ConvoyBench(None, frames_per_s=400.0, sockets=3, frame_us=0.0, quiet_s=0.1, hog_s=0.2).run(["none", "hog"])
    assert [r["case"] for r in rows] == ["none", "hog"] and all(r["frames"] > 0 for r in rows)
