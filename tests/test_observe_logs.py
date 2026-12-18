"""Structured JSON logs of `apab observe`: line format, event names, daily files, age and size limits."""

from __future__ import annotations

import json
import logging
from datetime import UTC, datetime

from apab.observe.logs import JsonLogHandler, event_name, format_record, log_files, prune_logs

DAY_MS = 86_400_000


def ms(day: str) -> int:
    return int(datetime.strptime(day, "%Y%m%d").replace(tzinfo=UTC).timestamp() * 1000)


def record(msg: str, *args, level=logging.WARNING, created_ms: int | None = None, **extra) -> logging.LogRecord:
    r = logging.LogRecord("apab.monitor", level, __file__, 1, msg, args, None)
    for k, v in extra.items():
        setattr(r, k, v)
    if created_ms is not None:
        r.created = created_ms / 1000
    return r


def test_a_line_has_the_fields_an_explicit_or_derived_event_and_extras():
    line = format_record(record("feed: %d of %d connection(s) down", 2, 5, event="feed_down", shards=[1, 2],
                                obj=object()))
    assert line["level"] == "WARNING" and line["logger"] == "apab.monitor"
    assert line["msg"] == "feed: 2 of 5 connection(s) down" and line["event"] == "feed_down"
    assert line["shards"] == [1, 2] and line["obj"].startswith("<object")
    assert isinstance(line["ts"], int) and line["time"].endswith("+00:00")
    json.dumps(line)
    derived = event_name(record("feed: %d of %d connection(s) down", 3, 4))
    assert derived == "apab.monitor:feed_d_of_d_connection_s_down"  # the same whatever the numbers


def test_exceptions_carry_their_traceback():
    try:
        raise ZeroDivisionError("division by zero")
    except ZeroDivisionError:
        import sys

        r = logging.LogRecord("x", logging.ERROR, __file__, 1, "failed", (), sys.exc_info())
    assert "ZeroDivisionError" in format_record(r)["exc"]


def test_files_rotate_daily_and_old_ones_are_deleted(tmp_path):
    for day in ("20260101", "20260110"):  # 30 and 21 days old on 2026-01-31
        (tmp_path / f"observe-{day}.jsonl").write_text("{}\n")
    (tmp_path / "supervisor-20260101.jsonl").write_text("{}\n")  # another prefix: not this handler's
    h = JsonLogHandler(tmp_path, keep_days=14, max_bytes=1e9, wall_ms=lambda: ms("20260131"))
    try:
        h.handle(record("first", created_ms=ms("20260130") + 5))
        h.handle(record("second", created_ms=ms("20260131") + 5))
    finally:
        h.close()
    names = sorted(p.name for p in tmp_path.iterdir())
    assert names == ["observe-20260130.jsonl", "observe-20260131.jsonl", "supervisor-20260101.jsonl"]
    assert json.loads((tmp_path / "observe-20260131.jsonl").read_text())["msg"] == "second"


def test_the_total_size_is_capped_oldest_first_never_the_current_file(tmp_path):
    for day in ("20260101", "20260102", "20260103"):
        (tmp_path / f"observe-{day}.jsonl").write_text("x" * 100)
    current = tmp_path / "observe-20260103.jsonl"
    deleted = prune_logs(tmp_path, keep_days=30, max_bytes=150, now_ms=ms("20260103"), current=current)
    assert [p.name for p in deleted] == ["observe-20260101.jsonl", "observe-20260102.jsonl"]
    assert prune_logs(tmp_path, keep_days=30, max_bytes=1, now_ms=ms("20260103"), current=current) == []
    assert [d for d, _ in log_files(tmp_path)] == ["20260103"]


def test_a_busy_day_is_pruned_while_it_is_written(tmp_path):
    (tmp_path / "observe-20260101.jsonl").write_text("x" * 10_000)
    h = JsonLogHandler(tmp_path, keep_days=30, max_bytes=2_000, wall_ms=lambda: ms("20260102"))
    try:
        for i in range(10):
            h.handle(record("line %d", i, created_ms=ms("20260102") + i))
    finally:
        h.close()
    assert sorted(p.name for p in tmp_path.iterdir()) == ["observe-20260102.jsonl"]


def test_a_write_failure_never_reaches_the_caller(tmp_path, monkeypatch):
    h = JsonLogHandler(tmp_path, wall_ms=lambda: ms("20260102"))
    errors = []
    monkeypatch.setattr(h, "handleError", lambda r: errors.append(r))
    monkeypatch.setattr(h, "_open_for", lambda now_ms: (_ for _ in ()).throw(OSError("disk gone")))
    h.handle(record("x"))
    h.close()
    assert len(errors) == 1
