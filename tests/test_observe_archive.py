"""The raw-feed archive (observe mode): the writer (records, hourly rotation, unique names, crash
safety, bounds, guards, compact REST snapshots, meta diffs), the reader (time order across
files), stats / verify and the `apab archive` sub-app. Offline: fake wall clocks, temp dirs."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import textwrap
import time
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace

import pytest
import zstandard
from typer.testing import CliRunner

from apab.config import GeneralSettings, Settings
from apab.models import BookSnapshot, Level
from apab.observe.archive import (
    HOUR_MS,
    ArchiveUnavailable,
    ArchiveWriter,
    archive_directory,
    build_meta,
    iter_records,
    list_files,
    prepare_archive_dir,
    read_index,
    stats,
    verify,
)
from apab.observe.archive_cli import archive_app

H0 = int(datetime(2026, 11, 8, 17, tzinfo=UTC).timestamp() * 1000)  # an hour start (UTC)
DAY_END = int(datetime(2026, 11, 8, 23, 59, 59, 900_000, tzinfo=UTC).timestamp() * 1000)
SRC = str(Path(__file__).resolve().parents[1] / "src")


class Wall:
    """A settable wall clock (epoch ms)."""

    def __init__(self, ms: int) -> None:
        self.ms = ms

    def __call__(self) -> int:
        return self.ms


def writer(root: Path, wall: Wall, **kw) -> ArchiveWriter:
    kw.setdefault("flush_interval_s", 3600.0)
    return ArchiveWriter(root, wall_ms=wall, **kw)


def raw_text(path: Path) -> str:
    dobj = zstandard.ZstdDecompressor().decompressobj()
    return dobj.decompress(path.read_bytes()).decode()


def snap(token: str, bids, asks, *, ts=1, h="h", tick=0.01, min_size=5.0) -> BookSnapshot:
    return BookSnapshot(token, tuple(Level(p, s) for p, s in bids), tuple(Level(p, s) for p, s in asks),
                        exchange_ts_ms=ts, tick_size=tick, min_order_size=min_size, book_hash=h)


def meta(markets: dict | None = None, rels: dict | None = None):
    return build_meta(apab_version="9.9", settings={"observe": {"archive": True}},
                      relationships=rels if rels is not None else {"r1": {"stratum": "top", "members": [["a", "0x1"]]}},
                      markets=markets if markets is not None else {"0x1": {"question": "q1"}},
                      events={"E1": {"title": "e"}}, market_info={"0x1": {"fetched_ms": 1, "record": None}})


# ------------------------------------------------------------------------------------- writer


def test_records_round_trip_and_ws_frames_are_embedded_verbatim(tmp_path):
    wall = Wall(H0 + 1_000)
    w = writer(tmp_path, wall)
    frame = '[{"event_type":"book","asset_id":"a","bids":[{"price":"0.50","size":"10.0"}],  "x": 1.10}]'
    w.meta(meta())
    w.add("open", 3, {"assets": ["a", "b"]})
    w.add("sub", 3, {"assets": ["c"]})
    wall.ms += 5
    w.add("ws", 3, frame)
    w.add("ws", 3, '{"event_type":"price_change"}')
    w.add("ws", 3, "NO NEW ASSETS")  # not JSON: a JSON string
    w.add("ws", 3, '{"a":\n1}')  # a raw newline would split the line: a JSON string too
    w.rest(snap("a", [(0.5, 10.0)], [(0.6, 3.0)], ts=7, h="h7"), None, True)
    w.add("close", 3, {"reason": "closed by the server"})
    w.add("unsub", 3, {"assets": ["c"]})
    assert w.close("test over")

    files = list_files(tmp_path)
    assert [f.rel for f in files] == ["2026/11/08/17.jsonl.zst"]
    text = raw_text(files[0].path)
    assert f'{{"t":{H0 + 1005},"k":"ws","c":3,"d":{frame}}}\n' in text  # verbatim, not re-serialized
    recs = list(iter_records(tmp_path))
    assert [r["k"] for r in recs] == ["meta", "open", "sub", "ws", "ws", "ws", "ws", "rest", "close", "unsub", "end"]
    assert recs[0]["d"]["full"] is True and recs[0]["d"]["why"] == "start"
    assert recs[0]["d"]["universe"] == {"r1": {"stratum": "top", "members": [["a", "0x1"]]}}
    assert recs[0]["d"]["markets"] == {"0x1": {"question": "q1"}} and recs[0]["d"]["apab_version"] == "9.9"
    assert recs[1] == {"t": H0 + 1000, "k": "open", "c": 3, "d": {"assets": ["a", "b"]}}
    assert recs[3]["d"][0]["x"] == 1.10 and recs[5]["d"] == "NO NEW ASSETS" and recs[6]["d"] == '{"a":\n1}'
    assert recs[7]["d"] == {"asset_id": "a", "timestamp": 7, "hash": "h7", "tick_size": 0.01, "min_order_size": 5.0,
                            "bids": [[0.5, 10.0]], "asks": [[0.6, 3.0]]}
    assert recs[-1]["d"] == {"reason": "test over"}
    # raw_frames: the ws payload exactly as received (what MarketFeed parses)
    raw = [r["d"] for r in iter_records(tmp_path, raw_frames=True) if r["k"] == "ws"]
    assert raw == [frame, '{"event_type":"price_change"}', "NO NEW ASSETS", '{"a":\n1}']
    # the index line of the closed file
    entry = read_index(tmp_path)["2026/11/08/17.jsonl.zst"]
    assert entry["records"] == 11 and entry["kinds"]["ws"] == 4 and entry["first_ms"] == H0 + 1000
    assert entry["raw_bytes"] == len(text.encode()) and entry["file_bytes"] == files[0].path.stat().st_size
    assert w.stats()["records"] == 11 and w.stats()["files_closed"] == 1


def test_rotates_at_the_utc_hour_and_each_day_starts_with_a_full_meta(tmp_path):
    wall = Wall(DAY_END)
    w = writer(tmp_path, wall)
    w.meta(meta())
    w.add("ws", 0, '{"n":1}')
    w.meta(meta(markets={"0x1": {"question": "q1"}, "0x2": {"question": "q2"}}))  # a reload adds a market
    wall.ms += 200  # 00:00:00.100 the next day
    w.add("ws", 0, '{"n":2}')
    assert w.close()
    assert [f.rel for f in list_files(tmp_path)] == ["2026/11/08/23.jsonl.zst", "2026/11/09/00.jsonl.zst"]
    recs = list(iter_records(tmp_path))
    assert [(r["k"], r["d"].get("why") if r["k"] == "meta" else None) for r in recs] == [
        ("meta", "start"), ("ws", None), ("meta", "reload"), ("meta", "day"), ("ws", None), ("end", None)]
    assert recs[2]["d"] == {"full": False, "why": "reload", "markets": {"set": {"0x2": {"question": "q2"}},
                                                                        "removed": []}}
    day = recs[3]["d"]  # the new day's first record: everything as of now, so the day replays alone
    assert day["full"] is True and set(day["markets"]) == {"0x1", "0x2"} and day["settings"] and day["events"]
    assert recs[3]["t"] == recs[4]["t"] == DAY_END + 200
    assert len(read_index(tmp_path)) == 2


def test_meta_is_written_in_full_once_then_only_what_changed(tmp_path):
    wall = Wall(H0)
    w = writer(tmp_path, wall)
    w.meta(meta())
    w.meta(meta())  # nothing changed: no record
    w.meta(meta(markets={"0x1": {"question": "q1 edited"}}, rels={"r2": {"stratum": "sample"}}))
    assert w.close()
    metas = [r["d"] for r in iter_records(tmp_path) if r["k"] == "meta"]
    assert len(metas) == 2
    assert metas[1] == {"full": False, "why": "reload",
                        "universe": {"set": {"r2": {"stratum": "sample"}}, "removed": ["r1"]},
                        "markets": {"set": {"0x1": {"question": "q1 edited"}}, "removed": []}}


def test_restarts_within_the_hour_never_touch_a_closed_file_and_files_merge_by_time(tmp_path):
    wall = Wall(H0 + 10_000)
    w1 = writer(tmp_path, wall)
    w1.add("ws", 0, '{"w":1,"i":0}')
    wall.ms += 20_000
    w1.add("ws", 0, '{"w":1,"i":1}')
    assert w1.close()
    first = (tmp_path / "2026/11/08/17.jsonl.zst").read_bytes()
    # a restart in the same hour, and a second writer on the same directory at the same time
    wall2 = Wall(H0 + 15_000)
    w2, w3 = writer(tmp_path, wall2), writer(tmp_path, wall2)
    w2.add("ws", 0, '{"w":2,"i":0}')
    w2.sync()
    w3.add("ws", 0, '{"w":3,"i":0}')
    w3.sync()
    wall2.ms += 30_000
    w2.add("ws", 0, '{"w":2,"i":1}')
    assert w2.close() and w3.close()
    names = sorted(f.rel for f in list_files(tmp_path))
    assert names == ["2026/11/08/17.1.jsonl.zst", "2026/11/08/17.2.jsonl.zst", "2026/11/08/17.jsonl.zst"]
    assert (tmp_path / "2026/11/08/17.jsonl.zst").read_bytes() == first  # never appended to
    order = [(r["d"]["w"], r["d"]["i"]) for r in iter_records(tmp_path) if r["k"] == "ws"]
    assert order == [(1, 0), (2, 0), (3, 0), (1, 1), (2, 1)]  # by time across the three files
    ts = [r["t"] for r in iter_records(tmp_path)]
    assert ts == sorted(ts)
    assert len(read_index(tmp_path)) == 3


CHILD = textwrap.dedent("""
    import os, sys, time
    from apab.observe.archive import ArchiveWriter
    root, t0, chunk, pad = sys.argv[1], int(sys.argv[2]), int(sys.argv[3]), int(sys.argv[4])
    now = [t0]
    w = ArchiveWriter(root, wall_ms=lambda: now[0], flush_interval_s=3600.0, chunk_bytes=chunk)
    for i in range(50):
        now[0] += 1
        w.add("ws", 0, '{"i":%d}' % i)
    assert w.sync()  # flushed: these 50 survive a crash
    for i in range(50, 100):
        now[0] += 1
        w.add("ws", 0, '{"i":%d,"pad":"%s"}' % (i, "x" * pad))
    deadline = time.time() + 10
    while w._q and time.time() < deadline:
        time.sleep(0.01)
    time.sleep(0.2)
    os._exit(0)  # a crash: no close, no end of frame, no index line
""")


@pytest.mark.parametrize(("chunk", "pad", "least", "most"), [(1 << 20, 10, 50, 50), (1, 300_000, 50, 99)])
def test_a_file_abandoned_by_a_crash_stays_readable_up_to_its_last_flush(tmp_path, chunk, pad, least, most):
    env = {**os.environ, "PYTHONPATH": SRC}
    subprocess.run([sys.executable, "-c", CHILD, str(tmp_path), str(H0), str(chunk), str(pad)], check=True,
                   env=env, timeout=120)
    (f,) = list_files(tmp_path)
    assert read_index(tmp_path) == {}
    got = [r["d"]["i"] for r in iter_records(tmp_path)]
    assert least <= len(got) <= most and got == list(range(len(got)))  # a prefix, never a broken record
    v = verify(tmp_path, deep=True)
    assert v["errors"] == [] and v["unfinished"] == [f.rel] and v["records"] == len(got)
    s = stats(tmp_path)
    assert s["unfinished"] == [f.rel] and s["records"] == len(got) and s["kinds"] == {"ws": len(got)}


def wait_until(cond, timeout: float = 5.0) -> None:
    deadline = time.monotonic() + timeout
    while not cond():
        assert time.monotonic() < deadline, "timed out"
        time.sleep(0.01)


def test_small_records_reach_the_drive_only_at_the_periodic_flush(tmp_path):
    mono = [100.0]
    w = writer(tmp_path, Wall(H0), flush_interval_s=5.0, clock=lambda: mono[0])
    for i in range(100):
        w.add("ws", 0, json.dumps({"i": i}))
    path = tmp_path / "2026/11/08/17.jsonl.zst"
    wait_until(lambda: path.exists() and w.stats()["records"] == 100)
    time.sleep(0.6)  # the writer wakes up a few times: still no small write
    assert path.stat().st_size == 0
    mono[0] += 5.0  # ~5 s later: flushed without close or sync, readable as it is
    wait_until(lambda: path.stat().st_size > 0)
    assert [r["d"]["i"] for r in iter_records(tmp_path)] == list(range(100))
    assert verify(tmp_path)["unfinished"] == ["2026/11/08/17.jsonl.zst"]
    assert w.close()


def test_a_wall_clock_going_back_keeps_each_file_in_receive_order(tmp_path):
    wall = Wall(H0 + 5_000)
    w = writer(tmp_path, wall)
    w.add("ws", 0, '{"i":0}')
    wall.ms -= 2_000  # e.g. an NTP step back
    w.add("ws", 0, '{"i":1}')
    wall.ms += 3_000
    w.add("ws", 0, '{"i":2}')
    assert w.close()
    recs = [r for r in iter_records(tmp_path) if r["k"] == "ws"]
    assert [(r["d"]["i"], r["t"]) for r in recs] == [(0, H0 + 5_000), (1, H0 + 5_000), (2, H0 + 6_000)]
    assert w.stats()["clock_clamped"] == 1 and verify(tmp_path, deep=True)["errors"] == []


def test_past_the_queue_bound_ws_records_are_dropped_counted_and_marked(tmp_path):
    wall = Wall(H0)
    w = writer(tmp_path, wall, queue_limit_bytes=1000, start=False)  # the writer thread is not running yet
    frame = '{"pad":"' + "x" * 290 + '"}'
    for _ in range(10):
        wall.ms += 1
        w.add("ws", 0, frame)
    assert w.dropped == 6 and w.dropped_bytes == 6 * len(frame) and w.dropping_since_ms == H0 + 5
    w.add("open", 1, {"assets": ["a"]})  # needed to replay: never dropped
    assert w.dropped == 6
    w.start()
    assert w.sync()
    wall.ms += 1
    w.add("ws", 0, '{"after":1}')  # accepted again: the hole is marked first
    assert w.close()
    recs = list(iter_records(tmp_path))
    assert [r["k"] for r in recs] == ["ws"] * 4 + ["drop", "open", "ws", "end"]  # the hole, where it was
    assert recs[4]["d"] == {"records": 6, "bytes": 6 * len(frame), "first_ms": H0 + 5, "last_ms": H0 + 10}
    assert read_index(tmp_path)["2026/11/08/17.jsonl.zst"]["dropped"] == 6
    assert stats(tmp_path)["dropped"] == 6


def test_the_size_guard_stops_archiving_and_finishes_the_file(tmp_path, caplog):
    (tmp_path / "2026/11/08").mkdir(parents=True)
    (tmp_path / "2026/11/08/16.jsonl.zst").write_bytes(b"\0" * 5000)  # an earlier session's file
    wall = Wall(H0)
    w = writer(tmp_path, wall, max_bytes=5100, check_interval_s=0.0)
    for i in range(400):
        w.add("ws", 0, json.dumps({"i": i, "v": os.urandom(8).hex()}))
    w.sync()
    assert w._done.wait(5)
    assert w.stop_reason is not None and "observe.archive_max_gb" in w.stop_reason and not w.active
    assert "ARCHIVE STOPPED" in caplog.text
    w.add("ws", 0, '{"late":1}')  # ignored, never raises
    assert w.close()
    f = tmp_path / "2026/11/08/17.jsonl.zst"
    recs = [r for r in iter_records(tmp_path) if r["t"] >= H0]
    assert recs[-1]["k"] == "end" and "archive_max_gb" in recs[-1]["d"]["reason"]
    assert "2026/11/08/17.jsonl.zst" in read_index(tmp_path) and f.exists()
    assert not any(r["d"] == {"late": 1} for r in recs if r["k"] == "ws")


def test_the_free_space_guard_stops_archiving_before_writing_anything(tmp_path):
    wall = Wall(H0)
    w = writer(tmp_path, wall, min_free_bytes=5e9, disk_usage=lambda p: SimpleNamespace(free=4e9))
    assert w._done.wait(5)
    assert "observe.archive_min_free_gb" in w.stop_reason and w.stopped_ms == H0
    w.add("ws", 0, '{"x":1}')
    assert w.close() and list_files(tmp_path) == []


def test_a_write_error_stops_archiving_without_raising(tmp_path, caplog):
    blocker = tmp_path / "not-a-dir"
    blocker.write_text("x")
    w = writer(blocker, Wall(H0))
    w.add("ws", 0, '{"x":1}')
    assert w._done.wait(5)
    assert w.stop_reason.startswith("write error") and not w.active
    w.add("ws", 0, '{"x":2}')
    assert w.close() and "ARCHIVE STOPPED" in caplog.text


def test_rest_snapshots_are_compact_only_when_exact_and_synced_earlier_the_same_day(tmp_path):
    wall = Wall(DAY_END - 10_000)
    w = writer(tmp_path, wall)
    a1 = snap("a", [(0.4, 10.0)], [(0.6, 5.0)], ts=1, h="h1")
    a2 = snap("a", [(0.4, 10.0)], [(0.6, 5.0)], ts=2, h="h2")  # same book, newer timestamp
    a3 = snap("a", [(0.4, 11.0)], [(0.6, 5.0)], ts=3, h="h3")
    b1 = snap("b", [(0.1, 1.0)], [], ts=1, h="b1")
    c_old, c_held = snap("c", [(0.2, 1.0)], [], ts=1, h="c1"), snap("c", [(0.2, 2.0)], [], ts=2, h="c2")
    w.rest(a1, None, True)  # first of the day: full
    w.rest(b1, None, True)
    w.rest(c_old, c_held, False)  # first of the day, older than the book held (not applied): full, "c" not synced
    wall.ms += 1
    w.rest(a2, a1, False)  # unchanged: compact
    w.rest(b1, b1, False)
    w.rest(c_held, c_held, False)  # unchanged, but "c" was never synced today: full (now synced)
    wall.ms += 1
    w.rest(a3, a2, True)  # changed: full
    wall.ms += 1
    w.rest(a1, a3, False)  # older than the book held (not applied): full; the book held is unchanged
    w.rest(c_held, c_held, False)  # "c" synced since: compact
    wall.ms += 1
    w.rest(a3, a3, False)  # so "a" is still synced: compact
    wall.ms += 1
    w.rest(snap("a", [(0.4, 11.0)], [(0.6, 5.0)], ts=4, h="h4", tick=0.001, min_size=1.0), a3, False)  # levels as
    # held: compact, with the snapshot's own tick size and minimum order size (the book held keeps its own)
    wall.ms += 1
    w.rest(snap("a", [(0.4, 11.0)], [(0.6, 5.000001)], ts=5, h="h5"), a3, True)  # any level differs: full
    wall.ms = DAY_END + 200  # the next UTC day: full again
    w.rest(a3, a3, False)
    assert w.close()
    rests = [r["d"] for r in iter_records(tmp_path) if r["k"] == "rest"]
    kinds = [("same", d["same"]) if "same" in d else ("full", d["asset_id"], d["timestamp"]) for d in rests]
    assert kinds == [("full", "a", 1), ("full", "b", 1), ("full", "c", 1),
                     ("full", "c", 2), ("same", [["a", 2, "h2", 0.01, 5.0], ["b", 1, "b1", 0.01, 5.0]]),
                     ("full", "a", 3),
                     ("full", "a", 1), ("same", [["c", 2, "c2", 0.01, 5.0]]),
                     ("same", [["a", 3, "h3", 0.01, 5.0]]),
                     ("same", [["a", 4, "h4", 0.001, 1.0]]),
                     ("full", "a", 5), ("full", "a", 3)]
    st = w.stats()
    assert st["rest_same"] == 5 and st["rest_full"] == 8 and st["rest_not_applied"] == 2


def test_a_drop_forgets_which_books_are_synced(tmp_path):
    wall = Wall(H0)
    w = writer(tmp_path, wall, queue_limit_bytes=200, start=False)
    a1 = snap("a", [(0.4, 10.0)], [(0.6, 5.0)])
    w.rest(a1, None, True)
    for _ in range(5):
        w.add("ws", 0, '{"pad":"' + "x" * 100 + '"}')  # some dropped
    assert w.dropped
    w.start()
    w.sync()
    w.rest(a1, a1, False)  # after the hole: written in full
    assert w.close()
    rests = [r["d"] for r in iter_records(tmp_path) if r["k"] == "rest"]
    assert [("same" in d) for d in rests] == [False, False]


def test_iter_records_honours_the_time_window(tmp_path):
    wall = Wall(H0 + 1000)
    w = writer(tmp_path, wall)
    for i in range(4):
        w.add("ws", 0, json.dumps({"i": i}))
        wall.ms += HOUR_MS // 2
    assert w.close()
    got = [r["d"]["i"] for r in iter_records(tmp_path, H0 + 1000 + HOUR_MS // 2, H0 + 1000 + 3 * HOUR_MS // 2)
           if r["k"] == "ws"]
    assert got == [1, 2]
    assert [f.rel for f in list_files(tmp_path)] == ["2026/11/08/17.jsonl.zst", "2026/11/08/18.jsonl.zst"]


# ------------------------------------------------------------------------------------- tools


def two_sessions(root: Path) -> None:
    wall = Wall(H0 + 1000)
    w = writer(root, wall)
    w.meta(meta())
    for i in range(30):
        wall.ms += 100
        w.add("ws", i % 2, json.dumps({"event_type": "price_change", "i": i, "p": "0.5"}))
    assert w.close("stopped")
    wall = Wall(H0 + HOUR_MS + 600_000)  # a restart 10 min into the next hour
    w = writer(root, wall)
    w.meta(meta())
    w.add("ws", 0, '{"event_type":"book"}')
    assert w.close("duration")


def test_stats_reports_coverage_kinds_sizes_and_gaps(tmp_path):
    two_sessions(tmp_path)
    s = stats(tmp_path)
    assert s["files"] == 2 and s["hours"] == 2 and s["days"] == {"2026-11-08": 2}
    assert s["kinds"] == {"end": 2, "meta": 2, "ws": 31} and s["records"] == 35
    assert s["file_bytes"] == sum(f.path.stat().st_size for f in list_files(tmp_path))
    assert s["raw_bytes"] == sum(len(raw_text(f.path).encode()) for f in list_files(tmp_path))
    assert s["ratio"] == pytest.approx(s["raw_bytes"] / s["file_bytes"])
    (gap,) = s["gaps"]
    assert gap["to_ms"] == H0 + HOUR_MS + 600_000 and gap["seconds"] > 3000
    assert s["dropped"] == 0 and s["unfinished"] == [] and s["missing"] == []
    # an index line that does not match the file: the file is read instead
    (tmp_path / "index.jsonl").write_text("garbage\n", encoding="utf-8")
    assert stats(tmp_path)["kinds"] == s["kinds"]


def test_verify_finds_damage_and_deep_finds_bad_records(tmp_path):
    two_sessions(tmp_path)
    assert verify(tmp_path)["errors"] == [] and verify(tmp_path, deep=True)["ok"] == 2
    files = list_files(tmp_path)
    # damage in the middle of a finished file
    data = bytearray(files[0].path.read_bytes())
    data[len(data) // 2] ^= 0xFF
    files[0].path.write_bytes(bytes(data))
    v = verify(tmp_path)
    assert [e["path"] for e in v["errors"]] == [files[0].rel]
    # an indexed file that is gone
    files[1].path.unlink()
    assert {"path": files[1].rel, "error": "indexed but missing"} in verify(tmp_path)["errors"]
    # deep: a malformed record and time going back, in a hand-made file
    bad = tmp_path / "2026/11/08/19.jsonl.zst"
    lines = [f'{{"t":{H0 + 2 * HOUR_MS + 5},"k":"ws","c":0,"d":{{"a":1}}}}',
             f'{{"t":{H0 + 2 * HOUR_MS + 9},"k":"ws","c":0,"d":{{bad json}}}}',
             f'{{"t":{H0 + 2 * HOUR_MS + 1},"k":"ws","c":0,"d":{{"a":2}}}}']
    bad.write_bytes(zstandard.ZstdCompressor().compress(("\n".join(lines) + "\n").encode()))
    shallow = {e["path"]: e["error"] for e in verify(tmp_path)["errors"]}
    assert "2026/11/08/19.jsonl.zst" not in shallow  # the cheap check reads only each line's start
    deep = {e["path"]: e["error"] for e in verify(tmp_path, deep=True)["errors"]}
    assert "1 malformed record(s)" in deep["2026/11/08/19.jsonl.zst"]
    assert "time goes back 1 time(s)" in deep["2026/11/08/19.jsonl.zst"]
    assert [r["d"]["a"] for r in iter_records(tmp_path, H0 + 2 * HOUR_MS)] == [1, 2]  # the bad line is skipped


def test_prepare_archive_dir_creates_it_or_refuses_with_a_clear_message(tmp_path):
    assert prepare_archive_dir(tmp_path / "a" / "b") == tmp_path / "a" / "b"
    assert (tmp_path / "a" / "b").is_dir() and list((tmp_path / "a" / "b").iterdir()) == []
    blocker = tmp_path / "file"
    blocker.write_text("x")
    with pytest.raises(ArchiveUnavailable) as exc:
        prepare_archive_dir(blocker / "archive")
    msg = str(exc.value)
    assert str(blocker / "archive") in msg and "observe.archive_dir" in msg and "observe.archive = false" in msg


@pytest.mark.skipif(os.path.ismount("/mnt/z"), reason="needs /mnt/z NOT to be a mount point")
def test_an_unmounted_wsl_drive_is_refused_before_anything_is_created():
    with pytest.raises(ArchiveUnavailable, match=r"/mnt/z .* is not mounted"):
        prepare_archive_dir("/mnt/z/apab-archive-test")
    assert not Path("/mnt/z/apab-archive-test").exists()


def test_archive_directory_defaults_to_the_data_dir(tmp_path):
    s = Settings(general=GeneralSettings(data_dir=str(tmp_path / "data")))
    assert archive_directory(s) == tmp_path / "data" / "archive"
    s.observe.archive_dir = str(tmp_path / "elsewhere")
    assert archive_directory(s) == tmp_path / "elsewhere"


# ------------------------------------------------------------------------------------- `apab archive`


def cli_obj(tmp_path: Path) -> SimpleNamespace:
    settings = Settings(general=GeneralSettings(data_dir=str(tmp_path / "data")))
    return SimpleNamespace(settings=lambda: settings)


def test_archive_stats_and_verify_commands(tmp_path):
    root = tmp_path / "data" / "archive"
    two_sessions(root)
    runner = CliRunner()
    res = runner.invoke(archive_app, ["stats"], obj=cli_obj(tmp_path))
    assert res.exit_code == 0, res.output
    assert f"archive: {root}" in res.output and "files: 2" in res.output
    assert "records: 35 (ws 31, meta 2, end 2)" in res.output and "compression" in res.output
    assert "gaps between files: 1" in res.output and "dropped: none" in res.output
    res = runner.invoke(archive_app, ["verify", "--deep"], obj=cli_obj(tmp_path))
    assert res.exit_code == 0, res.output
    assert "2 file(s): 2 ok, 0 unfinished, 0 error(s); 35 records" in res.output
    # damage: exit code 1 and the file named
    f = list_files(root)[1]
    data = bytearray(f.path.read_bytes())
    data[len(data) // 2] ^= 0xFF
    f.path.write_bytes(bytes(data))
    res = runner.invoke(archive_app, ["verify"], obj=cli_obj(tmp_path))
    assert res.exit_code == 1 and f.rel in res.output and "1 error(s)" in res.output
    # --dir reads another copy; an empty one is not an error
    res = runner.invoke(archive_app, ["stats", "--dir", str(tmp_path / "none")], obj=cli_obj(tmp_path))
    assert res.exit_code == 0 and "no archive files yet" in res.output


def test_archive_commands_load_the_settings_when_run_on_their_own(tmp_path, monkeypatch):
    data = tmp_path / "d"
    cfg = tmp_path / "config.toml"
    cfg.write_text(f'[general]\ndata_dir = "{data}"\n\n[observe]\narchive_dir = "{tmp_path / "arch"}"\n',
                   encoding="utf-8")
    two_sessions(tmp_path / "arch")
    monkeypatch.setenv("APAB_CONFIG", str(cfg))
    res = CliRunner().invoke(archive_app, ["verify"])
    assert res.exit_code == 0, res.output
    assert f"archive: {tmp_path / 'arch'}" in res.output and "2 ok" in res.output
    assert json.loads((tmp_path / "arch" / "index.jsonl").read_text().splitlines()[0])["records"] == 32


# ------------------------------------------------------------------------------------- scope (observe.archive_scope)


def test_the_panel_scope_archives_only_its_tokens_and_says_what_it_covers(tmp_path):
    wall = Wall(H0 + 1_000)
    w = writer(tmp_path, wall)
    w.set_scope({"a", "b"})
    w.add("open", 1, {"assets": ["a", "b", "x", "y"]})  # written whole: what was subscribed
    w.add("ws", 1, '{"event_type":"book","asset_id":"x","bids":[],"asks":[]}')  # outside: left out
    w.add("ws", 1, '{"event_type":"book","asset_id":"a","bids":[],"asks":[]}')
    w.add("ws", 1, '{"event_type":"price_change","price_changes":[{"asset_id":"a"},{"asset_id":"x"}]}')  # whole
    w.add("ws", 1, '[{"event_type":"book","asset_id":"x"},{"event_type":"book","asset_id":"b"},{"k":1}]')  # cut
    w.add("ws", 1, '{"event_type":"market_resolved","assets_ids":["x","y"]}')  # names no asset_id: kept
    w.rest(snap("x", [(0.5, 1.0)], []), None, True)  # outside
    w.rest(snap("b", [(0.5, 1.0)], []), None, True)
    wall.ms += 10
    w.set_scope({"b", "c"})  # a reload changed the panel
    w.set_scope({"b", "c"})  # unchanged: nothing written
    w.add("ws", 1, '{"event_type":"book","asset_id":"a"}')  # left the scope
    w.add("ws", 1, '{"event_type":"book","asset_id":"c"}')
    wall.ms = H0 + HOUR_MS + 5  # the next file says what it covers
    w.add("ws", 1, '{"event_type":"book","asset_id":"c"}')
    assert w.close()
    recs = list(iter_records(tmp_path))
    kinds = [r["k"] for r in recs]
    assert kinds == ["scope", "open", "ws", "ws", "ws", "ws", "rest", "scope", "ws", "scope", "ws", "end"]
    first = recs[0]["d"]
    assert first == {"scope": "panel", "full": True, "why": "file", "count": 2, "tokens": ["a", "b"]}
    assert recs[4]["d"] == [{"event_type": "book", "asset_id": "b"}, {"k": 1}]
    assert recs[6]["d"]["asset_id"] == "b"
    assert recs[7]["d"] == {"scope": "panel", "added": ["c"], "removed": ["a"], "count": 2}
    assert recs[8]["d"]["asset_id"] == "c"
    assert recs[9]["d"]["why"] == "file" and recs[9]["d"]["tokens"] == ["b", "c"]
    st = w.stats()
    assert (st["scope"], st["scope_tokens"], st["out_of_scope"], st["cut_frames"]) == ("panel", 2, 3, 1)
    state = json.loads((tmp_path / "scope.json").read_text())
    assert state["scope"] == "panel" and state["tokens"] == 2 and state["changes"] == 2
    assert verify(tmp_path)["ok"]  # the readers know the new kind


def test_an_empty_panel_archives_no_frame_and_scope_all_archives_everything(tmp_path):
    wall = Wall(H0 + 1_000)
    w = writer(tmp_path / "empty", wall)
    w.set_scope(set())
    w.add("ws", 1, '{"event_type":"book","asset_id":"a"}')
    assert w.close()
    assert list(iter_records(tmp_path / "empty")) == [] and w.stats()["out_of_scope"] == 1  # no file at all
    w = writer(tmp_path / "all", wall)
    w.set_scope(None, "all")
    w.add("ws", 1, '{"event_type":"book","asset_id":"a"}')
    assert w.close()
    assert [r["k"] for r in iter_records(tmp_path / "all")] == ["ws", "end"]
    assert w.stats()["scope"] == "all" and w.stats()["scope_tokens"] is None
