"""A worker killed before its archive file holds one readable record. The coordinator
seals the file with ``first_ms`` / ``last_ms`` None in the index; every reader of an index entry's
times must take that: ``archive status`` (stats), verify, the ship status (write rate), ship, prune,
the guard's pruned range (the ``archive_pruned`` gap), and the replay's reader."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path

import pytest
import zstandard as zstd

from apab.observe.archive import ArchiveWriter, iter_records, read_index, seal_unclosed, stats, verify
from apab.observe.archive_guard import Budget, GuardFile, decide
from apab.observe.archive_ship import prune, ship, status

H0 = int(datetime(2026, 11, 8, 17, tzinfo=UTC).timestamp() * 1000)
DAY_MS = 86_400_000
GB = 10**9
REL = "2026/11/08/17.w1.jsonl.zst"


def archive_with_a_recordless_file(root: Path, content: bytes) -> dict:
    wall = [H0 + 1000]
    w0 = ArchiveWriter(root, wall_ms=lambda: wall[0], flush_interval_s=0.0, worker=0)
    for i in range(5):
        wall[0] += 10
        w0.add("ws", 0, json.dumps({"event_type": "price_change", "i": i}))
    assert w0.close()
    p = root / REL  # worker 1, killed before its first flush: nothing readable in its file
    p.write_bytes(content)
    (entry,) = seal_unclosed(root, now_ms=H0 + 60_000)
    assert entry["path"] == REL and entry["first_ms"] is None and entry["last_ms"] is None and entry["records"] == 0
    return entry


def header_only() -> bytes:
    frame = zstd.ZstdCompressor(write_checksum=True).compress(b'{"t":1,"k":"ws","d":{}}\n' * 50)
    return frame[:6]  # the frame header, not one block


@pytest.fixture(params=["empty", "header"])
def root(request, tmp_path) -> Path:
    archive_with_a_recordless_file(tmp_path, b"" if request.param == "empty" else header_only())
    return tmp_path


def test_archive_status_and_verify_take_it(root):
    s = stats(root)
    assert s["files"] == 2 and s["unfinished"] == [REL] and s["first_ms"] == H0 + 1010 and s["last_ms"] == H0 + 1050
    v = verify(root, deep=True)
    assert v["errors"] == [] and v["unfinished"] == [REL]


def test_the_ship_status_write_rate_takes_it(root):
    s = status(root, max_bytes=None, min_free_bytes=None, keep_days=3, now_ms=H0 + 7_200_000)
    assert s["unclosed"] == [] and s["files"] == 2


def test_ship_and_prune_take_it(root, tmp_path_factory):
    dest = tmp_path_factory.mktemp("share")
    r = ship(root, str(dest), allow_same_drive=True)
    assert sorted(x["file"] for x in r.shipped) == sorted(["2026/11/08/17.w0.jsonl.zst", REL])
    pr = prune(root, 1.0, now_ms=H0 + 10 * DAY_MS)
    gone = {d["path"]: d for d in pr.deleted}
    assert set(gone) == {"2026/11/08/17.w0.jsonl.zst", REL} and gone[REL]["first_ms"] is None
    assert read_index(root)[REL].get("pruned_ms") is not None


def test_the_guards_pruned_range_takes_it():
    files = [GuardFile(REL, H0, 0, True, None, None),
             GuardFile("2026/11/08/17.w0.jsonl.zst", H0, 10 * GB, True, H0 + 1010, H0 + 1050)]
    acts = decide(now_ms=H0 + 10 * DAY_MS, free_bytes=100 * GB, archive_bytes=10 * GB, files=files,
                  budget=Budget(max_bytes=100 * GB, min_free_bytes=5 * GB, keep_days=3, resume_margin_bytes=0),
                  paused=False)
    (a,) = [a for a in acts if REL in a.files]
    assert a.first_ms == H0 + 1010 and a.last_ms == H0 + 1050  # the gap covers what was recorded, not a None
    only = decide(now_ms=H0 + 10 * DAY_MS, free_bytes=100 * GB, archive_bytes=0, files=files[:1],
                  budget=Budget(max_bytes=100 * GB, min_free_bytes=5 * GB, keep_days=3, resume_margin_bytes=0),
                  paused=False)
    assert only and only[0].first_ms == H0 and only[0].last_ms == H0 + 3_600_000 - 1  # its hour, never None


def test_the_replay_reader_takes_it(root):
    recs = list(iter_records(root))
    assert [r["d"]["i"] for r in recs if r["k"] == "ws"] == list(range(5)) and all(r["w"] == 0 for r in recs
                                                                                    if r["k"] == "ws")
