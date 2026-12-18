"""Raw-feed archive integrity, shipping, pruning and status: SHA-256 on close (and lazily for old
index lines), crash leftovers sealed, ship to a directory (interrupted, wrong hash, unreachable,
idempotent), rsync over SSH with a fake runner, prune honouring receipts and keep-days, the status
JSON and the CLI. Offline: temp dirs, fake clocks, no rsync / ssh needed."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import textwrap
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace

import pytest
from typer.testing import CliRunner

from apab.config import GeneralSettings, ObserveSettings, Settings
from apab.observe.archive import (
    DAY_MS,
    GB,
    HOUR_MS,
    INDEX_NAME,
    ArchiveWriter,
    append_line,
    closed_files,
    entry_sha256,
    file_in_use,
    file_sha256,
    iter_records,
    list_files,
    read_index,
    seal_unclosed,
    stats,
    verify,
)
from apab.observe.archive_cli import archive_app
from apab.observe.archive_ship import (
    EXIT_UNREACHABLE,
    LAST_SHIP_NAME,
    MANIFEST_NAME,
    RECEIPTS_NAME,
    ShipError,
    is_remote,
    parse_bwlimit,
    prune,
    read_receipts,
    remote_hash_command,
    rsync_command,
    ship,
    status,
    windows_name_problem,
)

H0 = int(datetime(2026, 11, 8, 17, tzinfo=UTC).timestamp() * 1000)
SRC = str(Path(__file__).resolve().parents[1] / "src")


class Wall:
    def __init__(self, ms: int) -> None:
        self.ms = ms

    def __call__(self) -> int:
        return self.ms


def make_archive(root: Path, hours: int = 3, start: int = H0, n: int = 20) -> list[str]:
    """``hours`` closed hourly files (one session), returns their relative paths."""
    wall = Wall(start + 1_000)
    w = ArchiveWriter(root, wall_ms=wall, flush_interval_s=3600.0)
    for h in range(hours):
        wall.ms = start + h * HOUR_MS + 1_000
        for i in range(n):
            wall.ms += 10
            w.add("ws", 0, json.dumps({"h": h, "i": i, "pad": os.urandom(16).hex()}))
    assert w.close()
    return [f.rel for f in list_files(root)]


def ship_dir(root: Path, dest: Path, **kw):
    kw.setdefault("allow_same_drive", True)  # tmp dirs share one drive
    return ship(root, str(dest), **kw)


# ------------------------------------------------------------------------------------- integrity


def test_a_closed_file_gets_its_sha256_and_size_in_the_index(tmp_path):
    rels = make_archive(tmp_path, hours=2)
    index = read_index(tmp_path)
    for rel in rels:
        sha, size = file_sha256(tmp_path / rel)
        assert index[rel]["sha256"] == sha and index[rel]["size"] == size == index[rel]["file_bytes"]
    assert verify(tmp_path)["errors"] == []


def test_old_index_lines_without_a_hash_stay_valid_and_get_it_lazily(tmp_path):
    rels = make_archive(tmp_path, hours=2)
    idx = tmp_path / INDEX_NAME
    old = [json.loads(x) for x in idx.read_text().splitlines()]
    for e in old:
        del e["sha256"], e["size"]
    idx.write_text("".join(json.dumps(e) + "\n" for e in old))  # the format before hashing
    assert verify(tmp_path)["errors"] == [] and stats(tmp_path)["unindexed"] == []
    e = read_index(tmp_path)[rels[0]]
    assert "sha256" not in e
    sha = entry_sha256(tmp_path, e)
    assert sha == file_sha256(tmp_path / rels[0])[0]
    assert read_index(tmp_path)[rels[0]]["sha256"] == sha  # appended: computed once
    # a file whose size differs from its index line is not trusted
    (tmp_path / rels[1]).write_bytes(b"x")
    assert entry_sha256(tmp_path, read_index(tmp_path)[rels[1]]) is None


def test_an_index_line_cut_by_a_crash_does_not_swallow_the_next_one(tmp_path):
    idx = tmp_path / INDEX_NAME
    idx.write_text('{"path": "a", "records": 1}\n{"path": "b", "rec')  # killed mid-line
    append_line(idx, json.dumps({"path": "c", "records": 3}))
    assert set(read_index(tmp_path)) == {"a", "c"}


CHILD = textwrap.dedent("""
    import json, os, sys, time
    from apab.observe.archive import ArchiveWriter
    root, t0 = sys.argv[1], int(sys.argv[2])
    w = ArchiveWriter(root, wall_ms=lambda: t0 + 1000, flush_interval_s=3600.0)
    for i in range(30):
        w.add("ws", 0, json.dumps({"i": i}))
    assert w.sync()
    os._exit(0)  # a crash: no end of frame, no index line
""")


def test_a_file_left_by_a_crash_is_sealed_then_shipped_and_stays_readable(tmp_path):
    root, dest = tmp_path / "arch", tmp_path / "dest"
    dest.mkdir()
    subprocess.run([sys.executable, "-c", CHILD, str(root), str(H0)], check=True, timeout=120,
                   env={**os.environ, "PYTHONPATH": SRC})
    (f,) = list_files(root)
    assert read_index(root) == {} and not file_in_use(f.path)  # the dead writer's lock is gone
    (e,) = seal_unclosed(root, now_ms=H0 + DAY_MS)
    assert e["sealed"] is True and e["complete"] is False and e["records"] == 30
    assert e["sha256"] == file_sha256(f.path)[0]
    assert seal_unclosed(root) == []  # once
    v = verify(root)
    assert v["errors"] == [] and v["unfinished"] == [f.rel]
    assert stats(root)["unfinished"] == [f.rel]
    res = ship_dir(root, dest)
    assert [r["file"] for r in res.shipped] == [f.rel] and res.exit_code == 0
    assert [r["d"]["i"] for r in iter_records(dest)] == list(range(30))


def test_a_crash_between_closing_a_file_and_its_index_line_is_sealed_complete(tmp_path):
    rels = make_archive(tmp_path, hours=2)
    idx = tmp_path / INDEX_NAME
    idx.write_text(idx.read_text().splitlines()[0] + "\n")  # the second file's line never made it
    (e,) = seal_unclosed(tmp_path)
    assert e["path"] == rels[1] and e["complete"] is True and e["sealed"] is True
    assert e["records"] == 21  # 20 ws + end
    assert verify(tmp_path, deep=True)["errors"] == []


def test_the_file_being_written_is_never_sealed_shipped_or_pruned(tmp_path):
    root, dest = tmp_path / "arch", tmp_path / "dest"
    dest.mkdir()
    make_archive(root, hours=1, start=H0 - 10 * DAY_MS)
    wall = Wall(H0 + 1_000)
    w = ArchiveWriter(root, wall_ms=wall, flush_interval_s=3600.0)
    w.add("ws", 0, '{"x":1}')
    assert w.sync()
    current = w.current_file
    assert current is not None and file_in_use(root / current)
    assert seal_unclosed(root) == []
    res = ship_dir(root, dest)
    assert current not in [r["file"] for r in res.shipped] and len(res.shipped) == 1
    assert prune(root, 0, now_ms=H0 + 100 * DAY_MS, force_unshipped=True).deleted[0]["path"] != current
    assert (root / current).exists()
    assert w.close()


# ------------------------------------------------------------------------------------- ship to a directory


def test_ship_to_a_directory_verifies_writes_receipts_and_a_manifest_and_is_idempotent(tmp_path):
    root, dest = tmp_path / "arch", tmp_path / "share"
    dest.mkdir()
    rels = make_archive(root, hours=3)
    res = ship_dir(root, dest, now_ms=lambda: H0 + DAY_MS)
    assert res.exit_code == 0 and res.result == "ok" and [r["file"] for r in res.shipped] == rels
    receipts = read_receipts(root)
    for rel in rels:
        (r,) = receipts[rel]
        assert r["sha256"] == file_sha256(dest / rel)[0] == read_index(root)[rel]["sha256"]
        assert r["verify"] == "readback" and r["dest"] == str(dest) and r["shipped_ms"] == H0 + DAY_MS
        assert r["size"] == (root / rel).stat().st_size
    manifest = (dest / MANIFEST_NAME).read_text().splitlines()
    assert manifest == [f"{read_index(root)[rel]['sha256']}  {rel}" for rel in rels]  # sha256sum format
    assert set(read_index(dest)) == set(rels) and verify(dest, deep=True)["errors"] == []
    assert json.loads((root / LAST_SHIP_NAME).read_text())["result"] == "ok"
    if shutil.which("sha256sum"):
        check = subprocess.run(["sha256sum", "-c", MANIFEST_NAME], cwd=dest, capture_output=True, text=True)
        assert check.returncode == 0, check.stdout + check.stderr
    again = ship_dir(root, dest)
    assert again.shipped == [] and again.already == rels and again.exit_code == 0
    assert sum(len(v) for v in read_receipts(root).values()) == 3


def test_an_interrupted_copy_leaves_a_part_file_that_the_next_run_overwrites(tmp_path):
    root, dest = tmp_path / "arch", tmp_path / "share"
    rels = make_archive(root, hours=1)
    part = dest / (rels[0] + ".part")
    part.parent.mkdir(parents=True)
    part.write_bytes(b"half a file")
    res = ship_dir(root, dest)
    assert [r["file"] for r in res.shipped] == rels and not part.exists()
    assert file_sha256(dest / rels[0])[0] == read_index(root)[rels[0]]["sha256"]


def test_a_destination_file_with_a_wrong_hash_is_kept_aside_and_copied_again(tmp_path):
    root, dest = tmp_path / "arch", tmp_path / "share"
    rels = make_archive(root, hours=2)
    bad = dest / rels[0]
    bad.parent.mkdir(parents=True)
    bad.write_bytes(b"not the archive file")
    shutil.copyfile(root / rels[1], dest / rels[1])  # a good copy from a run that died before its receipt
    res = ship_dir(root, dest, now_ms=lambda: 1234)
    assert res.exit_code == 0 and [r["file"] for r in res.shipped] == rels
    aside = bad.with_name(bad.name + ".bad-1234")
    assert aside.read_bytes() == b"not the archive file" and res.set_aside == [str(aside)]
    assert file_sha256(dest / rels[0])[0] == read_index(root)[rels[0]]["sha256"]
    assert read_receipts(root)[rels[1]][0].get("existing") is True


def test_an_unreachable_destination_is_exit_code_3_and_deletes_nothing(tmp_path):
    root = tmp_path / "arch"
    rels = make_archive(root, hours=2)
    res = ship(root, str(tmp_path / "Volumes" / "apab"))  # the share is not mounted
    assert res.exit_code == EXIT_UNREACHABLE == 3 and res.unreachable and res.pending == 2 and res.shipped == []
    assert [f.rel for f in list_files(root)] == rels and read_receipts(root) == {}
    assert json.loads((root / LAST_SHIP_NAME).read_text())["result"] == "unreachable"
    assert prune(root, 0, now_ms=H0 + 100 * DAY_MS).deleted == []


def test_the_share_disappearing_mid_copy_is_unreachable_not_a_failure(tmp_path):
    root, dest = tmp_path / "arch", tmp_path / "share"
    dest.mkdir()
    make_archive(root, hours=2, n=200)
    calls = []

    def vanish(seconds: float) -> None:
        calls.append(seconds)
        if dest.exists():
            shutil.rmtree(dest)  # the other machine went to sleep

    res = ship_dir(root, dest, bwlimit=4096, sleep=vanish, clock=lambda: 0.0)
    assert calls and res.exit_code == 3 and res.shipped == [] and res.pending == 2 and res.failed == []
    assert len(list_files(root)) == 2


def test_a_destination_on_the_archive_drive_is_refused(tmp_path):
    root, dest = tmp_path / "arch", tmp_path / "mnt" / "pc"
    make_archive(root, hours=1)
    dest.mkdir(parents=True)  # an empty mount point: the share is not mounted
    with pytest.raises(ShipError, match="same drive"):
        ship(root, str(dest))
    assert not any(dest.iterdir())


def test_a_local_file_that_no_longer_matches_its_hash_is_not_shipped(tmp_path):
    root, dest = tmp_path / "arch", tmp_path / "share"
    dest.mkdir()
    rels = make_archive(root, hours=1)
    p = root / rels[0]
    data = bytearray(p.read_bytes())
    data[len(data) // 2] ^= 0xFF  # same size, different content
    p.write_bytes(bytes(data))
    res = ship_dir(root, dest)
    assert res.exit_code == 1 and res.shipped == [] and "index hash" in res.failed[0]["error"]
    assert not (dest / rels[0]).exists() and not (dest / (rels[0] + ".part")).exists()


def test_the_bandwidth_limit_paces_the_copy(tmp_path):
    root, dest = tmp_path / "arch", tmp_path / "share"
    dest.mkdir()
    rels = make_archive(root, hours=1, n=300)
    size = (root / rels[0]).stat().st_size
    slept: list[float] = []
    ship_dir(root, dest, bwlimit="8K", sleep=slept.append, clock=lambda: 0.0)
    assert abs(max(slept) - size / 8192) < 1.0  # the clock never moves: it sleeps up to size / limit
    assert parse_bwlimit("20M") == 20 * 1024**2 and parse_bwlimit("500") == 500 * 1024
    assert parse_bwlimit("0") is None and parse_bwlimit(None) is None
    with pytest.raises(ShipError):
        parse_bwlimit("fast")


@pytest.mark.parametrize(("rel", "ok"), [
    ("2026/11/08/17.jsonl.zst", True), ("2026/11/08/17.3.jsonl.zst", True), ("a:b/x", False),
    ("2026/CON.jsonl.zst/x", False), ("2026/11/x.", False), ('a/"q"', False), ("a/b?", False),
])
def test_windows_file_names(rel, ok):
    assert (windows_name_problem(rel) is None) is ok


def test_every_archive_file_name_is_valid_on_windows(tmp_path):
    for rel in make_archive(tmp_path, hours=2):
        assert windows_name_problem(rel) is None
        assert windows_name_problem(rel + ".part") is None and windows_name_problem(rel + ".bad-1700000000000") is None


def test_destination_forms():
    assert is_remote("me@pc:/srv/apab") and is_remote("pc:archive")
    assert not is_remote("/Volumes/apab") and not is_remote("C:\\apab") and not is_remote("C:/apab")
    assert not is_remote("relative/dir")


# ------------------------------------------------------------------------------------- rsync over SSH


class FakeRemote:
    """Plays ssh / rsync: copies into ``dir`` and hashes from it."""

    def __init__(self, root: Path, remote_dir: Path, *, reachable=True, corrupt: set[str] | None = None):
        self.root, self.dir, self.reachable = root, remote_dir, reachable
        self.corrupt = set(corrupt or ())
        self.calls: list[list[str]] = []

    def __call__(self, cmd: list[str]):
        self.calls.append(cmd)
        if not self.reachable:
            return SimpleNamespace(returncode=255, stdout="", stderr="ssh: connect to host pc port 22: No route")
        if cmd[0] == "rsync":
            files = next((c.split("=", 1)[1] for c in cmd if c.startswith("--files-from=")), None)
            if files is None:  # manifest + index
                for src in cmd[cmd.index("-e") + 2:-1]:
                    shutil.copyfile(src, self.dir / Path(src).name)
                return SimpleNamespace(returncode=0, stdout="", stderr="")
            for rel in Path(files).read_text().split():
                (self.dir / rel).parent.mkdir(parents=True, exist_ok=True)
                if rel in self.corrupt:
                    (self.dir / rel).write_bytes(b"garbage")
                    self.corrupt.discard(rel)
                else:
                    shutil.copyfile(self.root / rel, self.dir / rel)
            return SimpleNamespace(returncode=0, stdout="", stderr="")
        script = cmd[-1]
        if script == "true":
            return SimpleNamespace(returncode=0, stdout="", stderr="")
        if " mv -f -- " in " " + script:
            for part in script.split(" && ")[1:]:
                _, _, _, a, b = part.split()
                os.replace(self.dir / a, self.dir / b)
            return SimpleNamespace(returncode=0, stdout="", stderr="")
        rels = script.split("sha256sum -- ", 1)[1].split(";", 1)[0].split()
        out = "".join(f"{file_sha256(self.dir / r)[0]}  {r}\n" for r in rels if (self.dir / r).exists())
        return SimpleNamespace(returncode=0, stdout=out, stderr="")


def have_tools(name: str) -> str:
    return f"/usr/bin/{name}"


def test_rsync_commands_are_built_for_ssh_with_relative_paths_and_bwlimit(tmp_path):
    cmd = rsync_command(tmp_path, "me@pc:/srv/apab/", "/tmp/list", 2 * 1024**2)
    assert cmd[:4] == ["rsync", "-a", "--partial", "--files-from=/tmp/list"]
    assert cmd[cmd.index("-e") + 1].startswith("ssh -o BatchMode=yes")
    assert "--bwlimit=2048" in cmd and cmd[-2:] == [f"{tmp_path}/", "me@pc:/srv/apab/"]
    h = remote_hash_command("me@pc:/srv/my apab", ["2026/11/08/17.jsonl.zst"])
    assert h[0] == "ssh" and h[-2] == "me@pc"
    assert h[-1].startswith("cd '/srv/my apab' && ") and "sha256sum -- 2026/11/08/17.jsonl.zst" in h[-1]
    assert "shasum -a 256 -- 2026/11/08/17.jsonl.zst" in h[-1]


def test_rsync_mode_ships_verifies_with_a_remote_hash_and_writes_receipts(tmp_path):
    root, remote = tmp_path / "arch", tmp_path / "pc"
    remote.mkdir()
    rels = make_archive(root, hours=2)
    fake = FakeRemote(root, remote, corrupt={rels[0]})
    res = ship(root, "me@pc:/srv/apab", runner=fake, which=have_tools, now_ms=lambda: 77)
    assert res.exit_code == 0 and [r["file"] for r in res.shipped] == [rels[1], rels[0]]
    assert all(r["verify"] == "remote-sha" and r["dest"] == "me@pc:/srv/apab" for r in res.shipped)
    assert (remote / (rels[0] + ".bad-77")).read_bytes() == b"garbage"  # the wrong copy, kept aside
    assert sum(c[0] == "rsync" and any(x.startswith("--files-from") for x in c) for c in fake.calls) == 2
    assert (remote / MANIFEST_NAME).read_text().count("\n") == 2
    again = ship(root, "me@pc:/srv/apab", runner=fake, which=have_tools)
    assert again.shipped == [] and again.already == rels


def test_rsync_mode_unreachable_or_without_tools(tmp_path):
    root, remote = tmp_path / "arch", tmp_path / "pc"
    remote.mkdir()
    make_archive(root, hours=1)
    res = ship(root, "me@pc:/srv/apab", runner=FakeRemote(root, remote, reachable=False), which=have_tools)
    assert res.exit_code == 3 and "No route" in res.unreachable and read_receipts(root) == {}
    with pytest.raises(ShipError, match="rsync"):
        ship(root, "me@pc:/srv/apab", which=lambda name: None)
    with pytest.raises(ShipError, match="remote-sha"):
        ship(root, "me@pc:/srv/apab", verify="readback", which=have_tools)


# ------------------------------------------------------------------------------------- prune


def test_prune_deletes_only_shipped_files_older_than_keep_days(tmp_path, caplog):
    root, dest = tmp_path / "arch", tmp_path / "share"
    dest.mkdir()
    old = make_archive(root, hours=2, start=H0 - 5 * DAY_MS)
    ship_dir(root, dest)
    unshipped_old = make_archive(root, hours=1, start=H0 - 4 * DAY_MS)[-1:]
    recent = make_archive(root, hours=1, start=H0)[-1:]
    ship_dir(root, dest)  # ships the two newer ones too ...
    receipts = (root / RECEIPTS_NAME).read_text().splitlines()
    (root / RECEIPTS_NAME).write_text("".join(x + "\n" for x in receipts if unshipped_old[0] not in x))  # ... but one
    dry = prune(root, 3, now_ms=H0 + HOUR_MS, dry_run=True)
    assert [d["path"] for d in dry.deleted] == old and dry.kept_unshipped == unshipped_old
    assert len(list_files(root)) == 4
    res = prune(root, 3, now_ms=H0 + HOUR_MS)
    assert [d["path"] for d in res.deleted] == old and res.bytes > 0
    assert [f.rel for f in list_files(root)] == unshipped_old + recent
    assert not (root / old[0]).parent.exists()  # the emptied day directory went too
    index = read_index(root)
    assert all(index[r]["pruned_ms"] == H0 + HOUR_MS and index[r]["shipped"] is True for r in old)
    assert verify(root)["errors"] == [] and stats(root)["missing"] == []  # tombstones are not "missing"
    assert prune(root, 3, now_ms=H0 + HOUR_MS).deleted == []
    forced = prune(root, 3, now_ms=H0 + HOUR_MS, force_unshipped=True)
    assert [d["path"] for d in forced.deleted] == unshipped_old and forced.deleted[0]["shipped"] is False
    assert "DELETED UNSHIPPED" in caplog.text
    assert [f.rel for f in list_files(root)] == recent
    # the destination's manifest still lists everything shipped there, pruned locally or not
    ship_dir(root, dest)
    assert (dest / MANIFEST_NAME).read_text().count("\n") == 3


def test_a_receipt_for_other_content_does_not_count(tmp_path):
    root = tmp_path / "arch"
    (rel,) = make_archive(root, hours=1, start=H0 - 10 * DAY_MS)
    append_line(root / RECEIPTS_NAME, json.dumps({"file": rel, "sha256": "0" * 64, "size": 1, "dest": "x"}))
    assert prune(root, 1, now_ms=H0).deleted == []


# ------------------------------------------------------------------------------------- status


def test_status_json_shape(tmp_path):
    root, dest = tmp_path / "arch", tmp_path / "share"
    dest.mkdir()
    rels = make_archive(root, hours=4, start=H0 - 3 * HOUR_MS)
    shipped = ship_dir(root, dest)
    r0 = rels[0]
    (root / RECEIPTS_NAME).write_text("".join(json.dumps(r) + "\n" for r in shipped.shipped if r["file"] != r0))
    total = sum((root / r).stat().st_size for r in rels)
    s = status(root, max_bytes=10 * GB, min_free_bytes=5 * GB, keep_days=3, now_ms=H0 + HOUR_MS,
               disk_usage=lambda p: SimpleNamespace(free=6 * GB))
    json.dumps(s)
    assert set(s) >= {"files", "bytes", "oldest_hour", "newest_hour", "shipped", "unshipped", "last_ship", "free_bytes",
                      "guard", "budget", "write_bytes_per_day", "days_until_budget", "unclosed"}
    assert s["files"] == 4 and s["bytes"] == total and s["unclosed"] == []
    assert s["oldest_hour"] == "2026-11-08T14:00:00Z" and s["newest_hour"] == "2026-11-08T17:00:00Z"
    assert s["unshipped"] == {"files": 1, "bytes": (root / r0).stat().st_size}
    assert s["shipped"]["bytes"] == total - s["unshipped"]["bytes"]
    assert s["last_ship"]["result"] == "ok" and s["last_ship"]["files"] == 4
    assert s["free_bytes"] == 6 * GB and s["guard"] is None
    index = read_index(root)
    covered = sum(index[r]["last_ms"] - index[r]["first_ms"] for r in rels)  # first to last record of each file
    assert s["write_bytes_per_day"] == pytest.approx(total / max(60_000, covered) * DAY_MS)
    assert s["days_until_budget"] == pytest.approx(1 * GB / s["write_bytes_per_day"])  # 1 GB above the floor
    empty = status(tmp_path / "none", max_bytes=1.0, min_free_bytes=None, keep_days=1)
    assert empty["files"] == 0 and empty["days_until_budget"] is None and empty["oldest_hour"] is None


# ------------------------------------------------------------------------------------- CLI


def cli_obj(tmp_path: Path, **observe) -> SimpleNamespace:
    settings = Settings(general=GeneralSettings(data_dir=str(tmp_path / "data")), observe=ObserveSettings(**observe))
    return SimpleNamespace(settings=lambda: settings)


def test_archive_ship_prune_and_status_commands(tmp_path):
    root, dest = tmp_path / "data" / "archive", tmp_path / "share"
    rels = make_archive(root, hours=2, start=H0 - 10 * DAY_MS)
    runner = CliRunner()
    obj = cli_obj(tmp_path)
    res = runner.invoke(archive_app, ["ship", "--to", str(dest)], obj=obj)
    assert res.exit_code == 3 and "unreachable" in res.output and "nothing deleted" in res.output
    dest.mkdir()
    res = runner.invoke(archive_app, ["ship", "--to", str(dest)], obj=obj)
    assert res.exit_code == 2 and "same drive" in res.output
    res = runner.invoke(archive_app, ["ship", "--allow-same-drive"], obj=cli_obj(tmp_path, archive_ship_to=str(dest)))
    assert res.exit_code == 0, res.output
    assert "2 file(s)" in res.output and "verified (readback)" in res.output
    res = runner.invoke(archive_app, ["status", "--json"], obj=obj)
    assert res.exit_code == 0, res.output
    s = json.loads(res.output)
    assert s["shipped"]["files"] == 2 and s["last_ship"]["result"] == "ok"
    res = runner.invoke(archive_app, ["prune", "--keep-days", "3", "--dry-run"], obj=obj)
    assert res.exit_code == 0 and "would delete 2 file(s)" in res.output and len(list_files(root)) == 2
    res = runner.invoke(archive_app, ["prune"], obj=obj)  # observe.archive_keep_days = 3
    assert res.exit_code == 0 and "deleted 2 file(s), freed" in res.output and list_files(root) == []
    res = runner.invoke(archive_app, ["status"], obj=obj)
    assert res.exit_code == 0 and "last ship:" in res.output and "guard: not running" in res.output
    assert closed_files(root) == [] and rels


def test_the_write_rate_is_measured_over_the_time_the_files_cover(tmp_path):
    # 4 minutes into a session the rate must not be taken over a whole hour (15 times too low)
    root = tmp_path / "arch"
    wall = Wall(H0 + 30 * 60_000)
    w = ArchiveWriter(root, wall_ms=wall, flush_interval_s=0.0)
    for _ in range(240):  # one record a second for 4 minutes
        wall.ms += 1000
        w.add("ws", 0, json.dumps({"pad": os.urandom(64).hex()}))
    assert w.sync()
    (f,) = list_files(root)  # the file being written: no index line yet
    size = f.path.stat().st_size
    s = status(root, max_bytes=10 * GB, min_free_bytes=None, keep_days=3, now_ms=wall.ms)
    assert s["write_rate_covered_s"] == pytest.approx(239.0, abs=2.0)
    assert s["write_bytes_per_day"] == pytest.approx(size / (s["write_rate_covered_s"] * 1000) * DAY_MS, rel=0.01)
    assert w.close()
    s = status(root, max_bytes=10 * GB, min_free_bytes=None, keep_days=3, now_ms=wall.ms + 5)  # closed: the index
    assert s["write_rate_covered_s"] == pytest.approx(240.0, abs=1.0) and s["scope"] is None
