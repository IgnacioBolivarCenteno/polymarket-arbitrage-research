"""Shipping, pruning and status of the raw-feed archive (:mod:`apab.observe.archive`).

The laptop keeps a rolling few days; once a day the closed files are copied to a bigger machine,
verified, and only then may they be deleted locally. Everything here works on closed files only
(indexed, see :func:`~apab.observe.archive.closed_files`): the file being written is never
shipped or pruned.

* :func:`ship` copies each closed file without a receipt for that destination. The destination is
  a directory (by default: a share of the other machine mounted here, e.g. ``/Volumes/archive-share``) or
  ``user@host:/path`` (rsync over SSH, for a Linux/macOS receiver). A copy counts only once it was
  read back (``readback``) or hashed on the receiver (``remote-sha``) and matched the SHA-256 of
  the index; then a receipt line goes to ``receipts.jsonl`` (fsynced) and the destination gets
  ``MANIFEST.sha256`` (``sha256sum`` format) and ``index.jsonl`` for every file shipped there.
* :func:`prune` deletes closed files older than N days only when they have a receipt (unless
  ``force_unshipped``); each deletion appends a tombstone line to ``index.jsonl``.
* :func:`status` is the JSON a dashboard or a script reads.

An unreachable destination (the other machine is off, the share is not mounted or disappears
mid-copy) is a normal condition: :class:`ShipResult` says so, nothing is deleted.
"""

from __future__ import annotations

import contextlib
import hashlib
import json
import logging
import os
import re
import shlex
import shutil
import subprocess
import tempfile
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from apab.observe.archive import (
    CHUNK_BYTES,
    DAY_MS,
    HOUR_MS,
    INDEX_NAME,
    SCOPE_STATE_NAME,
    ArchiveFile,
    append_line,
    closed_files,
    entry_sha256,
    fcntl,
    file_sha256,
    first_record_ms,
    fsync_dir,
    full_fsync,
    list_files,
    read_index,
    seal_unclosed,
    write_atomic,
)

log = logging.getLogger(__name__)

RECEIPTS_NAME = "receipts.jsonl"
LAST_SHIP_NAME = "last_ship.json"
GUARD_STATE_NAME = "guard_state.json"
MANIFEST_NAME = "MANIFEST.sha256"
LOCK_NAME = "ship.lock"
PART_SUFFIX = ".part"
VERIFY_MODES = ("readback", "remote-sha")
EXIT_FAILED = 1
EXIT_UNREACHABLE = 3
_REMOTE_RE = re.compile(r"^(?:[^@/\\\s:]+@)?([A-Za-z0-9._-]+):(.*)$")
_SHA_LINE_RE = re.compile(r"^([0-9a-fA-F]{64}) [ *](.+)$")
_WIN_BAD_CHARS = set('<>:"\\|?*')
_WIN_RESERVED = {"CON", "PRN", "AUX", "NUL", *(f"COM{i}" for i in range(1, 10)), *(f"LPT{i}" for i in range(1, 10))}
_dumps = json.JSONEncoder(separators=(",", ":"), default=str).encode


class ShipError(RuntimeError):
    """The ship cannot start (missing tools, bad options, destination on the archive's own drive)."""


Runner = Callable[[list[str]], Any]  # returns an object with returncode / stdout / stderr


def _now_ms() -> int:
    return time.time_ns() // 1_000_000


def _iso(ms: int | None) -> str | None:
    if ms is None:
        return None
    return datetime.fromtimestamp(ms / 1000, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


# ------------------------------------------------------------------------------------- receipts


def read_receipts(root: str | os.PathLike[str]) -> dict[str, list[dict[str, Any]]]:
    """``receipts.jsonl``: file -> its receipts, oldest first (malformed lines skipped)."""
    out: dict[str, list[dict[str, Any]]] = {}
    try:
        with open(Path(root) / RECEIPTS_NAME, encoding="utf-8") as fh:
            for line in fh:
                try:
                    r = json.loads(line)
                except ValueError:
                    continue
                if isinstance(r, dict) and isinstance(r.get("file"), str) and isinstance(r.get("sha256"), str):
                    out.setdefault(r["file"], []).append(r)
    except FileNotFoundError:
        pass
    return out


def shipped_receipt(receipts: Mapping[str, list[dict[str, Any]]], rel: str, sha256: str | None,
                    dest: str | None = None) -> dict[str, Any] | None:
    """The latest receipt of ``rel`` for exactly this content (and this destination, when given)."""
    if sha256 is None:
        return None
    for r in reversed(receipts.get(rel, [])):
        if r.get("sha256") == sha256 and (dest is None or r.get("dest") == dest):
            return r
    return None


def _append_receipt(root: Path, rel: str, sha: str, size: int, dest: str, mode: str, now_ms: int,
                    **extra: Any) -> dict[str, Any]:
    r = {"file": rel, "sha256": sha, "size": size, "dest": dest, "shipped_ms": now_ms, "verify": mode, **extra}
    append_line(root / RECEIPTS_NAME, _dumps(r))
    return r


# ------------------------------------------------------------------------------------- helpers


def is_remote(dest: str) -> bool:
    """``[user@]host:/path`` (rsync over SSH), not a directory path (``C:\\...`` is a drive)."""
    m = _REMOTE_RE.match(dest)
    return m is not None and not (len(m.group(1)) == 1 and m.group(1).isalpha())


def parse_bwlimit(text: str | None) -> int | None:
    """Bytes per second from ``500K`` / ``10M`` / ``1.5G`` (binary units); a plain number is
    KiB/s, as rsync reads it. None / "" / "0" = no limit."""
    if text is None or str(text).strip() in ("", "0"):
        return None
    m = re.fullmatch(r"\s*(\d+(?:\.\d+)?)\s*([KkMmGg]?)[Bb]?\s*", str(text))
    if m is None:
        raise ShipError(f"--bwlimit {text!r}: expected a number with K, M or G (e.g. 20M)")
    unit = {"": 1024, "k": 1024, "m": 1024**2, "g": 1024**3}[m.group(2).lower()]
    return max(1, int(float(m.group(1)) * unit))


def windows_name_problem(rel: str) -> str | None:
    """Why ``rel`` cannot be a path on Windows (an SMB share of a Windows PC), else None."""
    for part in rel.split("/"):
        if not part or part in (".", ".."):
            return f"empty or relative component in {rel!r}"
        bad = sorted({c for c in part if c in _WIN_BAD_CHARS or ord(c) < 32})
        if bad:
            return f"{part!r} has characters Windows does not allow: {''.join(bad)!r}"
        if part[-1] in ". ":
            return f"{part!r} ends with a dot or space"
        if part.split(".")[0].upper() in _WIN_RESERVED:
            return f"{part!r} is a reserved name on Windows"
    return None


@contextlib.contextmanager
def _ship_lock(root: Path) -> Iterator[None]:
    """One ship at a time per archive (flock; no lock where flock is missing)."""
    if fcntl is None:
        yield
        return
    fd = os.open(root / LOCK_NAME, os.O_RDWR | os.O_CREAT, 0o644)
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise ShipError(f"another ship of {root} is running") from exc
        except OSError:
            pass
        yield
    finally:
        os.close(fd)


# ------------------------------------------------------------------------------------- ship


@dataclass
class ShipResult:
    dest: str
    mode: str  # "directory" | "rsync"
    verify: str
    started_ms: int
    finished_ms: int | None = None
    shipped: list[dict[str, Any]] = field(default_factory=list)  # receipts written this run
    already: list[str] = field(default_factory=list)  # had a receipt for this destination
    failed: list[dict[str, str]] = field(default_factory=list)
    set_aside: list[str] = field(default_factory=list)  # destination files with a wrong hash, renamed
    pending: int = 0  # closed files not shipped because the run ended early (unreachable)
    unreachable: str | None = None
    warnings: list[str] = field(default_factory=list)

    @property
    def bytes(self) -> int:
        return sum(int(r["size"]) for r in self.shipped)

    @property
    def exit_code(self) -> int:
        if self.unreachable is not None:
            return EXIT_UNREACHABLE
        return EXIT_FAILED if self.failed else 0

    @property
    def result(self) -> str:
        return "unreachable" if self.unreachable is not None else ("failed" if self.failed else "ok")

    def summary(self) -> dict[str, Any]:
        return {"dest": self.dest, "mode": self.mode, "verify": self.verify, "started_ms": self.started_ms,
                "finished_ms": self.finished_ms, "result": self.result, "files": len(self.shipped),
                "bytes": self.bytes, "already": len(self.already), "failed": self.failed,
                "set_aside": self.set_aside, "pending": self.pending, "unreachable": self.unreachable,
                "warnings": self.warnings}


def ship(root: str | os.PathLike[str], dest: str, *, verify: str | None = None, bwlimit: str | int | None = None,
         now_ms: Callable[[], int] = _now_ms, exclude: Sequence[str] = (), allow_same_drive: bool = False,
         runner: Runner | None = None, which: Callable[[str], str | None] = shutil.which,
         sleep: Callable[[float], None] = time.sleep, clock: Callable[[], float] = time.monotonic) -> ShipResult:
    """Copy every closed file without a receipt for ``dest`` and verify it (see the module
    documentation). ``exclude``: relative paths never shipped (the file this process writes; a
    file another process writes is skipped through its lock). Raises :class:`ShipError` before
    copying anything when the options or the tools do not allow a ship."""
    r = Path(root)
    remote = is_remote(dest)
    mode = "rsync" if remote else "directory"
    verify = verify or ("remote-sha" if remote else "readback")
    if verify not in VERIFY_MODES:
        raise ShipError(f"--verify {verify!r}: expected one of {', '.join(VERIFY_MODES)}")
    if remote and verify != "remote-sha":
        raise ShipError("a user@host:/path destination is verified with --verify remote-sha")
    if not remote and verify != "readback":
        raise ShipError("a directory destination is verified with --verify readback")
    limit = bwlimit if isinstance(bwlimit, int) or bwlimit is None else parse_bwlimit(bwlimit)
    if remote:
        missing = [t for t in ("rsync", "ssh") if which(t) is None]
        if missing:
            raise ShipError(f"a user@host:/path destination needs {' and '.join(missing)} on PATH (not found); "
                            "install it, or mount the receiver's shared folder and pass that directory as --to")
    result = ShipResult(dest=dest, mode=mode, verify=verify, started_ms=now_ms())
    if not r.is_dir():
        raise ShipError(f"the archive directory {r} does not exist")
    with _ship_lock(r):
        seal_unclosed(r, exclude=tuple(exclude), now_ms=result.started_ms)
        receipts = read_receipts(r)
        todo: list[tuple[ArchiveFile, dict[str, Any], str]] = []
        for f, e in closed_files(r, exclude=tuple(exclude)):
            sha = entry_sha256(r, e)
            if sha is None:
                result.failed.append({"file": f.rel, "error": "cannot hash the local file (missing or size differs)"})
            elif shipped_receipt(receipts, f.rel, sha, dest) is not None:
                result.already.append(f.rel)
            else:
                todo.append((f, e, sha))
        if remote:
            _ship_rsync(r, dest, todo, result, limit, now_ms, runner or _run, which)
        else:
            _ship_directory(r, Path(dest), todo, result, limit, now_ms, sleep, clock, allow_same_drive)
        if result.unreachable is None:
            try:
                _write_dest_manifest(r, dest, remote, runner or _run)
            except (OSError, ShipError) as exc:
                result.warnings.append(f"could not write {MANIFEST_NAME} / {INDEX_NAME} at the destination: {exc}")
        result.finished_ms = now_ms()
        with contextlib.suppress(OSError):
            write_atomic(r / LAST_SHIP_NAME, json.dumps(result.summary(), indent=1).encode())
    if result.unreachable is not None:
        log.warning("archive ship: destination %s unreachable: %s (nothing deleted)", dest, result.unreachable)
    return result


def _run(cmd: list[str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(cmd, capture_output=True, text=True, check=False)


# ---------------------------------------------------------------- directory (mounted share)


def _dest_ok(dest: Path) -> bool:
    try:
        return dest.is_dir()
    except OSError:
        return False


def _ship_directory(root: Path, dest: Path, todo: list[tuple[ArchiveFile, dict[str, Any], str]], result: ShipResult,
                    limit: int | None, now_ms: Callable[[], int], sleep: Callable[[float], None],
                    clock: Callable[[], float], allow_same_drive: bool) -> None:
    if not _dest_ok(dest):
        result.unreachable = f"{dest} is not a reachable directory (is the share mounted?)"
        result.pending = len(todo)
        return
    try:
        same = os.stat(dest).st_dev == os.stat(root).st_dev
    except OSError as exc:
        result.unreachable = f"cannot read {dest}: {exc}"
        result.pending = len(todo)
        return
    if same and not allow_same_drive:
        raise ShipError(f"{dest} is on the same drive as the archive: a copy there frees nothing and protects "
                        "nothing (is the share mounted? an unmounted mount point is a local folder)")
    for i, (f, e, sha) in enumerate(todo):
        problem = windows_name_problem(f.rel)
        if problem is not None:
            result.failed.append({"file": f.rel, "error": problem})
            continue
        try:
            _copy_one(root, dest, f, e, sha, result, limit, now_ms, sleep, clock)
        except OSError as exc:
            if not _dest_ok(dest):
                result.unreachable = f"{dest} disappeared during the copy of {f.rel} ({exc})"
                result.pending = len(todo) - i
                return
            result.failed.append({"file": f.rel, "error": f"copy failed: {exc}"})


def _set_aside(path: Path, now_ms: int) -> Path:
    bad = path.with_name(f"{path.name}.bad-{now_ms}")
    os.replace(path, bad)
    return bad


def _copy_one(root: Path, dest: Path, f: ArchiveFile, e: Mapping[str, Any], sha: str, result: ShipResult,
              limit: int | None, now_ms: Callable[[], int], sleep: Callable[[float], None],
              clock: Callable[[], float]) -> None:
    target = dest / f.rel
    size = int(e.get("size") or e.get("file_bytes") or 0)
    if target.exists():
        have, _ = file_sha256(target)
        if have == sha:  # an earlier run copied it but did not get to write the receipt
            result.shipped.append(_append_receipt(root, f.rel, sha, size, str(dest), "readback", now_ms(),
                                                  existing=True))
            return
        bad = _set_aside(target, now_ms())
        result.set_aside.append(str(bad))
        log.warning("archive ship: %s had a wrong hash at the destination; kept aside as %s, copying again",
                    f.rel, bad.name)
    target.parent.mkdir(parents=True, exist_ok=True)
    part = target.with_name(target.name + PART_SUFFIX)  # a .part left by an interrupted run is overwritten
    h = hashlib.sha256()
    step = CHUNK_BYTES if limit is None else max(4096, min(CHUNK_BYTES, limit))
    sent = 0
    start = clock()
    with open(f.path, "rb") as src, open(part, "wb") as out:
        while True:
            chunk = src.read(step)
            if not chunk:
                break
            h.update(chunk)
            out.write(chunk)
            sent += len(chunk)
            if limit is not None:
                ahead = sent / limit - (clock() - start)
                if ahead > 0:
                    sleep(ahead)
        out.flush()
        try:
            full_fsync(out.fileno())
        except OSError as exc:  # network mounts may refuse it: the read-back below is the proof
            log.debug("archive ship: fsync of %s failed (%s); relying on the read-back", part, exc)
    if h.hexdigest() != sha:
        with contextlib.suppress(OSError):
            part.unlink()
        result.failed.append({"file": f.rel, "error": "the local file does not match its index hash (not shipped)"})
        log.error("archive ship: %s does not match its SHA-256 in index.jsonl: local corruption? not shipped", f.rel)
        return
    os.replace(part, target)
    fsync_dir(target.parent)
    back, back_size = file_sha256(target, nocache=True)
    if back != sha or back_size != sent:
        bad = _set_aside(target, now_ms())
        result.set_aside.append(str(bad))
        result.failed.append({"file": f.rel, "error": "the copy read back differs (kept aside)"})
        return
    result.shipped.append(_append_receipt(root, f.rel, sha, sent, str(dest), "readback", now_ms()))


# ---------------------------------------------------------------- rsync over SSH (Linux/macOS receiver)

SSH_OPTS = ["-o", "BatchMode=yes", "-o", "ConnectTimeout=15", "-o", "ServerAliveInterval=15",
            "-o", "ServerAliveCountMax=4"]
_RSYNC_UNREACHABLE = {10, 12, 30, 35, 255}  # socket / protocol / timeout / ssh failure
_HASH_BATCH = 200


def _split_remote(dest: str) -> tuple[str, str]:
    host, _, path = dest.partition(":")
    return host, path.rstrip("/") or "."


def rsync_command(root: Path, dest: str, list_file: str, bwlimit: int | None) -> list[str]:
    """The rsync call shipping the files named in ``list_file`` (relative paths, kept)."""
    host, path = _split_remote(dest)
    cmd = ["rsync", "-a", "--partial", f"--files-from={list_file}", "-e", " ".join(["ssh", *SSH_OPTS])]
    if bwlimit is not None:
        cmd.append(f"--bwlimit={max(1, bwlimit // 1024)}")
    return [*cmd, f"{root}/", f"{host}:{path}/"]


def remote_hash_command(dest: str, rels: Sequence[str]) -> list[str]:
    """``ssh host`` running ``sha256sum`` (Linux) or ``shasum -a 256`` (macOS) on ``rels``."""
    host, path = _split_remote(dest)
    files = " ".join(shlex.quote(x) for x in rels)
    script = (f"cd {shlex.quote(path)} && if command -v sha256sum >/dev/null 2>&1; then sha256sum -- {files}; "
              f"else shasum -a 256 -- {files}; fi")
    return ["ssh", *SSH_OPTS, host, script]


def _remote_hashes(dest: str, rels: Sequence[str], runner: Runner) -> tuple[dict[str, str], Any]:
    got: dict[str, str] = {}
    proc = None
    for i in range(0, len(rels), _HASH_BATCH):
        proc = runner(remote_hash_command(dest, rels[i:i + _HASH_BATCH]))
        if proc.returncode == 255:
            return got, proc
        for line in str(proc.stdout or "").splitlines():
            m = _SHA_LINE_RE.match(line.strip())
            if m:
                got[m.group(2)] = m.group(1).lower()
    return got, proc


def _last_line(proc: Any) -> str:
    text = str(getattr(proc, "stderr", "") or getattr(proc, "stdout", "") or "").strip()
    return text.splitlines()[-1] if text else f"exit code {proc.returncode}"


def _ship_rsync(root: Path, dest: str, todo: list[tuple[ArchiveFile, dict[str, Any], str]], result: ShipResult,
                limit: int | None, now_ms: Callable[[], int], runner: Runner,
                which: Callable[[str], str | None]) -> None:
    host, path = _split_remote(dest)
    probe = runner(["ssh", *SSH_OPTS, host, "true"])
    if probe.returncode != 0:
        result.unreachable = f"ssh {host}: {_last_line(probe)}"
        result.pending = len(todo)
        return
    if not todo:
        return
    by_rel = {f.rel: (f, e, sha) for f, e, sha in todo}
    pending = list(by_rel)
    for attempt in range(2):  # the second round copies again what had a wrong hash (set aside)
        with tempfile.TemporaryDirectory(prefix="apab-ship-") as tmp:
            list_file = os.path.join(tmp, "files.txt")
            Path(list_file).write_text("".join(f"{x}\n" for x in pending), encoding="utf-8")
            proc = runner(rsync_command(root, dest, list_file, limit))
        if proc.returncode in _RSYNC_UNREACHABLE:
            result.unreachable = f"rsync to {host}: {_last_line(proc)}"
            result.pending = len(pending)
            return
        if proc.returncode not in (0, 23, 24):  # 23/24: some files failed / vanished: the hashes tell which
            for x in pending:
                result.failed.append({"file": x, "error": f"rsync failed: {_last_line(proc)}"})
            return
        got, hproc = _remote_hashes(dest, pending, runner)
        if hproc is not None and hproc.returncode == 255:
            result.unreachable = f"ssh {host}: {_last_line(hproc)}"
            result.pending = len(pending)
            return
        wrong: list[str] = []
        for x in pending:
            f, e, sha = by_rel[x]
            have = got.get(x)
            if have == sha:
                size = int(e.get("size") or e.get("file_bytes") or 0)
                result.shipped.append(_append_receipt(root, x, sha, size, dest, "remote-sha", now_ms()))
            elif have is None:
                result.failed.append({"file": x, "error": "missing at the destination after rsync"})
            else:
                wrong.append(x)
        if not wrong:
            return
        if attempt == 1:
            for x in wrong:
                result.failed.append({"file": x, "error": "wrong hash at the destination after a second copy"})
            return
        stamp = now_ms()
        moves = " && ".join(f"mv -f -- {shlex.quote(x)} {shlex.quote(f'{x}.bad-{stamp}')}" for x in wrong)
        mv = runner(["ssh", *SSH_OPTS, host, f"cd {shlex.quote(path)} && {moves}"])
        if mv.returncode != 0:
            for x in wrong:
                result.failed.append({"file": x, "error": f"wrong hash at the destination; could not set it aside: "
                                                          f"{_last_line(mv)}"})
            return
        result.set_aside += [f"{dest.rstrip('/')}/{x}.bad-{stamp}" for x in wrong]
        pending = wrong


# ---------------------------------------------------------------- destination manifest


def manifest_text(root: Path, dest: str) -> tuple[str, str]:
    """(``MANIFEST.sha256``, ``index.jsonl``) for every file shipped to ``dest`` (receipts kept
    after pruning, so the manifest stays complete)."""
    receipts = read_receipts(root)
    index = read_index(root)
    sums: list[str] = []
    lines: list[str] = []
    for rel in sorted(receipts):
        r = next((x for x in reversed(receipts[rel]) if x.get("dest") == dest), None)
        if r is None:
            continue
        sums.append(f"{r['sha256']}  {rel}\n")
        e = index.get(rel)
        if e is not None and e.get("sha256", r["sha256"]) == r["sha256"]:
            keep = {k: v for k, v in e.items() if k not in ("pruned_ms", "pruned_reason", "shipped", "hashed_ms")}
            lines.append(_dumps({**keep, "sha256": r["sha256"]}) + "\n")
    return "".join(sums), "".join(lines)


def _write_on_share(path: Path, data: bytes) -> None:
    """:func:`write_atomic` tolerant of network shares: a refused fsync is not fatal, and a
    rename over an existing file that the server refuses becomes delete + rename."""
    tmp = path.with_name(path.name + ".tmp")
    with open(tmp, "wb") as fh:
        fh.write(data)
        fh.flush()
        with contextlib.suppress(OSError):
            full_fsync(fh.fileno())
    try:
        os.replace(tmp, path)
    except OSError:
        with contextlib.suppress(FileNotFoundError):
            path.unlink()
        os.replace(tmp, path)


def _write_dest_manifest(root: Path, dest: str, remote: bool, runner: Runner) -> None:
    sums, lines = manifest_text(root, dest)
    if not sums:
        return
    if not remote:
        d = Path(dest)
        for name, text in ((MANIFEST_NAME, sums), (INDEX_NAME, lines)):
            _write_on_share(d / name, text.encode("utf-8"))
        return
    host, path = _split_remote(dest)
    with tempfile.TemporaryDirectory(prefix="apab-ship-") as tmp:
        (Path(tmp) / MANIFEST_NAME).write_text(sums, encoding="utf-8")
        (Path(tmp) / INDEX_NAME).write_text(lines, encoding="utf-8")
        proc = runner(["rsync", "-a", "-e", " ".join(["ssh", *SSH_OPTS]), str(Path(tmp) / MANIFEST_NAME),
                       str(Path(tmp) / INDEX_NAME), f"{host}:{path}/"])
    if proc.returncode != 0:
        raise ShipError(_last_line(proc))


# ------------------------------------------------------------------------------------- prune


@dataclass
class PruneResult:
    dry_run: bool
    deleted: list[dict[str, Any]] = field(default_factory=list)  # path, bytes, shipped, hour_ms
    kept_unshipped: list[str] = field(default_factory=list)  # old enough but without a receipt

    @property
    def bytes(self) -> int:
        return sum(int(d["bytes"]) for d in self.deleted)


def delete_files(root: str | os.PathLike[str], items: Sequence[tuple[ArchiveFile, Mapping[str, Any], bool]], *,
                 reason: str, now_ms: int, dry_run: bool = False) -> list[dict[str, Any]]:
    """Delete archive files (``(file, index entry, shipped)``), each logged and recorded by a
    tombstone line in ``index.jsonl``; empty day directories go too. Never anything else."""
    r = Path(root)
    out: list[dict[str, Any]] = []
    for f, e, shipped in items:
        try:
            size = f.path.stat().st_size
        except OSError:
            continue
        if not dry_run:
            try:
                f.path.unlink()
            except OSError as exc:
                log.error("archive: could not delete %s: %s", f.rel, exc)
                continue
            append_line(r / INDEX_NAME, _dumps({**e, "path": f.rel, "pruned_ms": now_ms, "pruned_reason": reason,
                                                "shipped": shipped}))
            if shipped:
                log.info("archive: deleted %s (%.1f MB, shipped): %s", f.rel, size / 1e6, reason)
            else:
                log.error("archive: DELETED UNSHIPPED %s (%.1f MB; this raw data is lost): %s", f.rel, size / 1e6,
                          reason)
            parent = f.path.parent
            for _ in range(3):  # DD, MM, YYYY - never the archive root
                if parent == r:
                    break
                try:
                    parent.rmdir()
                except OSError:
                    break
                parent = parent.parent
        out.append({"path": f.rel, "bytes": size, "shipped": shipped, "hour_ms": f.hour_ms,
                    "first_ms": e.get("first_ms"), "last_ms": e.get("last_ms")})
    return out


def prune(root: str | os.PathLike[str], keep_days: float, *, now_ms: int | None = None, dry_run: bool = False,
          force_unshipped: bool = False, exclude: Sequence[str] = ()) -> PruneResult:
    """Delete closed files whose hour ended more than ``keep_days`` days ago, only when a
    receipt matches their SHA-256 (any destination); ``force_unshipped`` deletes them anyway."""
    r = Path(root)
    now = _now_ms() if now_ms is None else int(now_ms)
    cutoff = now - int(float(keep_days) * DAY_MS)
    receipts = read_receipts(r)
    res = PruneResult(dry_run=dry_run)
    items: list[tuple[ArchiveFile, Mapping[str, Any], bool]] = []
    for f, e in closed_files(r, exclude=tuple(exclude)):
        if f.hour_ms + HOUR_MS > cutoff:
            continue
        shipped = receipts.get(f.rel) is not None and shipped_receipt(receipts, f.rel, entry_sha256(r, e)) is not None
        if shipped or force_unshipped:
            items.append((f, e, shipped))
        else:
            res.kept_unshipped.append(f.rel)
    reason = f"prune --keep-days {keep_days:g}" + (" --force-unshipped" if force_unshipped else "")
    res.deleted = delete_files(r, items, reason=reason, now_ms=now, dry_run=dry_run)
    return res


# ------------------------------------------------------------------------------------- status


def _read_json(path: Path) -> Any:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


def status(root: str | os.PathLike[str], *, max_bytes: float | None, min_free_bytes: float | None,
           keep_days: float, now_ms: int | None = None,
           disk_usage: Callable[[Any], Any] = shutil.disk_usage) -> dict[str, Any]:
    """The archive at a glance, for a dashboard or a script (JSON-able, read-only: no
    hashing; an old index line without a hash counts as shipped when a receipt has its size).

    ``days_until_budget``: days until ``archive_max_gb`` or ``archive_min_free_gb`` is hit at the
    write rate of the last 24 h if nothing were pruned (None without writes). The rate is measured
    over the time the recent files actually cover (each file from its first to its last record:
    a file's hour may have started long before it, and pauses between sessions are not writing),
    at least a minute. ``scope``: the writer's ``observe.archive_scope`` and how many tokens it
    covers (None: no scope recorded - everything subscribed is archived)."""
    r = Path(root)
    now = _now_ms() if now_ms is None else int(now_ms)
    index = read_index(r)
    receipts = read_receipts(r)
    files = list_files(r)
    total = 0
    shipped = [0, 0]
    unshipped = [0, 0]
    unclosed: list[str] = []
    recent = 0
    recent_from: int | None = None
    spans: list[tuple[int, int]] = []  # (first, last record) of each recent file
    for f in files:
        try:
            size = f.path.stat().st_size
        except OSError:
            continue
        total += size
        e = index.get(f.rel)
        if f.hour_ms >= now - DAY_MS:
            recent += size
            recent_from = f.hour_ms if recent_from is None else min(recent_from, f.hour_ms)
            span = _covered_span(f, e, now)
            if span is not None:
                spans.append(span)
        if e is None or e.get("pruned_ms") is not None or e.get("file_bytes") != size:
            unclosed.append(f.rel)
            unshipped[0] += 1
            unshipped[1] += size
            continue
        sha = e.get("sha256")
        ok = (shipped_receipt(receipts, f.rel, sha) is not None if sha
              else any(x.get("size") == size for x in receipts.get(f.rel, [])))
        acc = shipped if ok else unshipped
        acc[0] += 1
        acc[1] += size
    try:
        free: float | None = float(disk_usage(r if r.exists() else r.parent).free)
    except OSError:
        free = None
    covered_ms = _union_ms(spans)  # worker processes write files of the same time: counted once
    rate = None
    if recent_from is not None:
        window = max(60_000, min(DAY_MS, covered_ms))
        rate = recent / window * DAY_MS
    headroom: list[float] = []
    if max_bytes is not None:
        headroom.append(max_bytes - total)
    if min_free_bytes is not None and free is not None:
        headroom.append(free - min_free_bytes)
    days = None
    if headroom and rate:
        days = max(0.0, min(headroom)) / rate
    last = _read_json(r / LAST_SHIP_NAME)
    return {
        "dir": str(r),
        "now_ms": now,
        "files": len(files),
        "bytes": total,
        "oldest_hour": _iso(files[0].hour_ms) if files else None,
        "newest_hour": _iso(files[-1].hour_ms) if files else None,
        "oldest_hour_ms": files[0].hour_ms if files else None,
        "newest_hour_ms": files[-1].hour_ms if files else None,
        "shipped": {"files": shipped[0], "bytes": shipped[1]},
        "unshipped": {"files": unshipped[0], "bytes": unshipped[1]},
        "unclosed": unclosed,
        "last_ship": None if not isinstance(last, dict) else {
            k: last.get(k) for k in ("finished_ms", "result", "dest", "files", "bytes", "failed", "unreachable")},
        "free_bytes": free,
        "guard": _read_json(r / GUARD_STATE_NAME),
        "budget": {"max_bytes": max_bytes, "min_free_bytes": min_free_bytes, "keep_days": keep_days},
        "write_bytes_per_day": rate,
        "write_rate_covered_s": round(covered_ms / 1000.0, 1) if recent_from is not None else None,
        "days_until_budget": days,
        "scope": _read_json(r / SCOPE_STATE_NAME),
    }


def _covered_span(f: ArchiveFile, entry: Mapping[str, Any] | None, now: int) -> tuple[int, int] | None:
    """When ``f`` was written: first to last record from its index line, else (the file being
    written, or one a crash left) from its first record to its last modification."""
    if entry is not None and entry.get("pruned_ms") is None:
        first, last = entry.get("first_ms"), entry.get("last_ms")
        if isinstance(first, int) and isinstance(last, int) and last >= first:
            return first, last
    first = first_record_ms(f.path)
    try:
        last = int(f.path.stat().st_mtime * 1000)
    except OSError:
        return None
    if first is None:
        return None
    return first, max(first, min(last, now))


def _union_ms(spans: list[tuple[int, int]]) -> int:
    """Total length of the union of ``spans``: the files of K worker processes cover the same
    time once (a sum would divide the write rate by K)."""
    total = 0
    end: int | None = None
    for a, b in sorted(spans):
        if end is None or a > end:
            total += b - a
            end = b
        elif b > end:
            total += b - end
            end = b
    return total
