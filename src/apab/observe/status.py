"""The status file of ``apab observe`` (``<data_dir>/observe/status.json``) and its readers.

The runtime rewrites the file atomically (temp file + rename) every ``observe.status_every_s``
(:class:`StatusPublisher`): sections are made by small providers registered on the runtime
(:meth:`~apab.runtime.core.RuntimeCore.register_status`); the quick ones run on the event loop,
the ones doing file I/O (sizes, free space, the catalog database) and the JSON write run in a
worker thread, so a slow disk never stalls the loop. A provider that fails gives
``{"error": ...}`` for its section, never a missing file. ``process.heartbeat_ms`` is taken on
the event loop: a stale heartbeat means a hung (or dead) process, which is what the supervisor
(:mod:`apab.observe.supervisor`) and ``apab observe status`` look at. The schema is documented in
``docs/observe_status.md``.

Stdlib only (the supervisor imports it): the providers read the runtime by duck typing.
"""

from __future__ import annotations

import asyncio
import contextlib
import heapq
import json
import logging
import math
import os
import platform
import shutil
import sys
import threading
import time
from collections import deque
from collections.abc import Callable, Iterable, Mapping
from dataclasses import asdict, dataclass, is_dataclass
from pathlib import Path
from typing import Any

try:  # POSIX (macOS, Linux)
    import fcntl
except ImportError:  # pragma: no cover - Windows: no flock
    fcntl = None  # type: ignore[assignment]

from apab.observe.cpu_ledger import LEDGER, cpu_line
from apab.observe.stall import in_thread

log = logging.getLogger("apab.observe.status")

SCHEMA = 1
OBSERVE_DIRNAME = "observe"  # in general.data_dir
STATUS_FILENAME = "status.json"
SUPERVISOR_FILENAME = "supervisor.json"
CONTROL_FILENAME = "control.json"
LOGS_DIRNAME = "logs"
STALE_INTERVALS = 3  # a heartbeat older than this many intervals is stale
TOP_N = 20
GROUP_LIST_N = 20  # top: at most this many other relationships listed under a group's representative
ARCHIVE_SIZE_EVERY_S = 60.0  # the archive directory is measured at most this often
DB_LOCK_WAIT_KEYS = ("transactions", "lock_wait_ms_total", "lock_wait_ms_max", "lock_waits_over_100ms",
                     "lock_hold_ms_max", "lock_holds_over_100ms")
DISCOVERY_KV = "discovery.last_run"  # catalog kv key a discovery run may record its summary under (JSON)
GB = 1_000_000_000
HOUR_MS = 3_600_000
DAY_MS = 86_400_000


def observe_dir(data_dir: str | os.PathLike[str]) -> Path:
    return Path(data_dir) / OBSERVE_DIRNAME


# ------------------------------------------------------------------------------------- files


def write_json_atomic(path: str | os.PathLike[str], data: Any) -> None:
    """Write ``data`` as JSON to a temp file next to ``path``, then rename it over ``path``: a
    reader sees the old file or the new one, never a partial one."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    text = json.dumps(data, indent=1, sort_keys=False, default=_json_default, allow_nan=False)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    try:
        with open(tmp, "w", encoding="utf-8") as f:
            f.write(text + "\n")
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
    except BaseException:
        with contextlib.suppress(OSError):
            tmp.unlink()
        raise


def read_json(path: str | os.PathLike[str]) -> dict[str, Any] | None:
    """The JSON object in ``path``; None when it is missing, unreadable or not an object."""
    try:
        data = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    return data if isinstance(data, dict) else None


def pid_alive(pid: Any) -> bool:
    """Whether a process with this pid exists on this machine."""
    if not isinstance(pid, int) or isinstance(pid, bool) or pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True  # it exists, owned by someone else
    except OSError:
        return False
    return True


def _json_default(value: Any) -> Any:
    if is_dataclass(value) and not isinstance(value, type):
        return asdict(value)
    if isinstance(value, set | frozenset | tuple):
        return list(value)
    return repr(value)


def clean(value: Any, depth: int = 0) -> Any:
    """A JSON-ready deep copy: non-finite floats become None, sets and tuples lists, other
    objects (dataclasses aside) their repr. Run on the loop, so the worker thread never reads an
    object the loop changes."""
    if value is None or isinstance(value, bool | int | str):
        return value
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if depth > 20:
        return repr(value)
    if isinstance(value, Mapping):
        return {str(k): clean(v, depth + 1) for k, v in list(value.items())}
    if isinstance(value, list | tuple | set | frozenset):
        return [clean(v, depth + 1) for v in list(value)]
    if is_dataclass(value) and not isinstance(value, type):
        return clean(asdict(value), depth + 1)
    return repr(value)


def git_commit(start: Path | None = None) -> str | None:
    """The commit checked out where the code runs from (``.git`` read directly, worktrees
    included); None when it is not a git checkout."""
    try:
        here = (start or Path(__file__)).resolve()
        for d in [here, *here.parents]:
            dot = d / ".git"
            if dot.is_file():
                text = dot.read_text().strip()
                if not text.startswith("gitdir:"):
                    return None
                gitdir = (d / text.split(":", 1)[1].strip()).resolve()
                break
            if dot.is_dir():
                gitdir = dot
                break
        else:
            return None
        head = (gitdir / "HEAD").read_text().strip()
        if not head.startswith("ref:"):
            return head or None
        ref = head.split(":", 1)[1].strip()
        common = gitdir
        if (gitdir / "commondir").is_file():
            common = (gitdir / (gitdir / "commondir").read_text().strip()).resolve()
        for base in (gitdir, common):
            if (base / ref).is_file():
                return (base / ref).read_text().strip() or None
        packed = common / "packed-refs"
        if packed.is_file():
            for line in packed.read_text().splitlines():
                parts = line.split()
                if len(parts) == 2 and parts[1] == ref:
                    return parts[0]
    except OSError:
        return None
    return None


# ------------------------------------------------------------------------------------- reading


PAUSE_REASON = "pause"  # a stop the operator asked for (control action "pause"): session end, windows, coverage


RELOAD_HOLD_FILENAME = "reload_hold.json"  # in <data_dir>/observe: the reload hold (apab daily writes it)


def reload_hold_path(data_dir: str | os.PathLike[str]) -> Path:
    return observe_dir(data_dir) / RELOAD_HOLD_FILENAME


DAILY_LOCK_FILENAME = "daily.lock"  # in general.data_dir: held by a running `apab daily` (apab.daily)
HOLDER_GONE = "holder_gone"  # a hold file nobody stands behind (reload_hold_state)


def lock_held(path: Path) -> bool | None:
    """Whether another process holds the ``flock`` of ``path`` (the monitor lock, the daily lock).
    A shared lock is tried and released at once (never the exclusive one the holders take); the
    file is not created. None where flock does not exist or the file cannot be opened."""
    if fcntl is None:
        return None
    if not path.is_file():
        return False
    try:
        fd = os.open(path, os.O_RDONLY)
    except OSError:
        return None
    try:
        fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
    except BlockingIOError:
        return True
    except OSError:
        return None
    else:
        fcntl.flock(fd, fcntl.LOCK_UN)
        return False
    finally:
        os.close(fd)


def _lock_pid(path: Path) -> int | None:
    """The pid a lock file names (``DiscoveryLock`` writes its holder's pid), None when unknown."""
    try:
        text = path.read_text(encoding="ascii", errors="replace").strip()
    except OSError:
        return None
    return int(text) if text.isdigit() else None


def reload_hold_holder_gone(hold: Mapping[str, Any], data_dir: str | os.PathLike[str], *,
                            alive: Callable[[Any], bool] = pid_alive,
                            held: Callable[[Path], bool | None] = lock_held) -> bool:
    """Whether nobody stands behind a hold: ``apab daily`` takes ``<data_dir>/daily.lock`` before
    it writes the hold and keeps it until the file is gone, so the hold's ``pid`` must be a live
    process AND hold that lock. Void when the pid is not alive, when no process holds the lock (a
    pid reused by another program), or when the lock names another pid (a later job that writes
    no hold of its own, e.g. ``--only ship``). Where flock does not exist: the pid alone."""
    pid = hold.get("pid")
    if pid is not None and not alive(pid):
        return True
    lock = Path(data_dir) / DAILY_LOCK_FILENAME
    taken = held(lock)
    if taken is None:
        return False  # no way to tell: the hold stands (until_ms ends it)
    if not taken:
        return True
    owner = _lock_pid(lock)
    return pid is not None and owner is not None and owner != pid


def reload_hold_state(data_dir: str | os.PathLike[str], now_ms: int, *,
                      alive: Callable[[Any], bool] = pid_alive,
                      held: Callable[[Path], bool | None] = lock_held) -> tuple[dict[str, Any] | None, str | None]:
    """(hold, void reason): the hold the file states at ``now_ms`` (:func:`read_reload_hold` with
    ``holder=False``), and None when it is in force or :data:`HOLDER_GONE` when nobody stands
    behind it (:func:`reload_hold_holder_gone`: the job was killed, crashed or its pid is
    reused). The coordinator and the doctor both decide by this. Never raises."""
    hold = read_reload_hold(data_dir, now_ms, holder=False)
    if hold is None:
        return None, None
    try:
        gone = reload_hold_holder_gone(hold, data_dir, alive=alive, held=held)
    except Exception:  # any doubt: the hold stands until its until_ms
        gone = False
    return hold, (HOLDER_GONE if gone else None)


def read_reload_hold(data_dir: str | os.PathLike[str], now_ms: int, *, holder: bool = True) -> dict[str, Any] | None:
    """The reload hold in force at ``now_ms``: ``{"by", "pid", "since_ms", "until_ms"}`` as
    ``apab daily`` wrote it, or None - no file, an unreadable or malformed one, one whose
    ``until_ms`` has passed (void: a job that died cannot hold the observer for ever), or (with
    ``holder``) one nobody stands behind (:func:`reload_hold_state`). Never raises: any doubt
    is no hold, and the reload runs as without one."""
    if holder:
        hold, void = reload_hold_state(data_dir, now_ms)
        return hold if void is None else None
    try:
        doc = json.loads(reload_hold_path(data_dir).read_text(encoding="utf-8"))
        until = doc["until_ms"]
        if not isinstance(until, int | float) or isinstance(until, bool) or until <= now_ms:
            return None
        since = doc.get("since_ms")
        pid = doc.get("pid")
        return {"by": str(doc.get("by") or "?"), "pid": pid if isinstance(pid, int) and not isinstance(pid, bool)
                else None, "since_ms": int(since) if isinstance(since, int | float) and not isinstance(since, bool)
                else None, "until_ms": int(until)}
    except Exception:
        return None


def reload_hold_line(held: Any) -> str | None:
    """The ``apab observe status`` line while the coordinator honours a hold (``universe.reloads.held``)."""
    if not isinstance(held, Mapping):
        return None
    by = "the daily job" if held.get("by") == "daily" else str(held.get("by") or "?")
    return (f"universe reload held by {by} since {_hhmm(held.get('since_ms'))} UTC, until at most "
            f"{_hhmm(held.get('until_ms'))} UTC (one reload follows when it ends)")


def control_doc(observe_path: Path) -> dict[str, Any] | None:
    """The supervisor's control file (``control.json``) as written by ``apab observe
    start|stop|restart|pause|resume``; None without one."""
    return read_json(Path(observe_path) / CONTROL_FILENAME)


def pause_of(control: Any) -> tuple[bool, int | None]:
    """(paused, until wall ms or None) as a control document asks (not paused: (False, None))."""
    if not isinstance(control, Mapping) or control.get("action") != "pause" or control.get("want") != "stopped":
        return False, None
    until = control.get("resume_at_ms")
    return True, int(until) if isinstance(until, int | float) and not isinstance(until, bool) else None


def pause_requested(observe_path: Path) -> bool:
    """The control file asks for a pause (``action`` pause, ``want`` stopped): a stop happening now
    is the operator's pause, recorded with the reason ``pause`` instead of ``stopped``."""
    doc = control_doc(observe_path)
    return isinstance(doc, dict) and doc.get("action") == "pause" and doc.get("want") == "stopped"


def supervisor_summary(observe_path: Path, *, alive: Callable[[Any], bool] = pid_alive) -> dict[str, Any] | None:
    """What ``supervisor.json`` says, with ``alive`` (its pid exists); None without the file."""
    sup = read_json(observe_path / SUPERVISOR_FILENAME)
    if sup is None:
        return None
    restarts = sup.get("restarts")
    return {"state": sup.get("state"), "pid": sup.get("pid"), "alive": alive(sup.get("pid")),
            "want": sup.get("want"), "child_pid": sup.get("child_pid"), "restart_count": sup.get("restart_count"),
            "last_reason": sup.get("last_reason"), "next_start_ms": sup.get("next_start_ms"),
            "heartbeat_ms": sup.get("heartbeat_ms"), "paused": bool(sup.get("paused")),
            "paused_until_ms": sup.get("paused_until_ms"),
            "last_restart": restarts[-1] if isinstance(restarts, list) and restarts else None}


def assess(status: Mapping[str, Any] | None, *, now_ms: int, alive: Callable[[Any], bool] = pid_alive,
           control: Mapping[str, Any] | None = None) -> dict[str, Any]:
    """``stale`` (heartbeat older than ``STALE_INTERVALS`` status intervals), ``alive`` (the pid
    exists), ``healthy`` and the exit code of ``apab observe status``: 0 healthy, 1 stale, dead,
    stopped, stopping or paused, 2 no status file. With the supervisor's ``control`` document:
    ``paused`` / ``paused_until_ms`` (the operator's pause: not a fault) and ``stopping`` ("stop
    requested" / "pause requested") while the observer is still alive after a stop was asked."""
    paused, until = pause_of(control)
    if status is None:
        out0: dict[str, Any] = {"stale": None, "alive": None, "healthy": False, "heartbeat_age_s": None, "exit_code": 2}
        if control is not None:
            out0.update(paused=paused, paused_until_ms=until)
        return out0
    proc = status.get("process") if isinstance(status.get("process"), Mapping) else {}
    hb = proc.get("heartbeat_ms")
    every = proc.get("status_every_s")
    every = float(every) if isinstance(every, int | float) and every > 0 else 5.0
    age_s = (now_ms - hb) / 1000.0 if isinstance(hb, int | float) else None
    stale = age_s is None or age_s > STALE_INTERVALS * every
    is_alive = alive(proc.get("pid"))
    healthy = is_alive and not stale and status.get("state") != "stopped"
    out = {"stale": stale, "alive": is_alive, "healthy": healthy,
           "heartbeat_age_s": None if age_s is None else round(age_s, 1), "exit_code": 0 if healthy else 1}
    workers = status.get("workers")
    if isinstance(workers, list) and workers:  # worker processes: a coordinator alive with no worker working
        down = workers_down(workers, STALE_INTERVALS * every)  # is not an observer at work
        out["workers_down"] = down
        gaps = status.get("gaps") if isinstance(status.get("gaps"), Mapping) else {}
        starting = isinstance(gaps.get("open"), Mapping) and "startup" in gaps["open"]
        if len(down) == len(workers) and status.get("state") == "running" and not starting:
            out["healthy"], out["exit_code"] = False, 1
    if control is not None:  # (without the control document: no pause fields)
        out["paused"], out["paused_until_ms"] = paused, until
    if isinstance(control, Mapping) and control.get("want") == "stopped" and is_alive and status.get("state") != "stopped":
        out["stopping"] = "pause requested" if paused else "stop requested"  # (asked; not done yet)
        out["healthy"], out["exit_code"] = False, 1
    return out


def pause_words(until_ms: Any) -> str:
    """``until HH:MM UTC`` / ``until resumed``."""
    if isinstance(until_ms, int | float) and not isinstance(until_ms, bool):
        return time.strftime("until %H:%M UTC", time.gmtime(until_ms / 1000.0))
    return "until resumed"


def workers_down(workers: list[Any], stale_s: float) -> list[int]:
    """The indices of the worker processes (status.json ``workers``) that are not at work: not
    alive, not running, or with a heartbeat older than ``stale_s``."""
    down = []
    for x in workers:
        if not isinstance(x, Mapping):
            continue
        age = x.get("heartbeat_age_s")
        if (not x.get("alive") or x.get("state") != "running" or not isinstance(age, int | float)
                or age > stale_s):
            down.append(x.get("index"))
    return down


def _age(seconds: Any) -> str:
    if not isinstance(seconds, int | float):
        return "-"
    s = int(seconds)
    d, s = divmod(s, 86400)
    h, s = divmod(s, 3600)
    m, s = divmod(s, 60)
    return f"{d}d{h:02d}h" if d else (f"{h}h{m:02d}m" if h else (f"{m}m{s:02d}s" if m else f"{s}s"))


def _n(value: Any, spec: str = ",.0f") -> str:
    return format(value, spec) if isinstance(value, int | float) and not isinstance(value, bool) else "-"


def windows_line(w: Mapping[str, Any]) -> str:
    """The ``windows:`` line: each opportunity once first, then per relationship; without the
    distinct figures (an older observer) per relationship only."""
    rest = f"opened {_n(w.get('opened_last_hour'))} last hour, {_n(w.get('opened_last_day'))} last day"
    d, dp = w.get("distinct_now"), w.get("profit_distinct_usd")
    if not all(isinstance(v, int | float) and not isinstance(v, bool) for v in (d, dp)):
        return f"windows: {_n(w.get('open_now'))} open, ${_n(w.get('profit_now_usd'), ',.2f')} available now; {rest}"
    return (f"windows: {_n(d)} distinct opportunities open (${_n(dp, ',.2f')} available now, each counted once); "
            f"{_n(w.get('open_now'))} relationships with an open window (${_n(w.get('profit_now_usd'), ',.2f')} summed "
            f"over relationships, the same trade counted more than once); {rest}")


def core_line(core: Mapping[str, Any]) -> str:
    """``core: rust 0.1.0 (99.9% of the frames in the core)`` / ``core: python``, then which
    sockets read the feed when the status says (``; sockets rust (1 I/O thread(s), ...)``)."""
    sk = core.get("sockets") if isinstance(core.get("sockets"), Mapping) else None
    sockets = ""
    if sk:
        sockets = f"; sockets {sk.get('kind') or '?'}"
        if sk.get("kind") == "rust":
            dm = sk.get("drain_ms") if isinstance(sk.get("drain_ms"), Mapping) else {}
            sockets += (f" ({sk.get('io_threads')} I/O thread(s), drain p99 {dm.get('p99', '?')} ms,"
                        f" queue high {sk.get('queue_high_frames', '?')} frames)")
    ev = core.get("eval") if isinstance(core.get("eval"), Mapping) else None
    if ev and ev.get("kind") == "rust":
        sockets += f"; eval rust ({_n(ev.get('calls'))} evaluations, {_n(ev.get('unchanged_calls'))} skip tests)"
    kind = core.get("kind")
    if kind != "rust":
        return f"core: {kind or '?'} (observe.core = {core.get('setting') or '?'}){sockets}"
    n, refused = core.get("frames_core") or 0, core.get("frames_refused") or 0
    share = f", {100.0 * n / (n + refused):.1f}% of the frames in the core" if n + refused else ""
    return f"core: rust {core.get('version')} (observe.core = {core.get('setting') or '?'}{share}){sockets}"


def render(status: Mapping[str, Any] | None, verdict: Mapping[str, Any], supervisor: Mapping[str, Any] | None,
           path: Path, judge_open: Mapping[str, Any] | None = None) -> list[str]:
    """The human screen of ``apab observe status`` (about 25 lines). ``judge_open``: the view of
    :func:`judge_open_view` (one line before the supervisor's; none when None)."""
    lines: list[str] = []
    if status is None:
        lines.append(f"no status file at {path}: the observer has not run here (or not since this version)")
        if verdict.get("paused"):
            lines.append(f"observer: PAUSED by the operator {pause_words(verdict.get('paused_until_ms'))} (not a fault)")
    else:
        p = _section(status, "process")
        word = "HEALTHY" if verdict.get("healthy") else (
            "STALE" if verdict.get("stale") else "NO WORKER AT WORK" if verdict.get("alive") and verdict.get(
                "workers_down") else "NOT RUNNING")
        if verdict.get("alive") is False:
            word = "DEAD" if status.get("state") != "stopped" else "STOPPED"
        if verdict.get("stopping"):
            word = f"STOPPING ({verdict['stopping']})"
        elif verdict.get("paused") and not verdict.get("healthy"):
            word = f"PAUSED by the operator {pause_words(verdict.get('paused_until_ms'))} (not a fault)"
        lines.append(f"observer: {word}  state={status.get('state')} pid={p.get('pid')} "
                     f"{'alive' if verdict.get('alive') else 'not running'}  up {_age(p.get('uptime_s'))}  "
                     f"heartbeat {_age(verdict.get('heartbeat_age_s'))} ago  host={p.get('host')}")
        if p.get("end_reason"):
            lines.append(f"  ended: {p.get('end_reason')}")
        lines.append(f"  version {p.get('version')} commit {str(p.get('git_commit') or '-')[:12]} "
                     f"python {p.get('python')}  session {p.get('session_id')}")
        lines.extend(cpu_lines(p, status.get("workers")))
        f = _section(status, "feed")
        fs = f.get("stats") if isinstance(f.get("stats"), Mapping) else {}
        lines.append(f"feed: {fs.get('connected', '?')}/{fs.get('connections', '?')} connections, tokens "
                     f"{_n(f.get('tokens_subscribed'))} subscribed / {_n(f.get('tokens_usable'))} usable, "
                     f"reconnects {_n(fs.get('reconnects'))}")
        lines.extend(refusal_lines(fs))
        core = f.get("core") if isinstance(f.get("core"), Mapping) else None
        if core:
            lines.append(core_line(core))
        u = _section(status, "universe")
        share = u.get("share_tracked")
        now_open = u if u.get("share_tracked_open") is not None else open_universe(u)
        if now_open["share_tracked_open"] is not None:  # of what can be watched now; the ended ones said apart
            lines.append(f"universe: {_n(u.get('relationships_tracked'))} of {_n(now_open['relationships_open'])} "
                         f"relationships with markets open for trading tracked ({_n(now_open['share_tracked_open'] * 100, '.1f')}%); "
                         f"{_n(now_open['relationships_ended'])} more in the catalog have ended (markets closed, resolved or "
                         f"in resolution: not watched, kept for the study); panel {_n(u.get('relationships_in_panel'))}, "
                         f"tokens {_n(u.get('tokens_tracked'))}")
        else:
            lines.append(f"universe: {_n(u.get('relationships_tracked'))} of {_n(u.get('relationships_total'))} "
                         f"relationships tracked ({_n(share * 100 if isinstance(share, int | float) else None, '.1f')}%), "
                         f"panel {_n(u.get('relationships_in_panel'))}, tokens {_n(u.get('tokens_tracked'))}")
        held = reload_hold_line(_section(u, "reloads").get("held"))
        if held:
            lines.append(held)
        w = _section(status, "windows")
        lines.append(windows_line(w))
        top = status.get("top")
        if isinstance(top, list) and top:
            lines.append("top:")
            for t in top[:5]:
                if isinstance(t, Mapping):
                    lines.append(f"  {str(t.get('id'))[:28]:28} {str(t.get('kind'))[:16]:16} gap {_n(t.get('gap'), '+.4f')}"
                                 f" profit ${_n(t.get('profit'), ',.2f')} age {_age(t.get('age_s'))}"
                                 f"  {str(t.get('label') or '')[:40]}")
        jobs = _section(status, "jobs")
        bad = {k: v for k, v in jobs.items() if isinstance(v, Mapping) and v.get("state") not in ("running", None)}
        restarts = sum(int(v.get("restarts") or 0) for v in jobs.values() if isinstance(v, Mapping))
        lines.append(f"jobs: {len(jobs)} ({restarts} restart(s))" + ("" if not bad else "; " + ", ".join(
            f"{k} {v.get('state')} ({v.get('last_error')})" for k, v in sorted(bad.items()))))
        s = _section(status, "storage")
        growth = s.get("observe_db_growth_mb_per_day")
        det = s.get("detail") if isinstance(s.get("detail"), Mapping) else {}
        lines.append(f"storage: observe.db {_n(_gb(s.get('observe_db_bytes')), '.2f')} GB"
                     + (f" ({_n(_gb(s.get('observe_db_used_bytes')), '.2f')} GB in use)"
                        if s.get("observe_db_used_bytes") is not None else "")
                     + (f" (+{growth / 1000.0:.2f} GB/day, {s.get('observe_db_growth_basis')})"
                        if isinstance(growth, int | float) else "")
                     + (f"; detail from {det.get('held_from_day')}, {len(det.get('rolled_off_days') or [])} day(s) "
                        f"rolled off, {len(det.get('waiting_ship') or [])} file(s) wait for a ship" if det else "")
                     + (f"; OVER observe.max_db_gb: NOT WRITING detail (tier {s.get('observe_db_drop_tier')})"
                        if s.get("observe_db_drop_tier") else "")
                     + f", archive {_n(s.get('archive_gb'), '.2f')} GB, free {_n(s.get('free_disk_gb'), '.1f')} GB"
                     + (" (archive guard PAUSED)" if _section(s, "archive_guard").get("paused") else ""))
        g = _section(status, "gaps")
        open_gaps = g.get("open") if isinstance(g.get("open"), Mapping) else {}
        lines.append("gaps open: " + (", ".join(sorted(open_gaps)) or "none")
                     + f"; lag p95 {_n(g.get('lag_p95_ms'), '.0f')} ms")
        conns = fs.get("connections")
        if isinstance(conns, int) and conns > 0 and fs.get("connected") == 0:  # the internet is gone (or the feed)
            since = _section(open_gaps, "feed_down").get("since_ms") if isinstance(open_gaps, Mapping) else None
            when = time.strftime("since %H:%M UTC", time.gmtime(since / 1000.0)) if isinstance(
                since, int | float) else "now"
            lines.append(f"network: NONE {when} (every connection down: the observer waits and reconnects by "
                         "itself, an attempt per connection at least every 30 s; not a fault of the observer)")
        workers = status.get("workers")
        if isinstance(workers, list) and workers:  # observe.workers >= 2: one line for all of them
            down = verdict.get("workers_down") or []
            lines.append(f"workers: {len(workers)}" + (f" (NOT AT WORK: {', '.join(f'w{i}' for i in down)})" if down else "")
                         + f", memory {_n(p.get('rss_mb_total'), ',.0f')} MB in total; " + "; ".join(
                f"w{x.get('index')} {x.get('state')} pid={x.get('pid')} {_n(x.get('relationships_tracked'))} rel "
                f"conn {_n(x.get('connected'))}/{_n(x.get('connections'))}"
                + (" REFUSED by the exchange " if x.get("refusal") == "refused" else " ")
                + f"lag p95 {_n(x.get('lag_p95_ms'), '.0f')} ms {_n(x.get('rss_mb'), ',.0f')} MB restarts {x.get('restarts')}"
                for x in workers if isinstance(x, Mapping)))
        st = _section(status, "stall")
        if st:  # the stall recorder (apab.observe.stall); with workers the worst worker
            hour = _section(st, "last_hour")
            causes = [c for c in st.get("causes") or [] if isinstance(c, Mapping)]
            lines.append(f"loop stalls: {_n(hour.get('count'))} in the last hour, worst {_n(hour.get('worst_ms'), '.0f')} ms"
                         + (f" (w{hour['worst_worker']})" if hour.get("worst_worker") is not None else "")
                         + "; causes: " + (", ".join(f"{c.get('cause')} x{c.get('n')} (worst {_n(c.get('worst_ms'), '.0f')}"
                                                     " ms)" for c in causes[:3]) or "none")
                         + _stall_states_text(st))
        lines.extend(controller_lines(_section(status, "controller")))
        if isinstance(status.get("discovery"), Mapping) and status.get("discovery"):
            lines.append(f"discovery: {json.dumps(status['discovery'], default=str)[:200]}")
        errors = [k for k, v in status.items() if isinstance(v, Mapping) and set(v) == {"error"}]
        if errors:
            lines.append("sections that failed: " + ", ".join(f"{k} ({status[k]['error']})" for k in errors))
    if judge_open is not None:
        lines.append(str(judge_open.get("line") or judge_open_line(judge_open)))
    if supervisor is None:
        lines.append("supervisor: none (start one with `apab observe supervise`)")
    else:
        last = supervisor.get("last_restart") or {}
        lines.append(f"supervisor: {supervisor.get('state')} pid={supervisor.get('pid')} "
                     f"{'alive' if supervisor.get('alive') else 'NOT RUNNING'} want={supervisor.get('want')} "
                     f"child={supervisor.get('child_pid')} restarts={supervisor.get('restart_count')}"
                     + (f" last: {last.get('reason')} (exit {last.get('exit_code')})" if last else ""))
    return lines


def cpu_lines(process: Mapping[str, Any], workers: Any) -> list[str]:
    """One ``cpu:`` line per process that has the CPU ledger: this one, then each worker's."""
    out = []
    cpu = process.get("cpu")
    if isinstance(cpu, Mapping):
        out += [x for x in (cpu_line(cpu), plan_line(cpu.get("plan"))) if x]
    for w in workers if isinstance(workers, list) else []:
        if isinstance(w, Mapping) and isinstance(w.get("cpu"), Mapping):
            i = w.get("index")
            out += [x for x in (cpu_line(w["cpu"], f"cpu w{i}"), plan_line(w["cpu"].get("plan"), f"plan w{i}")) if x]
    return out


def controller_lines(c: Mapping[str, Any]) -> list[str]:
    """The ``controller:`` line(s) of ``apab observe status``: in plain words what the load
    controller is doing and since when (each worker's with worker processes)."""
    if not c:
        return []
    if c.get("enabled") is False:
        return ["controller: off"]
    states = c.get("states") if isinstance(c.get("states"), Mapping) else None
    if states is None:  # one process
        return [f"controller: {c.get('level')} since {_hhmm(c.get('level_since_ms'))} UTC: {c.get('state') or '-'}"]
    since = c.get("since_ms") if isinstance(c.get("since_ms"), Mapping) else {}
    levels = c.get("levels") if isinstance(c.get("levels"), Mapping) else {}
    out = [f"controller: worst level {c.get('level')}"]
    for w in sorted(states, key=lambda x: int(x) if str(x).isdigit() else 0):
        out.append(f"  w{w} {levels.get(w)} since {_hhmm(since.get(w))} UTC: {states.get(w) or '-'}")
    return out


def _hhmm(ms: Any) -> str:
    return time.strftime("%H:%M", time.gmtime(ms / 1000.0)) if isinstance(ms, int | float) else "?"


def refusal_lines(stats: Mapping[str, Any]) -> list[str]:
    """The ``exchange:`` line of ``apab observe status`` when the exchange refuses (or refused)
    new connections (the feed's ``refusal``, :mod:`apab.polymarket.open_gate`). Not a fault of the
    observer and no reason for exit 1: the connections that are up keep working, the others are
    in a ``feed_down`` gap, and it recovers by itself (a restart would only open more)."""
    ref = stats.get("refusal") if isinstance(stats.get("refusal"), Mapping) else {}
    state = ref.get("state")
    up = f"{_n(stats.get('connected'))} of {_n(stats.get('connections'))} connections up"
    if state == "refused":
        return [f"exchange: the exchange refuses new connections (HTTP {ref.get('status') or '?'}) since "
                f"{_hhmm(ref.get('since_ms'))} UTC; {up}; next try {_hhmm(ref.get('next_try_ms'))} UTC "
                f"({_n(ref.get('refusals'))} refusal(s), {_n(ref.get('tries'))} tr{'y' if ref.get('tries') == 1 else 'ies'}; "
                "not a fault: no connection retries by itself, one try per wait for all processes; it recovers by itself)"]
    if state == "recovering":
        return [f"exchange: accepts connections again since {_hhmm(ref.get('resumed_ms'))} UTC, opening at "
                f"{_n(ref.get('pace_per_s'), '.2f')} per second until the pace has recovered (refused since "
                f"{_hhmm(ref.get('since_ms'))} UTC, {_n(ref.get('refusals'))} refusal(s)); {up}"]
    return []


def _section(status: Mapping[str, Any], name: str) -> Mapping[str, Any]:
    value = status.get(name)
    return value if isinstance(value, Mapping) else {}


def _gb(value: Any) -> float | None:
    return value / GB if isinstance(value, int | float) else None


# ------------------------------------------------------------------------------------- writing


class StatusPublisher:
    """The status file job of the observe runtime: every ``every_s``, the loop providers'
    sections (cleaned on the loop), then the thread providers and the atomic write in a worker
    thread. Started before the universe loads and stopped after the session closed, it is the
    process heartbeat; it never raises (failures are logged and shown in its job entry)."""

    def __init__(self, rt: Any, path: Path, *, every_s: float, wall_ms: Callable[[], int],
                 clock: Callable[[], float] = time.monotonic, sleep: Callable[[float], Any] = asyncio.sleep):
        self.rt = rt
        self.path = Path(path)
        self.every_s = float(every_s)
        self._wall_ms = wall_ms
        self._clock = clock
        self._sleep = sleep
        self.final_state: str | None = None
        self.writes = 0
        self.errors = 0
        self.last_error: str | None = None
        self.last_run_ms: int | None = None
        self.last_duration_s: float | None = None
        self.started_ms = wall_ms()
        self.started_mono = clock()
        self.git_commit = git_commit()
        self._opened: deque[tuple[int, float]] = deque()  # (wall ms, observer windows_opened) over a day
        self._write_lock = threading.Lock()

    def state(self) -> str:
        if self.final_state is not None:
            return self.final_state
        rt = self.rt
        if getattr(rt, "_draining", False) or (getattr(rt, "_stop", None) is not None and rt._stop.is_set()):
            return "stopping"
        return "running" if getattr(rt, "jobs", None) else "starting"

    def snapshot(self) -> dict[str, Any]:
        """The document with the loop providers' sections (run on the event loop; timed: the CPU
        ledger's ``status`` section)."""
        started = time.perf_counter()
        now_ms = self._wall_ms()
        doc: dict[str, Any] = {"schema": SCHEMA, "state": self.state(), "written_ms": now_ms}
        for name, value in self.rt.collect_status(thread=False).items():
            try:
                doc[name] = clean(value)
            except Exception as exc:
                doc[name] = {"error": f"{type(exc).__name__}: {exc}"}
        proc = doc.get("process")
        if isinstance(proc, dict):
            proc["heartbeat_ms"] = now_ms
        LEDGER.add("status", time.perf_counter() - started)
        return doc

    def _complete_and_write(self, doc: dict[str, Any]) -> None:
        with self._write_lock:
            if self.final_state is not None and doc.get("state") != self.final_state:
                return  # a periodic write that finished after the final one
            for name, value in self.rt.collect_status(thread=True).items():
                doc[name] = clean(value)
            write_json_atomic(self.path, doc)

    def job_status(self) -> dict[str, Any]:
        return {"state": "running" if self.errors == 0 or self.last_error is None else "degraded",
                "started_ms": self.started_ms, "last_run_ms": self.last_run_ms,
                "last_duration_s": self.last_duration_s, "last_error": self.last_error, "restarts": 0,
                "writes": self.writes, "errors": self.errors}

    async def publish(self) -> bool:
        started = self._clock()
        try:
            doc = self.snapshot()
            await in_thread("status", self._complete_and_write, doc)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self._failed(exc)
            return False
        self._done(started)
        return True

    def write_now(self, state: str | None = None) -> bool:
        """Write synchronously (the final status at the end of the run)."""
        if state is not None:
            self.final_state = state
        started = self._clock()
        try:
            self._complete_and_write(self.snapshot())
        except Exception as exc:
            self._failed(exc)
            return False
        self._done(started)
        return True

    def _done(self, started: float) -> None:
        self.writes += 1
        self.last_error = None
        self.last_run_ms, self.last_duration_s = self._wall_ms(), self._clock() - started

    def _failed(self, exc: BaseException) -> None:
        self.errors += 1
        self.last_error = f"{type(exc).__name__}: {exc}"[:500]
        if self.errors <= 3 or self.errors % 100 == 0:
            log.error("observe: could not write the status file %s (%d time(s))", self.path, self.errors,
                      exc_info=exc, extra={"event": "status_write_failed", "path": str(self.path)})

    async def run(self) -> None:
        while True:
            await self.publish()
            await self._sleep(self.every_s)

    # ---------------------------------------------------------------- windows opened over time
    def opened_since(self, opened_total: float | None, now_ms: int) -> dict[str, Any]:
        """Windows opened in the last hour and day, from the observer's running count (this
        process only: ``since_ms`` is the oldest point used)."""
        if not isinstance(opened_total, int | float):
            return {"opened_last_hour": None, "opened_last_day": None, "opened_since_ms": None}
        q = self._opened
        if q and opened_total < q[-1][1]:  # a new observer: its count restarted
            q.clear()
        q.append((now_ms, float(opened_total)))
        while len(q) >= 2 and q[1][0] <= now_ms - DAY_MS:  # keep one point at or before the day's start
            q.popleft()

        def base(cutoff: int) -> float:
            if self.started_ms >= cutoff:
                return 0.0  # the whole process is in the period
            value = q[0][1]
            for t, v in q:
                if t > cutoff:
                    break
                value = v
            return value

        return {"opened_last_hour": opened_total - base(now_ms - HOUR_MS),
                "opened_last_day": opened_total - base(now_ms - DAY_MS),
                "opened_since_ms": max(self.started_ms, now_ms - DAY_MS)}


# ------------------------------------------------------------------------------------- providers


def register_observe_status(rt: Any, publisher: StatusPublisher) -> None:
    """The sections of the observe runtime's status file (docs/observe_status.md)."""
    archive_cache: dict[str, Any] = {}
    rt.register_status("process", lambda: process_section(rt, publisher))
    rt.register_status("feed", lambda: feed_section(rt))
    rt.register_status("universe", lambda: universe_section(rt))
    rt.register_status("windows", lambda: windows_section(rt, publisher))
    rt.register_status("top", lambda: top_section(rt))
    rt.register_status("jobs", lambda: {**rt.jobs_status(), "status_file": publisher.job_status()})
    rt.register_status("gaps", lambda: gaps_section(rt))
    rt.register_status("controller", lambda: controller_section(rt))
    stall = getattr(rt, "stall", None)
    if stall is not None and callable(getattr(stall, "status", None)):
        rt.register_status("stall", stall.status)  # the stall recorder (apab.observe.stall)
    rt.register_status("storage", lambda: storage_section(rt, archive_cache), thread=True)
    rt.register_status("discovery", lambda: discovery_section(rt), thread=True)


def process_section(rt: Any, publisher: StatusPublisher) -> dict[str, Any]:
    from apab import __version__  # noqa: PLC0415

    started = getattr(rt, "_started", None)
    started_ms = started[1] if isinstance(started, tuple) else publisher.started_ms
    now_ms = publisher._wall_ms()
    return {"pid": os.getpid(), "started_ms": started_ms, "heartbeat_ms": now_ms,
            "uptime_s": round(publisher._clock() - publisher.started_mono, 1), "version": __version__,
            "git_commit": publisher.git_commit, "python": platform.python_version(),
            "executable": sys.executable, "host": platform.node(), "platform": sys.platform,
            "status_every_s": publisher.every_s, "session_id": getattr(rt, "session_id", None),
            "end_reason": getattr(rt, "end_reason", None), "cpu_s": round(time.process_time(), 2), **memory_mb(),
            "evaluations": getattr(getattr(rt, "stats", None), "evaluations", None),
            "cpu": {**LEDGER.snapshot(archive_cpu_s=getattr(getattr(rt, "archive", None), "writer_cpu_s", None)),
                    "gap": _gap_costs(rt), "plan": _plan_costs(rt)}}


GAP_COUNTERS = ("evals", "eval_ms", "eval_skips", "quick_skips", "solves", "solver_memo_hits", "gaps", "gap_us")


def _gap_costs(rt: Any) -> dict[str, Any] | None:
    """``process.cpu.gap``: inside the ledger's ``evaluations`` section, what the gap function
    (``GapFunction.evaluate``: reading the costs and solving) took, in all and per solver shape
    (``gap_us_<shape>``, ``gaps_<shape>``, ``relationships_<shape>``), with the recorder's own
    evaluation counters. None without an observer."""
    counters = getattr(getattr(rt, "observer", None), "counters", None)
    if not callable(counters):
        return None
    try:
        c = counters()
    except Exception:
        return None
    return {k: round(v, 1) if isinstance(v, float) else v for k, v in c.items()
            if k in GAP_COUNTERS or k.startswith(("gap_us_", "gaps_", "relationships_"))}


def _plan_costs(rt: Any) -> dict[str, Any] | None:
    """``process.cpu.plan``: the plan solver's steps inside the ledger's ``evaluations``
    section and the relationships that cost most (:meth:`Observer.plan_costs`). None without an
    observer (or one without the accounting)."""
    fn = getattr(getattr(rt, "observer", None), "plan_costs", None)
    if not callable(fn):
        return None
    try:
        return fn()
    except Exception:
        return None


def plan_line(plan: Mapping[str, Any], label: str = "plan") -> str | None:
    """``plan: 20,240 solves (memo hits 31%), probe 412 s, ladders 80 s, token inputs 12 s, open/update
    5 s; LP 300 s, B&B 150 s; deferred 0; costliest <id> 81 s (window open)``; None without one."""
    if not isinstance(plan, Mapping) or not isinstance(plan.get("solves"), int | float):
        return None

    def sec(key: str) -> str:
        v = plan.get(key)
        return f"{v / 1000.0:,.0f} s" if isinstance(v, int | float) else "-"

    solves, hits = plan.get("solves") or 0, plan.get("memo_hits") or 0
    memo = f"{100.0 * hits / (solves + hits):.0f}%" if solves + hits else "-"
    opened = (plan.get("open_ms") or 0) + (plan.get("update_ms") or 0)
    text = (f"{label}: {solves:,.0f} solves (memo hits {memo}), probe {sec('probe_ms')}, ladders {sec('ladder_ms')}, "
            f"token inputs {sec('token_inputs_ms')}, open/update {opened / 1000.0:,.0f} s; LP {sec('lp_relax_ms')}, "
            f"B&B {sec('branch_bound_ms')}{', HiGHS 1 thread' if plan.get('highs_threads') == 1 else ''}; "
            f"deferred {plan.get('plan_deferred') or 0:,.0f}; fruitless {plan.get('fruitless_n') or 0:,.0f} "
            f"({sec('fruitless_ms')}), slow {plan.get('slow_solves') or 0:,.0f}"
            + (f", backed off {plan['probe_backed_off']:,.0f}" if plan.get("probe_backed_off") else "")
            + (f", waits broken {plan['probe_backoff_broken']:,.0f}" if plan.get("probe_backoff_broken") else "")
            + (f", ladders stretched {plan['ladders_stretched']:,.0f}" if plan.get("ladders_stretched") else ""))
    top = plan.get("top")
    if isinstance(top, list) and top and isinstance(top[0], Mapping):
        t = top[0]
        text += (f"; costliest {t.get('id')} {(t.get('ms') or 0) / 1000.0:,.0f} s"
                 + (" (window open)" if t.get("window_open") else ""))
    return text


_RUSAGE_INFO_V2 = 2
_libproc_handle: Any = None


def _libproc() -> Any:
    """macOS libproc (ctypes; loaded once). Raises when it cannot be loaded."""
    global _libproc_handle
    if _libproc_handle is None:
        import ctypes  # noqa: PLC0415
        import ctypes.util  # noqa: PLC0415

        lib = ctypes.CDLL(ctypes.util.find_library("proc") or "/usr/lib/libproc.dylib", use_errno=True)
        lib.proc_pid_rusage.argtypes = [ctypes.c_int, ctypes.c_int, ctypes.c_void_p]
        lib.proc_pid_rusage.restype = ctypes.c_int
        _libproc_handle = lib
    return _libproc_handle


def darwin_rss_bytes(pid: int | None = None, lib: Any = None) -> int | None:
    """Resident memory of ``pid`` (default this process) on macOS: ``proc_pid_rusage(pid,
    RUSAGE_INFO_V2)`` -> ``ri_resident_size``, through ctypes (no package, no subprocess). None on
    any failure; never raises."""
    return darwin_memory_bytes(pid, lib)[0]


def darwin_memory_bytes(pid: int | None = None, lib: Any = None) -> tuple[int | None, int | None]:
    """(resident, physical footprint) of ``pid`` on macOS (``ri_resident_size``,
    ``ri_phys_footprint``). The footprint is what the system counts against the process (Activity
    Monitor's "Memory"): compressed and swapped pages included, where the resident size leaves them
    out (rss 2.9-3.8 GB against a footprint of 6.8-8.1 GB on macOS in a trial). (None, None) on failure."""
    try:
        import ctypes  # noqa: PLC0415

        class RusageInfoV2(ctypes.Structure):  # <sys/resource.h> struct rusage_info_v2
            _fields_ = [("ri_uuid", ctypes.c_uint8 * 16)] + [(name, ctypes.c_uint64) for name in (
                "ri_user_time", "ri_system_time", "ri_pkg_idle_wkups", "ri_interrupt_wkups", "ri_pageins",
                "ri_wired_size", "ri_resident_size", "ri_phys_footprint", "ri_proc_start_abstime",
                "ri_proc_exit_abstime", "ri_child_user_time", "ri_child_system_time", "ri_child_pkg_idle_wkups",
                "ri_child_interrupt_wkups", "ri_child_pageins", "ri_child_elapsed_abstime", "ri_diskio_bytesread",
                "ri_diskio_byteswritten")]

        info = RusageInfoV2()
        lib = lib if lib is not None else _libproc()
        rc = lib.proc_pid_rusage(int(os.getpid() if pid is None else pid), _RUSAGE_INFO_V2, ctypes.byref(info))
        if rc != 0:
            return None, None
        size, foot = int(info.ri_resident_size), int(info.ri_phys_footprint)
        return (size if size > 0 else None), (foot if foot > 0 else None)
    except Exception:
        return None, None


def memory_mb() -> dict[str, float | None]:
    """``rss_mb``: resident memory now (Linux: /proc; macOS: libproc through ctypes; None
    elsewhere), ``peak_rss_mb``: the peak so far (getrusage: kilobytes on Linux, bytes on macOS) - a
    run of weeks must stay flat."""
    out: dict[str, float | None] = {"rss_mb": None, "peak_rss_mb": None, "footprint_mb": None}
    try:
        with open("/proc/self/statm") as fh:
            out["rss_mb"] = round(int(fh.read().split()[1]) * os.sysconf("SC_PAGE_SIZE") / 1e6, 1)
    except (OSError, ValueError, IndexError, AttributeError):
        pass
    if out["rss_mb"] is None and sys.platform == "darwin":
        rss, foot = darwin_memory_bytes()
        out["rss_mb"] = round(rss / 1e6, 1) if rss is not None else None
        out["footprint_mb"] = round(foot / 1e6, 1) if foot is not None else None  # what the guards use there
    try:
        import resource  # noqa: PLC0415 - not on Windows

        peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        out["peak_rss_mb"] = round(peak / 1e6 if sys.platform == "darwin" else peak * 1024 / 1e6, 1)  # MB like rss_mb
    except (ImportError, OSError):
        pass
    return out


def guarded_mb(proc: Mapping[str, Any]) -> Any:
    """The memory the guards hold against their limits: the footprint where the system gives
    it (macOS), else the resident size."""
    foot = proc.get("footprint_mb")
    return foot if isinstance(foot, int | float) and foot > 0 else proc.get("rss_mb")


def feed_section(rt: Any) -> dict[str, Any]:
    """``MarketFeed.stats()`` passed through as ``stats`` (its keys belong to the feed), with
    tokens subscribed and usable (subscribed minus the feed's ``dirty`` count when it gives one)."""
    feed = getattr(rt, "feed", None)
    stats: dict[str, Any] | None = None
    if feed is not None:
        stats = dict(feed.stats())
    subscribed = len(getattr(rt, "subscribed", ()) or ())
    dirty = stats.get("dirty") if stats else None
    assets = stats.get("assets", subscribed) if stats else None
    usable = (assets - dirty) if isinstance(dirty, int) and isinstance(assets, int) else None
    store = getattr(feed, "store", None)
    mirrors = store.mirrors() if usable is not None and callable(getattr(store, "mirrors", None)) else None
    if mirrors:  # single_token_per_market: a derived book is usable when its source is (not on the wire)
        usable += sum(1 for t in mirrors if not store.is_dirty(t))
    pm = getattr(getattr(rt, "settings", None), "polymarket", None)
    from apab.polymarket.books_core import core_info  # noqa: PLC0415

    return {"tokens_subscribed": subscribed, "tokens_usable": usable, "stats": stats,
            # the book store in use (observe.core): "rust" (the compiled core) or "python"
            "core": _core_with_sockets(core_info(store if store is not None else getattr(rt, "store", None)), feed),
            # the connection budget of one address (apab observe doctor, check "connections")
            "connections_planned": stats.get("connections") if stats else None,
            "connections_open": stats.get("connected") if stats else None,
            "connection_budget": getattr(pm, "ws_max_connections", None)}


def _core_with_sockets(core: dict[str, Any], feed: Any) -> dict[str, Any]:
    """``feed.core`` with ``sockets``: which sockets the feed reads with (observe.core_sockets),
    and ``eval``: whether the evaluations' cost reading runs in the core (observe.core_eval)."""
    from apab.observe.gap import core_eval_info  # noqa: PLC0415
    from apab.polymarket.core_sockets import sockets_info  # noqa: PLC0415

    sk = sockets_info(feed)
    if sk is not None:
        core["sockets"] = sk
    core["eval"] = core_eval_info(getattr(feed, "store", None))
    return core


ENDED_SKIPS = ("no_tradeable", "event_closed")  # too few member markets open for trading / the partition's event closed


def open_universe(u: Mapping[str, Any]) -> dict[str, Any]:
    """What can be watched NOW, from a universe section: ``relationships_total`` counts every
    relationship of the catalog in ``observe.statuses``, also the ones whose markets have closed,
    resolved or wait for their resolution (they stay in the catalog: the recorded windows and the
    study refer to them), so ``share_tracked`` falls every day of a long run although nothing is
    left out. ``relationships_open`` leaves those out, ``share_tracked_open`` is the share of it
    that is tracked (under 1: the budget, the liquidity floor, or the controller set some aside)."""
    total, tracked = u.get("relationships_total"), u.get("relationships_tracked")
    skipped = u.get("skipped") if isinstance(u.get("skipped"), Mapping) else None
    if not isinstance(total, int) or skipped is None:
        return {"relationships_ended": None, "relationships_open": None, "share_tracked_open": None}
    ended = sum(int(skipped.get(k) or 0) for k in ENDED_SKIPS)
    is_open = max(0, total - ended)
    share = min(1.0, (tracked or 0) / is_open) if is_open > 0 and isinstance(tracked, int) else None
    return {"relationships_ended": ended, "relationships_open": is_open, "share_tracked_open": share}


def universe_section(rt: Any) -> dict[str, Any]:
    u = getattr(rt, "universe", None)
    tracked = len(getattr(rt, "evaluators", {}) or {})
    counts = u.counts() if u is not None else {}
    total = getattr(u, "candidates", None) if u is not None else None
    panel = counts.get("panel") if isinstance(counts, Mapping) else None
    skipped = counts.get("skipped") if isinstance(counts, Mapping) else None
    return {"relationships_total": total, "relationships_tracked": tracked,
            **open_universe({"relationships_total": total, "relationships_tracked": tracked, "skipped": skipped}),
            "relationships_in_panel": panel.get("tracked") if isinstance(panel, Mapping) else None,
            "panel": panel, "tokens_tracked": len(getattr(rt, "subscribed", ()) or ()),
            "share_tracked": tracked / total if isinstance(total, int) and total > 0 else None,
            "markets": getattr(rt, "markets_observed", None),
            "skipped": counts.get("skipped") if isinstance(counts, Mapping) else None,
            # reloads that rebuilt the universe / found its inputs unchanged, and why the last rebuilt
            "reloads": {**dict(getattr(rt, "reload_counts", None) or {}),
                        "last_reason": getattr(rt, "reload_last_reason", None),
                        "offset_s": getattr(rt, "reload_offset_s", None)}}


def _open_windows(observer: Any) -> Mapping[str, Any]:
    # The recorder keeps its open windows in ``_windows`` (relationship -> window with ``last`` =
    # (cost, payout, profit, roi, book age) and ``opened_ms``); read-only, on the event loop.
    ws = getattr(observer, "_windows", None)
    return ws if isinstance(ws, Mapping) else {}


def _window_profit(w: Any) -> float | None:
    last = getattr(w, "last", None)
    if isinstance(last, tuple) and len(last) >= 3 and isinstance(last[2], int | float) and math.isfinite(last[2]):
        return float(last[2])
    return None


@dataclass(frozen=True)
class OpportunityGroup:
    """Open windows that are one opportunity (:func:`opportunity_groups`)."""

    rep: str  # the representative: the largest current profit (ties: the smallest relationship id)
    members: tuple[str, ...]  # every relationship of the group, sorted
    profit: float | None  # the representative's current profit (None: no window of it has one)


def opportunity_groups(windows: Mapping[str, tuple[Iterable[str] | None, float | None]]) -> list[OpportunityGroup]:
    """The open windows (relationship -> (bought token ids, current profit)) as opportunities,
    by the study's rule (docs/observe_estimators.md 6.3, here among windows open at once): two
    windows are the same opportunity when their baskets share a token (the same book, the same
    money); a group is a connected component; its profit is the largest of its windows', its
    representative that window (ties: the smallest relationship id). A window with no known
    basket is a group of its own. Largest profit first. Union-find over tokens: linear."""
    parent: dict[str, str] = {rid: rid for rid in windows}

    def find(x: str) -> str:
        root = x
        while parent[root] != root:
            root = parent[root]
        while parent[x] != root:
            parent[x], x = root, parent[x]
        return root

    owner: dict[str, str] = {}  # token -> a relationship buying it
    for rid, (tokens, _p) in windows.items():
        for t in tokens or ():
            other = owner.setdefault(str(t), rid)
            if other != rid:
                a, b = find(other), find(rid)
                if a != b:
                    parent[max(a, b)] = min(a, b)
    members: dict[str, list[str]] = {}
    for rid in windows:
        members.setdefault(find(rid), []).append(rid)

    def rank(rid: str) -> tuple[float, str]:
        p = windows[rid][1]
        return (-p if isinstance(p, int | float) and math.isfinite(p) else math.inf, rid)

    groups = []
    for rids in members.values():
        rep = min(rids, key=rank)
        p = windows[rep][1]
        groups.append(OpportunityGroup(rep, tuple(sorted(rids)),
                                       float(p) if isinstance(p, int | float) and math.isfinite(p) else None))
    groups.sort(key=lambda g: rank(g.rep))
    return groups


def _window_groups(ws: Mapping[str, Any]) -> list[OpportunityGroup] | None:
    # The recorder's window keeps its CURRENT basket in ``basket_tokens`` (sorted bought token ids;
    # the row's ``basket_sig`` is the opening one). Missing on any window (another recorder): None.
    baskets: dict[str, tuple[Iterable[str] | None, float | None]] = {}
    for rid, w in ws.items():
        tokens = getattr(w, "basket_tokens", None)
        if not isinstance(tokens, tuple | list | frozenset | set):
            return None
        baskets[str(rid)] = (tokens, _window_profit(w))
    return opportunity_groups(baskets)


def _distinct(ws: Mapping[str, Any], open_now: Any) -> tuple[int | None, float | None]:
    """``distinct_now`` and ``profit_distinct_usd``; (None, None) on any doubt, never an error
    (this runs at every status write: no log line either)."""
    try:
        if not ws:
            return (0, 0.0) if open_now == 0 else (None, None)
        groups = _window_groups(ws)
        if groups is None:
            return None, None
        return len(groups), round(sum(g.profit for g in groups if g.profit is not None), 4)
    except Exception:
        return None, None


def windows_section(rt: Any, publisher: StatusPublisher) -> dict[str, Any]:
    obs = getattr(rt, "observer", None)
    counters: Mapping[str, Any] = {}
    if obs is not None and callable(getattr(obs, "counters", None)):
        counters = obs.counters()
    ws = _open_windows(obs)
    profit = sum(p for w in ws.values() if (p := _window_profit(w)) is not None)
    open_now = len(ws) if ws else counters.get("windows_open")
    distinct, profit_distinct = _distinct(ws, open_now)
    # open_now / profit_now_usd: per relationship (an opportunity under several relationships
    # counts several times); distinct_now / profit_distinct_usd: each opportunity once
    return {"open_now": open_now, "profit_now_usd": round(profit, 4) if ws else (0.0 if open_now == 0 else None),
            "distinct_now": distinct, "profit_distinct_usd": profit_distinct,
            "opened_today_utc": counters.get("windows_today"), "opened_this_process": counters.get("windows_opened"),
            **publisher.opened_since(counters.get("windows_opened"), publisher._wall_ms())}


def top_section(rt: Any, n: int = TOP_N) -> list[dict[str, Any]]:
    """The ``n`` relationships of most interest now: open windows by current profit, then the
    smallest gaps (the recorder's latest gap per relationship)."""
    obs = getattr(rt, "observer", None)
    if obs is None:
        return []
    now_ms = rt._wall_ms()
    evaluators = getattr(rt, "evaluators", {}) or {}
    latest = getattr(obs, "_latest", None)  # relationship -> (Gap, wall ms) of its latest evaluation
    latest = latest if isinstance(latest, Mapping) else {}

    def head(rid: str) -> dict[str, Any]:
        ev = evaluators.get(rid)
        rel = getattr(ev, "rel", None)
        g = latest.get(rid)
        gap = getattr(g[0], "value", None) if isinstance(g, tuple) else None
        return {"id": rid, "kind": str(getattr(rel, "kind", "")) or None, "label": getattr(rel, "title", None),
                "gap": gap if isinstance(gap, int | float) and math.isfinite(gap) else None}

    ws = _open_windows(obs)
    try:  # the opportunity each open window belongs to; None: unknown, the rows without it
        groups = _window_groups(ws)
    except Exception:
        groups = None
    group_of = {rid: g for g in groups or () for rid in g.members}
    rows: list[dict[str, Any]] = []
    # by profit, ties by id: a group's representative comes before its tied members, so a member
    # in the list means its representative is too
    for rid, w in heapq.nsmallest(n, ws.items(), key=lambda kv: (-(_window_profit(kv[1]) or -math.inf), str(kv[0]))):
        last = getattr(w, "last", None)
        size = last[0] if isinstance(last, tuple) and last else None
        row = {**head(rid), "window_open": True, "profit": _window_profit(w), "size": size,
               "age_s": (now_ms - w.opened_ms) / 1000.0 if isinstance(getattr(w, "opened_ms", None), int) else None}
        g = group_of.get(str(rid))
        if g is not None:
            row["group"], row["group_size"] = g.rep, len(g.members)
            if g.rep == rid and len(g.members) > 1:  # the others, for the page's folded list
                row["group_others"] = [{"id": r, "label": head(r)["label"]} for r in g.members if r != rid][:GROUP_LIST_N]
        rows.append(row)
    if len(rows) < n:
        def gap_of(item: tuple[str, Any]) -> float:
            v = getattr(item[1][0], "value", None) if isinstance(item[1], tuple) else None
            return v if isinstance(v, int | float) and math.isfinite(v) else math.inf

        limits = _window_limits(rt, obs)
        books = getattr(rt, "store", None)
        for rid, (g, at_ms) in heapq.nsmallest(n - len(rows), ((r, v) for r, v in latest.items() if r not in ws),
                                               key=gap_of):
            if not math.isfinite(gap_of((rid, (g, at_ms)))):
                break
            try:
                why = why_no_window(g, evaluators.get(rid), books, **limits)
            except Exception:  # a reason is a hint: never lose the ranking for it
                why = None
            rows.append({**head(rid), "window_open": False, "profit": None, "size": getattr(g, "size", None),
                         "age_s": (now_ms - at_ms) / 1000.0 if isinstance(at_ms, int) else None,
                         "why_no_window": why})
    return rows


# Why a relationship of the top list has no window (``why_no_window``). A window opens at the
# first evaluation whose RELAXED plan at observe.probe_budget_usd exists (apab.observe.recorder):
# the solver needs, per leg, at least the market's minimum order size and the minimum buy
# notional, and a guaranteed profit of at least the relaxed min_profit_usd with every leg filled
# at its limit price. The gap is cheaper: the top-of-book cost of the cheapest covering basket
# per 1 USDC of payout, with no minimum size. So a small negative gap with no window is expected
# when the top level is too thin; there is no debounce between the gap and the window decision
# (both come from the same evaluation).
NOT_PROFITABLE = "not_profitable"
BELOW_MIN_PROFIT = "below_min_profit"
BELOW_MIN_SIZE = "below_min_size"
UNUSABLE_BOOKS = "unusable_books"
MARKET_EXCLUDED = "market_excluded"
NO_PLAN = "no_plan"


def _window_limits(rt: Any, observer: Any) -> dict[str, float]:
    """The thresholds of a window opening: the relaxed min_profit_usd (the observer's), the
    minimum buy notional and the book freshness of the strategy."""
    settings = getattr(rt, "settings", None)
    strat = getattr(settings, "strategy", None)
    relaxed = getattr(getattr(observer, "_relaxed", None), "strategy", None)
    return {"min_profit": float(getattr(relaxed, "min_profit_usd", 0.001)),
            "min_notional": float(getattr(strat, "min_buy_notional_usd", 1.0)),
            "max_age_ms": float(getattr(strat, "max_book_age_ms", 3000.0))}


def _best_ask(book: Any) -> float | None:
    best = None
    for lv in getattr(book, "asks", ()) or ():
        p, size = getattr(lv, "price", None), getattr(lv, "size", None)
        if isinstance(p, int | float) and isinstance(size, int | float) and 0.0 < p < 1.0 and size > 0.0:
            best = p if best is None or p < best else best
    return best


def why_no_window(gap: Any, ev: Any, books: Any, *, min_profit: float, min_notional: float,
                  max_age_ms: float) -> str | None:
    """The first reason, in this order, why the top-of-book ``gap`` of a relationship without a
    window opened none: ``not_profitable`` (gap >= 0), ``unusable_books`` (a basket book is not
    fresh now), ``market_excluded`` (a basket market is not tradeable or has a taker delay: the
    solver leaves it out), ``below_min_profit`` (-gap x size below the relaxed minimum profit),
    ``below_min_size`` (the top-of-book size is below a leg's minimum order size, or a leg's
    notional at that size below the minimum buy notional), else ``no_plan`` (the solver found no
    basket anyway: the fee bound at limit prices, inconsistent books). None without a gap. The
    size test is per payout unit (exact when each leg holds one share per unit)."""
    value = getattr(gap, "value", None)
    if not isinstance(value, int | float) or math.isnan(value):
        return None
    if value >= 0:
        return NOT_PROFITABLE
    size = float(getattr(gap, "size", 0.0) or 0.0)
    basket = tuple(getattr(gap, "basket", ()) or ())
    markets = {}
    for m in (getattr(ev, "markets", None) or {}).values():
        for t in (getattr(m, "yes_token_id", None), getattr(m, "no_token_id", None)):
            if t:
                markets[t] = m
    fresh: dict[str, Any] = {}
    get_fresh = getattr(books, "get_fresh", None)
    if callable(get_fresh):
        for t in basket:
            fresh[t] = get_fresh(t, max_age_ms)
            if fresh[t] is None:
                return UNUSABLE_BOOKS
    for t in basket:
        m = markets.get(t)
        if m is not None and (not getattr(m, "tradeable", True) or getattr(m, "taker_delay_ms", 0)):
            return MARKET_EXCLUDED
    if -value * size < min_profit:
        return BELOW_MIN_PROFIT
    for t in basket:
        m, book = markets.get(t), fresh.get(t)
        need = max(float(getattr(m, "min_order_size", 0.0) or 0.0), float(getattr(book, "min_order_size", 0.0) or 0.0))
        if size < need:
            return BELOW_MIN_SIZE
        price = _best_ask(book)
        if price is not None and size * price < min_notional:
            return BELOW_MIN_SIZE
    return NO_PLAN


def gaps_section(rt: Any) -> dict[str, Any]:
    open_gaps: dict[str, Any] = {}
    detail = getattr(rt, "_gap_detail", {}) or {}
    since = getattr(rt, "_gap_started", {}) or {}
    for kind in sorted(getattr(rt, "_gaps", {}) or {}):
        open_gaps[kind] = {"since_ms": since.get(kind), "detail": dict(detail.get(kind) or {})}
    load = getattr(rt, "load", None)
    p50 = p95 = None
    if load is not None and callable(getattr(load, "current_lag", None)):
        p50, p95, _ = load.current_lag()
    return {"open": open_gaps, "counts": dict(getattr(rt, "gap_counts", {}) or {}),
            "lag_p50_ms": None if p50 is None else round(p50 * 1000.0, 1),
            "lag_p95_ms": None if p95 is None else round(p95 * 1000.0, 1)}


def controller_section(rt: Any) -> Any:
    fn = getattr(rt, "controller_status", None)
    return fn() if callable(fn) else None


def _dir_bytes(root: Path) -> int:
    total = 0
    stack = [root]
    while stack:
        try:
            entries = list(os.scandir(stack.pop()))
        except OSError:
            continue
        for e in entries:
            try:
                if e.is_dir(follow_symlinks=False):
                    stack.append(Path(e.path))
                elif e.is_file(follow_symlinks=False):
                    total += e.stat(follow_symlinks=False).st_size
            except OSError:
                continue
    return total


def storage_section(rt: Any, cache: dict[str, Any]) -> dict[str, Any]:
    """Worker thread: observe.db size, archive size (measured at most every
    ``ARCHIVE_SIZE_EVERY_S``), free disk, the archive guard's state when the runtime has one."""
    store = getattr(rt, "obs_store", None)
    db_bytes = used = None
    if store is not None and callable(getattr(store, "size_bytes", None)):
        db_bytes = int(store.size_bytes())
    if store is not None and callable(getattr(store, "used_bytes", None)):
        used = int(store.used_bytes())
    data_dir = Path(rt.settings.general.data_dir)
    out: dict[str, Any] = {"observe_db_bytes": db_bytes, "observe_db_used_bytes": used, "free_disk_gb": _free_gb(data_dir)}
    # the growth of the bytes IN USE: with the detail roll-off the pages it frees are reused,
    # so the file stops growing while the used bytes go up and down a day at a time
    out.update(db_growth(store, used if used is not None else db_bytes, cache))
    if store is not None:
        out["observe_db_drop_tier"] = getattr(store, "drop_tier", 0)
        out["detail"] = _detail_state(store, rt, cache)
    # waits for observe.db's write lock (with workers: K + 1 writers); else visible nowhere live
    counters = getattr(store, "counters", None)
    if callable(counters):
        n = counters()
        out["db_lock_waits"] = {k: n.get(k) for k in DB_LOCK_WAIT_KEYS}
    archive_dir = getattr(rt, "archive_dir", None)
    if archive_dir is not None:
        now = time.monotonic()
        if cache.get("at") is None or now - cache["at"] >= ARCHIVE_SIZE_EVERY_S:
            cache["at"], cache["bytes"] = now, _dir_bytes(Path(archive_dir))
        out["archive_gb"] = cache["bytes"] / GB
        out["archive_free_disk_gb"] = _free_gb(Path(archive_dir))
    else:
        out["archive_gb"] = None
    guard = getattr(rt, "archive_guard", None)
    state = getattr(guard, "state", None)
    out["archive_guard"] = state() if callable(state) else None
    return out


DETAIL_EVERY_S = 600.0  # the roll-off's state read at most this often (it scans the detail tables' times)


def _detail_state(store: Any, rt: Any, cache: dict[str, Any]) -> dict[str, Any] | None:
    """The detail roll-off: first UTC day held, days rolled off, files waiting for a ship."""
    now = time.monotonic()
    if cache.get("detail_at") is not None and now - cache["detail_at"] < DETAIL_EVERY_S:
        return cache.get("detail")
    cache["detail_at"] = now
    path = getattr(store, "path", None)
    if not path or path == ":memory:":
        return None
    try:
        from apab.observe.detail import status as detail_status  # noqa: PLC0415

        st = detail_status(path, getattr(rt, "archive_dir", None))
        cache["detail"] = {k: st[k] for k in ("held_from_day", "rolled_off_days", "waiting_ship", "waiting_ship_bytes",
                                              "waiting_delete", "last_export_ms", "last_delete_ms")}
    except Exception:  # noqa: BLE001 - a status never fails for this
        cache["detail"] = None
    return cache["detail"]


DB_GROWTH_SAMPLE_S = 600.0  # observe.db's size noted at most this often ...
DB_GROWTH_WINDOW_S = 86_400.0  # ... over this long (the growth per day: the slope over it)
DB_GROWTH_MIN_S = 3_600.0  # an hour at least, else the average since the first session


def db_growth(store: Any, db_bytes: int | None, cache: dict[str, Any], *, now: float | None = None) -> dict[str, Any]:
    """observe.db's growth per day: the slope of its size over the last day this process
    saw (sizes noted every :data:`DB_GROWTH_SAMPLE_S`), else, before an hour of them, its size
    over the time since the first session started (``obs_sessions``; an average that includes
    the start-up's rows). A delete does not shrink the file (SQLite reuses the pages):
    ``observe_db_free_bytes`` is the part of it free for reuse."""
    out: dict[str, Any] = {"observe_db_growth_mb_per_day": None, "observe_db_growth_basis": None,
                           "observe_db_free_bytes": None}
    if db_bytes is None:
        return out
    t = time.time() if now is None else float(now)
    hist = cache.setdefault("db_hist", deque())
    if not hist or t - hist[-1][0] >= DB_GROWTH_SAMPLE_S:
        hist.append((t, int(db_bytes)))
    while len(hist) > 1 and t - hist[0][0] > DB_GROWTH_WINDOW_S:
        hist.popleft()
    if hist and t - hist[0][0] >= DB_GROWTH_MIN_S:
        t0, b0 = hist[0]
        out["observe_db_growth_mb_per_day"] = (db_bytes - b0) / 1e6 / ((t - t0) / 86_400.0)
        out["observe_db_growth_basis"] = f"last {(t - t0) / 3600.0:.1f} h"
    else:
        query = getattr(store, "query", None)
        first = cache.get("first_session_ms")
        if first is None and callable(query):
            try:
                rows = query("SELECT min(started_ms) FROM obs_sessions")
                first = cache["first_session_ms"] = rows[0][0] if rows else None
            except Exception:  # noqa: BLE001 - a store without the table
                first = None
        if isinstance(first, int | float) and t * 1000.0 - first >= DB_GROWTH_MIN_S * 1000.0:
            out["observe_db_growth_mb_per_day"] = db_bytes / 1e6 / ((t * 1000.0 - first) / 86_400_000.0)
            out["observe_db_growth_basis"] = "since the first session"
    query = getattr(store, "query", None)
    if callable(query) and (cache.get("free_at") is None or t - cache["free_at"] >= DB_GROWTH_SAMPLE_S):
        try:
            free = query("PRAGMA freelist_count")[0][0] * query("PRAGMA page_size")[0][0]
            cache["free_at"], cache["free_bytes"] = t, int(free)
        except Exception:  # noqa: BLE001
            cache["free_at"], cache["free_bytes"] = t, None
    out["observe_db_free_bytes"] = cache.get("free_bytes")
    return out


def _free_gb(path: Path) -> float | None:
    try:
        return shutil.disk_usage(path).free / GB
    except OSError:
        return None


def discovery_section(rt: Any) -> Any:
    """Worker thread: the last discovery run's summary if the catalog records one (kv
    ``DISCOVERY_KV``, JSON), else None."""
    db = getattr(rt, "db", None)
    get_kv = getattr(db, "get_kv", None)
    if not callable(get_kv):
        return None
    raw = get_kv(DISCOVERY_KV)
    if raw is None:
        return None
    try:
        return json.loads(raw)
    except ValueError:
        return {"raw": str(raw)[:500]}


# ------------------------------------------------------------------------------------- worker processes
# observe.workers >= 2 (apab.observe.workers): each worker writes its own status file (the same
# schema); the coordinator's status.json is the aggregate - totals and worst-case values, plus a
# "workers" section with each worker's own numbers and state - so that every reader of status.json
# (dashboard, doctor, supervisor, scripts) keeps working.

WORST_FEED_WORDS = ("lag", "delay", "age", "_ms", "p95", "p50", "max")  # feed stats keys aggregated by max


REFUSAL_ORDER = {"open": 0, "recovering": 1, "refused": 2}
REFUSAL_COUNTS = ("refused_here", "tries_here", "recycles_held")  # per process: summed over the workers


def _worst_key(key: str) -> bool:
    return any(w in key for w in WORST_FEED_WORDS)


def _merge_feed_stats(stats: list[tuple[int, Mapping[str, Any]]]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    refusals: list[Mapping[str, Any]] = []
    for w, st in stats:
        for key, value in st.items():
            if isinstance(value, bool):
                continue
            if isinstance(value, int | float):
                if not math.isfinite(value):
                    continue
                if key not in out:
                    out[key] = value
                elif isinstance(out[key], int | float):
                    out[key] = max(out[key], value) if _worst_key(key) else out[key] + value
            elif isinstance(value, Mapping) and all(isinstance(v, int | float) or v is None for v in value.values()):
                cur = out.setdefault(key, {})
                if isinstance(cur, dict):
                    for k, v in value.items():
                        if isinstance(v, int | float) and math.isfinite(v):
                            cur[k] = max(cur[k], v) if isinstance(cur.get(k), int | float) else v
            elif key == "refusal" and isinstance(value, Mapping):  # one shared state: the worst view, counts summed
                refusals.append(value)
            elif isinstance(value, list) and key == "shards":
                out.setdefault(key, []).extend({**s, "worker": w} for s in value if isinstance(s, Mapping))
    if refusals:
        merged = dict(max(refusals, key=lambda r: REFUSAL_ORDER.get(str(r.get("state")), 0)))
        merged.update({k: sum(int(r.get(k) or 0) for r in refusals) for k in REFUSAL_COUNTS})
        out["refusal"] = merged
    return out


def _sum(values: list[Any]) -> Any:
    nums = [v for v in values if isinstance(v, int | float) and not isinstance(v, bool)]
    return sum(nums) if nums else None


def _max(values: list[Any]) -> Any:
    nums = [v for v in values if isinstance(v, int | float) and not isinstance(v, bool)]
    return max(nums) if nums else None


def aggregate_workers(docs: Mapping[int, Mapping[str, Any] | None], meta: Mapping[int, Mapping[str, Any]], *,
                      now_ms: int, universe: Mapping[str, Any] | None = None) -> dict[str, Any]:
    """The sections of the coordinator's status.json from the workers' status files ``docs``
    (worker -> document, None when there is none) and the coordinator's knowledge of each
    worker ``meta`` (pid, alive, state, restarts, assigned, last_exit ...): ``feed`` (sums;
    lag and delays: the worst worker), ``universe`` (``universe``: the coordinator's totals, with
    the tracked counts summed over the workers), ``windows`` (sums), ``top`` (merged), ``gaps``
    (open gaps by kind with the workers that have them; counts summed; worst lag), ``controller``
    (the worst level, each worker's), ``jobs`` (each worker's jobs as ``w<i>:<job>``) and
    ``workers``."""
    live = {w: d for w, d in docs.items() if isinstance(d, Mapping)}
    sec = {w: {name: (d.get(name) if isinstance(d.get(name), Mapping) else {}) for name in
               ("process", "feed", "universe", "windows", "gaps", "controller", "jobs", "stall")} for w, d in live.items()}
    feeds = [(w, s["feed"]) for w, s in sec.items()]
    feed = {"tokens_subscribed": _sum([f.get("tokens_subscribed") for _w, f in feeds]) or 0,
            "tokens_usable": (_sum([f.get("tokens_usable") for _w, f in feeds])
                              if feeds and all(isinstance(f.get("tokens_usable"), int) for _w, f in feeds) else None),
            "stats": _merge_feed_stats([(w, f["stats"]) for w, f in feeds if isinstance(f.get("stats"), Mapping)]),
            "connections_planned": _sum([f.get("connections_planned") for _w, f in feeds]),
            "connections_open": _sum([f.get("connections_open") for _w, f in feeds]),
            "connection_budget": _max([f.get("connection_budget") for _w, f in feeds])}
    uni = dict(universe or {})
    tracked = _sum([s["universe"].get("relationships_tracked") for s in sec.values()])
    uni["relationships_tracked"] = tracked or 0
    uni["tokens_tracked"] = _sum([s["universe"].get("tokens_tracked") for s in sec.values()]) or 0
    in_panel = _sum([s["universe"].get("relationships_in_panel") for s in sec.values()])
    uni["relationships_in_panel"] = in_panel
    total = uni.get("relationships_total")
    uni["share_tracked"] = (tracked or 0) / total if isinstance(total, int) and total > 0 else None
    uni.update(open_universe(uni))
    uni["markets"] = _sum([s["universe"].get("markets") for s in sec.values()])
    windows = {k: _sum([s["windows"].get(k) for s in sec.values()]) for k in
               ("open_now", "profit_now_usd", "opened_today_utc", "opened_this_process", "opened_last_hour",
                "opened_last_day")}
    since = [s["windows"].get("opened_since_ms") for s in sec.values()]
    windows["opened_since_ms"] = _max(since)  # the latest start: every worker's count covers it
    # each opportunity once: exact as a sum, because relationships that share a token are
    # always in the same worker (apab.observe.assignment: the unit is a connected component of the
    # token graph, never split by the balance; a join MOVES the relationships and stops the workers
    # concerned first, and a dead worker's numbers are left out). One worker without the figure
    # (an older one, or its fail-safe None): None, not a sum of the others.
    for k in ("distinct_now", "profit_distinct_usd"):
        vals = [s["windows"].get(k) for s in sec.values()]
        windows[k] = _sum(vals) if all(isinstance(v, int | float) and not isinstance(v, bool) for v in vals) else None
    rows = [dict(r, worker=w) for w, d in live.items() for r in (d.get("top") or []) if isinstance(r, Mapping)]
    open_rows = sorted((r for r in rows if r.get("window_open")),
                       key=lambda r: (-(r.get("profit") or -math.inf), str(r.get("id"))))  # ties: a group's representative first
    other = sorted((r for r in rows if not r.get("window_open")),
                   key=lambda r: r["gap"] if isinstance(r.get("gap"), int | float) else math.inf)
    top = (open_rows + other)[:TOP_N]
    gaps_open: dict[str, Any] = {}
    counts: dict[str, int] = {}
    for w, s in sec.items():
        for kind, g in (s["gaps"].get("open") or {}).items():
            entry = gaps_open.setdefault(kind, {"since_ms": None, "detail": {}, "workers": []})
            entry["workers"].append(w)
            since_ms = g.get("since_ms") if isinstance(g, Mapping) else None
            if isinstance(since_ms, int) and (entry["since_ms"] is None or since_ms < entry["since_ms"]):
                entry["since_ms"], entry["detail"] = since_ms, dict(g.get("detail") or {})
        for kind, n in (s["gaps"].get("counts") or {}).items():
            if isinstance(n, int):
                counts[kind] = counts.get(kind, 0) + n
    gaps = {"open": gaps_open, "counts": counts,
            "lag_p50_ms": _max([s["gaps"].get("lag_p50_ms") for s in sec.values()]),
            "lag_p95_ms": _max([s["gaps"].get("lag_p95_ms") for s in sec.values()])}
    levels = {w: s["controller"].get("level") for w, s in sec.items() if s["controller"]}
    worst = _worst_level([lv for lv in levels.values() if isinstance(lv, str)])
    controller = None
    if levels:
        signals = [s["controller"].get("signals") for s in sec.values() if isinstance(s["controller"].get("signals"),
                                                                                       Mapping)]
        controller = {"level": worst, "levels": levels,
                      "signals": {k: _max([sg.get(k) for sg in signals]) for k in {k for sg in signals for k in sg}},
                      # each worker's sentence and since when its level holds
                      "states": {w: s["controller"].get("state") for w, s in sec.items() if s["controller"]},
                      "since_ms": {w: s["controller"].get("level_since_ms") for w, s in sec.items() if s["controller"]},
                      "shares": {w: s["controller"].get("share_tracked") for w, s in sec.items() if s["controller"]}}
    jobs = {f"w{w}:{name}": j for w, s in sec.items() for name, j in s["jobs"].items() if isinstance(j, Mapping)}
    workers = []
    for w in sorted(set(meta) | set(live)):
        s = sec.get(w, {})
        m = dict(meta.get(w) or {})
        proc = s.get("process") or {}
        hb = proc.get("heartbeat_ms")
        f = s.get("feed") or {}
        workers.append({
            "index": w, **m,
            "status_state": live[w].get("state") if w in live else None,
            "heartbeat_age_s": round((now_ms - hb) / 1000.0, 1) if isinstance(hb, int) else None,
            "uptime_s": proc.get("uptime_s"), "rss_mb": proc.get("rss_mb"), "peak_rss_mb": proc.get("peak_rss_mb"),
            "footprint_mb": proc.get("footprint_mb"),
            "cpu_s": proc.get("cpu_s"), "cpu": proc.get("cpu"),
            "relationships_tracked": (s.get("universe") or {}).get("relationships_tracked"),
            "tokens_subscribed": f.get("tokens_subscribed"), "tokens_usable": f.get("tokens_usable"),
            "core": (f.get("core") or {}).get("kind") if isinstance(f.get("core"), Mapping) else None,
            "core_sockets": (((f.get("core") or {}).get("sockets") or {}).get("kind")
                             if isinstance(f.get("core"), Mapping) else None),
            "core_eval": (((f.get("core") or {}).get("eval") or {}).get("kind")
                          if isinstance(f.get("core"), Mapping) else None),
            "connections": (f.get("stats") or {}).get("connections"), "connected": (f.get("stats") or {}).get("connected"),
            "refusal": ((f.get("stats") or {}).get("refusal") or {}).get("state"),
            "lag_p95_ms": (s.get("gaps") or {}).get("lag_p95_ms"),
            "gaps_open": sorted((s.get("gaps") or {}).get("open") or {}),
            "windows_open": (s.get("windows") or {}).get("open_now"),
            "controller_level": (s.get("controller") or {}).get("level"),
            "stall_hour_worst_ms": ((s.get("stall") or {}).get("last_hour") or {}).get("worst_ms"),
            "stall_hour_count": ((s.get("stall") or {}).get("last_hour") or {}).get("count"),
        })
    return {"feed": feed, "universe": uni, "windows": windows, "top": top, "gaps": gaps, "controller": controller,
            "jobs": jobs, "workers": workers, "stall": merge_stalls({w: s["stall"] for w, s in sec.items()}),
            "rss_mb_workers": _sum([w["rss_mb"] for w in workers]),
            "rss_mb_max_worker": _max([w["rss_mb"] for w in workers])}


def _stall_states_text(st: Mapping[str, Any]) -> str:
    """the session's stalls by state (busy / waiting / not_run / mixed) and the thread the loop
    waited for most often ("" without them)."""
    states = st.get("states") if isinstance(st.get("states"), Mapping) else {}
    if not states:
        return ""
    waiting = [w for w in st.get("waiting_for") or [] if isinstance(w, Mapping)]
    text = "; states: " + ", ".join(f"{k} x{v}" for k, v in states.items())
    if waiting:
        text += f"; waited most for {waiting[0].get('thread')} x{waiting[0].get('n')}"
    return text


def merge_stalls(stalls: Mapping[int, Mapping[str, Any]]) -> dict[str, Any]:
    """The workers' ``stall`` sections (apab.observe.stall) in one: the last hour's count summed
    and its worst stall with the worker that had it, the session's likewise, the causes merged
    (counts summed, the worst kept)."""
    hour = [(w, (st.get("last_hour") or {})) for w, st in stalls.items() if isinstance(st, Mapping)]
    sess = [(w, (st.get("session") or {})) for w, st in stalls.items() if isinstance(st, Mapping)]

    def worst(rows: list[tuple[int, Mapping[str, Any]]]) -> tuple[Any, Any]:
        vals = [(r.get("worst_ms"), w) for w, r in rows if isinstance(r.get("worst_ms"), int | float)]
        return max(vals) if vals else (None, None)

    hw, hw_worker = worst(hour)
    sw, sw_worker = worst(sess)
    causes: dict[str, dict[str, Any]] = {}
    for st in stalls.values():
        for c in (st.get("causes") or []) if isinstance(st, Mapping) else []:
            if not isinstance(c, Mapping) or not isinstance(c.get("cause"), str):
                continue
            m = causes.setdefault(c["cause"], {"cause": c["cause"], "n": 0, "worst_ms": None})
            m["n"] += int(c.get("n") or 0)
            m["worst_ms"] = _max([m["worst_ms"], c.get("worst_ms")])
    states: dict[str, int] = {}  # busy / waiting / not_run / mixed, summed
    waiting: dict[str, dict[str, Any]] = {}  # the threads waited for, merged
    for st in stalls.values():
        if not isinstance(st, Mapping):
            continue
        for k, v in (st.get("states") or {}).items() if isinstance(st.get("states"), Mapping) else ():
            if isinstance(v, int | float):
                states[str(k)] = states.get(str(k), 0) + int(v)
        for w in st.get("waiting_for") or []:
            if not isinstance(w, Mapping) or not isinstance(w.get("thread"), str):
                continue
            m = waiting.setdefault(w["thread"], {"thread": w["thread"], "n": 0, "worst_ms": None})
            m["n"] += int(w.get("n") or 0)
            m["worst_ms"] = _max([m["worst_ms"], w.get("worst_ms")])
    return {"last_hour": {"count": _sum([r.get("count") for _w, r in hour]), "worst_ms": hw, "worst_worker": hw_worker},
            "session": {"count": _sum([r.get("count") for _w, r in sess]), "worst_ms": sw, "worst_worker": sw_worker},
            "causes": sorted(causes.values(), key=lambda c: (-c["n"], c["cause"]))[:10],
            "states": states,
            "waiting_for": sorted(waiting.values(), key=lambda w: (-w["n"], w["thread"]))[:5]}


LEVEL_ORDER = ("ok", "hold", "recovering", "overloaded", "emergency")  # apab.observe.controller.LEVELS, by severity


def _worst_level(levels: list[str]) -> str | None:
    if not levels:
        return None
    return max(levels, key=lambda lv: (LEVEL_ORDER.index(lv) if lv in LEVEL_ORDER else len(LEVEL_ORDER), lv))


# ------------------------------------------------------------------- the judge on the first window
#
# `apab observe status`, the doctor and the dashboard show the judge on the first window
# (apab.discovery.judge_open, docs/judge_open.md) from its state file, its pause file, its lock
# files and the config ONLY: no catalog or observe.db read, no heavy import (never
# judge_open_tick), nothing started or written. With `discovery.judge_open = false` and no state
# file there is nothing to show: the view is None and every screen is as it was before the judge.

JUDGE_OPEN_LABEL = "com.apab.judge-open"  # its LaunchAgent (`apab discover judge-open install-launchd`)
JUDGE_OPEN_RSS_WARN_MB = 300.0  # the operator's line: a watcher above this after a day -> the tick mode


def judge_open_plist_path(home: Path | None = None, label: str = JUDGE_OPEN_LABEL) -> Path:
    return (Path.home() if home is None else home) / "Library" / "LaunchAgents" / f"{label}.plist"


def judge_open_installed_mode(home: Path | None = None, label: str = JUDGE_OPEN_LABEL) -> str | None:
    """The mode of the installed LaunchAgent: ``tick`` (StartInterval), ``watch`` (KeepAlive),
    ``unknown`` (a plist of neither kind or unreadable); None when no plist is installed."""
    import plistlib  # noqa: PLC0415

    path = judge_open_plist_path(home, label)
    if not path.is_file():
        return None
    try:
        data = plistlib.loads(path.read_bytes())
    except (OSError, ValueError, plistlib.InvalidFileException):
        return "unknown"
    if "StartInterval" in data:
        return "tick"
    if data.get("KeepAlive"):
        return "watch"
    return "unknown"


def _hm_utc(ms: Any) -> str:
    return time.strftime("%H:%M UTC", time.gmtime(ms / 1000.0)) if isinstance(ms, int | float) else "-"


def judge_open_view(settings: Any, now_ms: int, *, home: Path | None = None) -> dict[str, Any] | None:
    """What the operators see of the judge on the first window (design 2.7), or None when it is off
    and has never run here (no state file): then nothing is shown anywhere."""
    from apab.discovery import judge_open as jo  # noqa: PLC0415 - light (config, flock); never judge_open_tick

    d = settings.discovery
    enabled = bool(d.judge_open)
    if not enabled and not jo.state_path(settings).is_file():
        return None
    st = jo.read_state(settings)
    pause = jo.read_pause(settings, now_ms)
    installed = judge_open_installed_mode(home)
    mode = installed if installed in ("watch", "tick") else (
        st.get("mode") or ("tick" if "ts" in st and "beat_ms" not in st else "watch"))
    beat = st.get("beat_ms")
    day = jo.iso(jo.day_start(now_ms))
    today = st.get("today") if isinstance(st.get("today"), Mapping) and isinstance(st.get("day"), Mapping) \
        and st["day"].get("date") == day else {}
    verdicts = today.get("verdicts") if isinstance(today.get("verdicts"), Mapping) else {}
    backoff = st.get("backoff_until_ms")
    backoff = backoff if isinstance(backoff, int) and backoff > now_ms else None
    night = jo.held(jo.night_lock_path(settings))
    if not enabled:
        word = "off"
    elif d.verify_requests_change_status:
        word = "refused (discovery.verify_requests_change_status is true)"
    elif pause is not None:
        word = f"paused (until {pause.get('until') or 'resumed'})"
    elif night:
        word = "nightly job"
    elif backoff is not None:
        word = f"backing off ({st.get('backoff_reason') or '?'}) until {_hm_utc(backoff)}"
    elif st.get("state") == "crash loop":
        word = f"crash loop (sleeps until {_hm_utc(st.get('crash_until_ms'))})"
    else:
        word = "on"
    b = st.get("budgets") if isinstance(st.get("budgets"), Mapping) else {}
    return {
        "enabled": enabled, "word": word, "mode": mode, "installed": installed,
        "watcher_running": jo.held(jo.own_lock_path(settings)), "state": st.get("state"),
        "beat_age_s": round(max(0, now_ms - beat) / 1000.0, 1) if isinstance(beat, int) else None,
        "rss_mb": st.get("rss_mb"), "rss_peak_mb": st.get("rss_peak_mb"), "tick_peak_mb": st.get("tick_peak_mb"),
        "paused": pause, "night_judge": night, "backoff_until_ms": backoff, "backoff_reason": st.get("backoff_reason")
        if backoff is not None else None, "crash_until_ms": st.get("crash_until_ms"),
        "last_error": st.get("last_error"), "orphan": st.get("orphan"),
        "today": {"judged": int(today.get("judged") or 0), "calls": int(today.get("calls") or 0),
                  "valid": int(verdicts.get("valid") or 0), "invalid": int(verdicts.get("invalid") or 0),
                  "uncertain": int(verdicts.get("uncertain") or 0), "errors": int(today.get("errors") or 0),
                  "reused": int(today.get("reused") or 0), "delay_s_median": today.get("delay_s_median")},
        "budgets": {k: list(v) for k, v in b.items() if isinstance(v, list | tuple) and len(v) == 2},
        "last_tick_ms": st.get("ts") if isinstance(st.get("ts"), int) else None, "last_result": st.get("result"),
        "change_status": bool(d.verify_requests_change_status),
        "limits": {"hang_s": jo.hang_s(settings), "interval_s": float(d.judge_open_interval_s),
                   "max_tick_s": float(d.judge_open_max_tick_s), "rss_warn_mb": JUDGE_OPEN_RSS_WARN_MB},
    }


def judge_open_line(view: Mapping[str, Any]) -> str:
    """The one line of ``apab observe status`` (design 2.7, with the watcher)."""
    t = view.get("today") or {}
    b = view.get("budgets") or {}

    def bud(name: str) -> str:
        x = b.get(name)
        return f"{x[0]}/{x[1]}" if isinstance(x, list | tuple) and len(x) == 2 else "-"

    if view.get("mode") == "tick":
        proc = "tick mode"
    elif view.get("watcher_running"):
        proc = (f"watcher running (beat {_n(view.get('beat_age_s'), '.0f')} s ago, {_n(view.get('rss_mb'), '.0f')} MB, "
                f"peak {_n(view.get('rss_peak_mb'), '.0f')} MB)")
    else:
        proc = f"watcher {'NOT RUNNING' if view.get('enabled') else 'not running'} (state {view.get('state') or '-'})"
    delay = t.get("delay_s_median")
    return (f"judge on open: {view.get('word')}; {proc}; today {t.get('judged', 0)} judged (valid {t.get('valid', 0)} / "
            f"invalid {t.get('invalid', 0)} / uncertain {t.get('uncertain', 0)}), median delay "
            f"{_n(delay, '.0f') if delay is not None else '-'} s; budget hour {bud('hour')}, 5h {bud('5h')}, day "
            f"{bud('day_own')} (all judgements {bud('day_total')}); last tick {_hm_utc(view.get('last_tick_ms'))} "
            f"({view.get('last_result') or '-'})")


def judge_open_status(settings: Any, now_ms: int, *, home: Path | None = None) -> dict[str, Any] | None:
    """:func:`judge_open_view` with its line (``line``), for ``observe status`` (text and JSON) and
    the dashboard; never raises (a view that fails is reported in ``error``, the line says so)."""
    try:
        view = judge_open_view(settings, now_ms, home=home)
    except Exception as exc:  # noqa: BLE001 - a status screen never fails for this line
        if not getattr(getattr(settings, "discovery", None), "judge_open", False):
            return None
        return {"enabled": True, "error": f"{type(exc).__name__}: {exc}"[:300],
                "line": f"judge on open: state unreadable ({type(exc).__name__}: {exc})"[:300]}
    if view is None:
        return None
    return view | {"line": judge_open_line(view)}
