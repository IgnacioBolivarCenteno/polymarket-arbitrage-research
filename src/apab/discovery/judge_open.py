"""The judge on the first window (``apab discover judge-open``, docs/judge_open.md).

The nightly judge (``verify.NightJudge``) by day and night, on the FRESH ``open`` requests only,
within seconds to minutes of a relationship's first window. Two modes, the same judging code:

* ``watch`` (the default, a resident LaunchAgent with KeepAlive): :class:`Watcher` polls every
  ``judge_open_poll_s`` with cheap reads only (the state and pause files, a few indexed catalog
  queries, the fresh open requests of observe.db); when there is work and every gate passes it
  starts ONE tick as a child process (``python -m apab.discovery.judge_open run --under-watch``,
  its own process group) and waits for it, beating. The model work, its imports (about 70 MB)
  and any leak live and die with that child: the watcher stays about 30 MB.
* ``run`` (one tick; the fallback, a LaunchAgent every ``judge_open_interval_s``):
  ``judge_open_tick.run_tick``: the gates, then ``DayJudge`` until nothing fresh is left or
  ``judge_open_max_tick_s``.

This module is the LIGHT half (config, sqlite, flock; no observe package, no scipy): paths, the
locks, the state / pause / log files, the gates that need no model, the watcher and the lean
entry point. ``judge_open_tick`` is the heavy half (imported only inside a tick).

Files (all under ``general.data_dir``; none is ever deleted by this code but the pause file by
``resume``): ``judge_open.lock`` (one watcher or tick), ``judging.lock`` (one request judgement
at a time: the day judge around each judgement, the nightly ``verify`` step for its whole run),
``judging-night.lock`` (the night step announces itself: the day judge starts nothing while it is
held), ``observe/judge_open.json`` (state, atomic, merged by the watcher and the tick),
``observe/judge_open.pause``, ``observe/logs/judge-open-YYYYMMDD.jsonl``.
"""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import signal
import subprocess
import sys
import threading
import time
import traceback
from collections.abc import Callable, Iterable, Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from apab.config import Settings, load_settings
from apab.discovery.runlock import DiscoveryBusy, DiscoveryLock

try:
    import fcntl
except ImportError:  # pragma: no cover - Windows: no flock
    fcntl = None  # type: ignore[assignment]

SOURCE = "open_day"  # verification_results.source_trigger of the day judge's rows
OPEN = "open"  # = apab.observe.verify_requests.OPEN (not imported: that package loads the solver)
UID_KEY = "verify_uid"  # = apab.observe.verify_requests.UID_KEY

OWN_LOCK = "judge_open.lock"
JUDGING_LOCK = "judging.lock"
NIGHT_LOCK = "judging-night.lock"
STATE_FILE = "judge_open.json"
PAUSE_FILE = "judge_open.pause"
LOG_PREFIX = "judge-open-"

# exit codes (watch and run)
EXIT_OK = 0  # a clean stop (signal), a planned restart (memory, uptime), any gate of a tick
EXIT_REFUSED = 1  # tick: verify_requests_change_status true, or the backend refused (billing / login)
EXIT_CONFIG = 2  # the config cannot be read at start
EXIT_HANG = 3  # the watchdog ended a loop that stopped beating (or a tick past its hard deadline)
EXIT_BUSY = 4  # watch: another watcher holds judge_open.lock
EXIT_CRASH = 5  # an unexpected error (the state file names it in last_error)

MINUTE_MS = 60_000
HOUR_MS = 3_600_000
DAY_MS = 86_400_000
RETRY_MS = 10 * MINUTE_MS  # a relationship whose day judgement failed waits this long
WAKE_JUMP_MS = 60_000  # the wall clock ran this far past the monotonic one: a wake (or a clock jump)
CRASH_WINDOW_MS = 10 * MINUTE_MS
CRASH_STARTS = 5  # more starts than this in CRASH_WINDOW_MS: a crash loop
CRASH_SLEEP_MIN = (10, 60)  # first sleep, doubling up to the second
TICK_GRACE_S = 60.0  # in-flight judgements are cancelled this long after judge_open_max_tick_s
CHILD_STOP_S = 10.0  # SIGTERM to a tick's process group, then SIGKILL after this
CLEAN_ENDS = ("stopped", "restart (memory)", "restart (uptime)")


# ------------------------------------------------------------------------------------ paths


def observe_path(settings: Settings) -> Path:
    return Path(settings.general.data_dir) / "observe"


def state_path(settings: Settings) -> Path:
    return observe_path(settings) / STATE_FILE


def pause_path(settings: Settings) -> Path:
    return observe_path(settings) / PAUSE_FILE


def own_lock_path(settings: Settings) -> Path:
    return Path(settings.general.data_dir) / OWN_LOCK


def judging_lock_path(settings: Settings) -> Path:
    return Path(settings.general.data_dir) / JUDGING_LOCK


def night_lock_path(settings: Settings) -> Path:
    return Path(settings.general.data_dir) / NIGHT_LOCK


def observe_db_file(settings: Settings) -> Path:
    return Path(settings.general.data_dir) / "observe.db"  # = observe.runtime.observe_db_path


def log_file(settings: Settings, now_ms: int) -> Path:
    day = datetime.fromtimestamp(now_ms / 1000.0, tz=UTC).strftime("%Y%m%d")
    return observe_path(settings) / "logs" / f"{LOG_PREFIX}{day}.jsonl"


def hang_s(settings: Settings) -> float:
    """The watchdog's limit: ``judge_open_hang_s``, else the call timeout + 120 s."""
    d = settings.discovery
    return float(d.judge_open_hang_s) if d.judge_open_hang_s > 0 else float(d.llm_timeout_s) + 120.0


def wall_now_ms() -> int:
    return int(time.time() * 1000)


def iso(ms: int | None) -> str | None:
    if ms is None:
        return None
    return datetime.fromtimestamp(ms / 1000.0, tz=UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def iso_ms(text: Any) -> int | None:
    if not text:
        return None
    try:
        return int(datetime.fromisoformat(str(text).replace("Z", "+00:00")).timestamp() * 1000)
    except ValueError:
        return None


def day_start(ms: int) -> int:
    return ms - ms % DAY_MS


# ------------------------------------------------------------------------------------ locks


def held(path: Path) -> bool:
    """Whether another process (or another open of the file) holds the flock of ``path``: a
    shared lock tried and released at once; the file is not created. False where unknown."""
    if fcntl is None or not path.is_file():
        return False
    try:
        fd = os.open(path, os.O_RDONLY)
    except OSError:
        return False
    try:
        fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
    except BlockingIOError:
        return True
    except OSError:
        return False
    else:
        fcntl.flock(fd, fcntl.LOCK_UN)
        return False
    finally:
        os.close(fd)


def lock_pid(path: Path) -> int | None:
    with contextlib.suppress(OSError, ValueError):
        text = path.read_text(encoding="ascii", errors="replace").strip()
        return int(text) if text else None
    return None


def pid_alive(pid: Any) -> bool:
    if not isinstance(pid, int) or isinstance(pid, bool) or pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False
    return True


class NightTurn:
    """The nightly ``verify`` step's turn (only with ``judge_open`` on): ``judging-night.lock``
    first (the day judge starts nothing more once it sees it), then ``judging.lock`` for the whole
    run, waiting up to the watchdog's limit + 60 s for a day judgement in flight to end (a hung
    one is ended by its watchdog before that). DiscoveryBusy / OSError when it cannot."""

    def __init__(self, settings: Settings, wait_s: float | None = None):
        self.wait_s = hang_s(settings) + 60.0 if wait_s is None else max(0.0, float(wait_s))
        self.intent = DiscoveryLock(night_lock_path(settings))
        self.judging = DiscoveryLock(judging_lock_path(settings))

    def __enter__(self) -> NightTurn:
        self.intent.acquire(self.wait_s)
        try:
            self.judging.acquire(self.wait_s)
        except BaseException:
            self.intent.release()
            raise
        return self

    def __exit__(self, *exc: object) -> None:
        self.judging.release()
        self.intent.release()


class JudgingLock:
    """The day judge's hold of ``judging.lock`` around its judgements: taken non-blocking when the
    first judgement starts, released when the last one in flight ends (one fd per process: a
    second judgement in flight shares the hold)."""

    def __init__(self, path: Path):
        self.lock = DiscoveryLock(path)
        self.count = 0

    def enter(self) -> bool:
        if self.count == 0:
            try:
                self.lock.acquire(0.0)
            except (DiscoveryBusy, OSError):
                return False
        self.count += 1
        return True

    def leave(self) -> None:
        self.count = max(0, self.count - 1)
        if self.count == 0:
            self.lock.release()


# ------------------------------------------------------------------------------------ state


def read_json(path: Path) -> dict[str, Any]:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    return data if isinstance(data, dict) else {}


def write_json_atomic(path: Path, data: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.{threading.get_ident()}.tmp")
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(data, fh, indent=1, sort_keys=True, default=str)
        fh.write("\n")
        fh.flush()
        with contextlib.suppress(OSError):
            os.fsync(fh.fileno())
    os.replace(tmp, path)


def read_state(settings: Settings) -> dict[str, Any]:
    return read_json(state_path(settings))


def update_state(settings: Settings, fields: Mapping[str, Any], *, wait_s: float = 2.0) -> dict[str, Any]:
    """Merge ``fields`` into the state file (read, merge, atomic replace) under a short flock of
    ``judge_open.json.lock`` (the watcher and its tick both write: each owns its own keys). A lock
    not had within ``wait_s`` is written without (never blocks the caller for long)."""
    path = state_path(settings)
    lock = DiscoveryLock(path.with_name(STATE_FILE + ".lock"))
    have = True
    try:
        lock.acquire(wait_s)
    except (DiscoveryBusy, OSError):
        have = False
    try:
        state = read_json(path)
        state.update(fields)
        write_json_atomic(path, state)
        return state
    finally:
        if have:
            lock.release()


def log_event(settings: Settings, record: Mapping[str, Any], now_ms: int | None = None) -> None:
    """One line of ``observe/logs/judge-open-YYYYMMDD.jsonl`` (never raises)."""
    now = wall_now_ms() if now_ms is None else now_ms
    try:
        path = log_file(settings, now)
        path.parent.mkdir(parents=True, exist_ok=True)
        with open(path, "a", encoding="utf-8") as fh:
            fh.write(json.dumps({"ts": iso(now), "pid": os.getpid(), **record}, sort_keys=True, default=str) + "\n")
    except OSError:
        pass


# ------------------------------------------------------------------------------------ pause


def read_pause(settings: Settings, now_ms: int) -> dict[str, Any] | None:
    """The pause in force ({since, until, by}), else None (no file, or its ``until`` passed)."""
    path = pause_path(settings)
    if not path.exists():
        return None
    data = read_json(path) or {"since": None, "until": None, "by": "unknown (unreadable file)"}
    until = iso_ms(data.get("until"))
    if until is not None and now_ms >= until:
        return None
    return data


def write_pause(settings: Settings, now_ms: int, hours: float | None = None, by: str = "command") -> dict[str, Any]:
    data = {"since": iso(now_ms), "until": iso(now_ms + int(hours * HOUR_MS)) if hours else None, "by": by}
    write_json_atomic(pause_path(settings), data)
    return data


def remove_pause(settings: Settings) -> bool:
    try:
        pause_path(settings).unlink()
    except FileNotFoundError:
        return False
    return True


# ------------------------------------------------------------------------------------ gates


def day_eligible(requests: Iterable[Any], now_ms: int, settings: Settings,
                 attempts: Mapping[str, Any]) -> tuple[list[Any], int, int]:
    """(open requests the day judge may take now, in order; left to the night; waiting a retry).
    ``requests``: pending (unanswered) requests with ``rid``, ``trigger``, ``requested_ms``,
    ``profit``, ``req_id``. Taken: open, not older than ``judge_open_max_age_min``, at least
    ``judge_open_min_peak_usd`` when set, fewer than ``judge_open_max_attempts`` failed day
    attempts and past the retry wait. Order: the window's peak so far (largest first; unknown
    last), then the newest request first."""
    d = settings.discovery
    oldest = now_ms - int(d.judge_open_max_age_min * MINUTE_MS)
    floor = float(d.judge_open_min_peak_usd)
    fresh, left, waiting = [], 0, 0
    for r in requests:
        if r.trigger != OPEN:
            continue
        tried = attempts.get(r.rid) or [0, 0]
        n, next_ms = (int(tried[0]), int(tried[1])) if isinstance(tried, list | tuple) and len(tried) >= 2 else (0, 0)
        if r.requested_ms < oldest or n >= d.judge_open_max_attempts:
            left += 1
            continue
        if floor > 0 and (r.profit is None or r.profit < floor):
            left += 1
            continue
        if next_ms > now_ms:
            waiting += 1
            continue
        fresh.append(r)
    fresh.sort(key=lambda r: (r.profit is None, -(r.profit or 0.0), -r.requested_ms, -r.req_id))
    return fresh, left, waiting


def budgets(db: Any, settings: Settings, now_ms: int) -> dict[str, list[int]]:
    """name -> [used, limit] of the day judge's budgets (a limit of 0 = none for the own ones):
    calls of its own rows in the last hour / 5 hours, its own relationships of the UTC day, and
    ALL request judgements of the UTC day (``verify_max_per_night``, night and day)."""
    d = settings.discovery
    today = day_start(now_ms)
    return {
        "hour": [db.source_calls_since(now_ms - HOUR_MS, SOURCE), d.judge_open_max_calls_per_hour],
        "5h": [db.source_calls_since(now_ms - 5 * HOUR_MS, SOURCE), d.judge_open_max_calls_per_5h],
        "day_own": [db.verified_relationships_since(today, sources=(SOURCE,)), d.judge_open_max_per_day],
        "day_total": [db.verified_relationships_since(today), d.verify_max_per_night],
    }


def budget_left(b: Mapping[str, Sequence[int]]) -> tuple[int | None, str]:
    """(judgements the budgets still allow - None: no limit; the first one used up, "" = none).
    One judgement is one call (verify_requests_num_verifiers = 1)."""
    left: int | None = None
    first = ""
    for name, (used, limit) in b.items():
        if name != "day_total" and limit <= 0:
            continue
        room = max(0, int(limit) - int(used))
        if room <= 0 and not first:
            first = name
        left = room if left is None else min(left, room)
    return left, first


def backoff(state: Mapping[str, Any], db: Any, settings: Settings, now_ms: int) -> tuple[int, str] | None:
    """(until, reason) of the back-off in force: the day judge's own (state file), or a usage
    limit another process met (the newest failed ``llm_calls`` row with ``UsageLimitReached``: its
    reset time, else its time + ``judge_open_backoff_min``). None: none in force."""
    until = state.get("backoff_until_ms")
    if isinstance(until, int) and until > now_ms:
        return until, str(state.get("backoff_reason") or "back-off")
    if db is not None:
        row = db.last_failed_call("UsageLimitReached")
        if row is not None:
            from apab.discovery.llm import limit_reset_time  # noqa: PLC0415 - light

            at = iso_ms(row.get("ts"))
            reset = iso_ms(limit_reset_time(str(row.get("error") or "")))
            end = reset if reset is not None else (None if at is None else at + int(settings.discovery.judge_open_backoff_min * MINUTE_MS))
            if end is not None and end > now_ms:
                return end, f"usage limit (seen in llm_calls, {row.get('purpose')})"
    return None


class _Req:
    __slots__ = ("req_id", "rid", "trigger", "requested_ms", "def_hash", "profit")

    def __init__(self, req_id: int, rid: str, requested_ms: int, def_hash: str, profit: float | None):
        self.req_id, self.rid, self.trigger = req_id, rid, OPEN
        self.requested_ms, self.def_hash, self.profit = requested_ms, def_hash, profit


def fresh_open_requests(observe_db: Path, since_ms: int, *, max_s: float = 10.0) -> tuple[str | None, list[_Req]]:
    """(observe.db's verify uid, its open requests made since ``since_ms`` with their window's
    peak so far), read-only, one short read transaction, every statement interrupted after
    ``max_s`` seconds. (None, []) without the table."""
    import sqlite3  # noqa: PLC0415

    if not observe_db.is_file():
        return None, []
    conn = sqlite3.connect(observe_db.resolve().as_uri() + "?mode=ro", uri=True, timeout=5.0, isolation_level=None)
    deadline = time.monotonic() + max_s
    conn.set_progress_handler(lambda: int(time.monotonic() > deadline), 1000)
    try:
        conn.execute("PRAGMA busy_timeout = 5000")
        conn.execute("PRAGMA query_only = 1")
        conn.execute("BEGIN")
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
        if "obs_verify_requests" not in tables:
            return None, []
        meta = conn.execute("SELECT value FROM obs_meta WHERE key = ?", (UID_KEY,)).fetchone() \
            if "obs_meta" in tables else None
        windows = "obs_windows" in tables
        rows = conn.execute(
            "SELECT r.req_id, r.rid, r.requested_ms, r.def_hash, " + ("w.peak_profit, " if windows else "NULL, ")
            + "r.gap_at_request, r.size_at_request FROM obs_verify_requests r "
            + ("LEFT JOIN obs_windows w ON w.id = r.window_id " if windows else "")
            + "WHERE r.trigger = ? AND r.requested_ms >= ?", (OPEN, int(since_ms))).fetchall()
        conn.execute("COMMIT")
    finally:
        conn.close()
    out = []
    for req_id, rid, requested, def_hash, peak, gap, size in rows:
        profit = peak if peak is not None else (-gap * size if gap is not None and size is not None else None)
        out.append(_Req(int(req_id), str(rid), int(requested), str(def_hash), None if profit is None else float(profit)))
    return (str(meta[0]) if meta and meta[0] else None), out


def look(settings: Settings, now_ms: int, state: Mapping[str, Any] | None = None, *,
         catalog: Callable[[], Any] | None = None) -> dict[str, Any]:
    """The gates that need no model and no heavy import, in order (the watcher's poll, ``status``):
    {result, detail, work (bool), pending_fresh, left_to_night, waiting_retry, budgets}.
    ``result``: off | refused | paused | night judge | backing off | budget (<which>) | idle |
    work | error. ``catalog``: opens the catalog read-only (default ``Database.reader``)."""
    d = settings.discovery
    state = state if state is not None else read_state(settings)
    out: dict[str, Any] = {"result": "", "detail": "", "work": False}
    if not d.judge_open:
        return out | {"result": "off"}
    if d.verify_requests_change_status:
        return out | {"result": "refused", "detail": "discovery.verify_requests_change_status is true"}
    pause = read_pause(settings, now_ms)
    if pause is not None:
        return out | {"result": "paused", "detail": f"until {pause.get('until') or 'resumed'}"}
    if held(night_lock_path(settings)):
        return out | {"result": "night judge", "detail": "the nightly verify step runs"}
    if catalog is None:
        from apab.storage.db import Database  # noqa: PLC0415 - light

        def catalog() -> Any:
            return Database.reader(settings.general.db_path, max_s=10.0)
    try:
        db = catalog()
    except Exception as exc:  # noqa: BLE001 - a missing or locked catalog: report, do nothing
        return out | {"result": "error", "detail": f"catalog: {type(exc).__name__}: {exc}"[:300]}
    try:
        off = backoff(state, db, settings, now_ms)
        if off is not None:
            return out | {"result": "backing off", "detail": f"{off[1]} until {iso(off[0])}", "backoff_until_ms": off[0]}
        b = budgets(db, settings, now_ms)
        out["budgets"] = b
        left, first = budget_left(b)
        if left is not None and left <= 0:
            return out | {"result": f"budget ({first})"}
        oldest = now_ms - int(d.judge_open_max_age_min * MINUTE_MS)
        uid, reqs = fresh_open_requests(observe_db_file(settings), oldest - DAY_MS)
        answered = db.answered_among(uid, [r.req_id for r in reqs]) if uid is not None and reqs else set()
        pending = [r for r in reqs if r.req_id not in answered]
        fresh, left_night, waiting = day_eligible(pending, now_ms, settings, state.get("attempts") or {})
        out |= {"pending_fresh": len(fresh), "left_to_night": left_night, "waiting_retry": waiting}
        return out | ({"result": "work", "work": True} if fresh else {"result": "idle"})
    except Exception as exc:  # noqa: BLE001 - a read that failed or timed out: no work this poll
        return out | {"result": "error", "detail": f"{type(exc).__name__}: {exc}"[:300]}
    finally:
        with contextlib.suppress(Exception):
            db.close()


# ------------------------------------------------------------------------------------ memory


def rss_mb(pid: int | None = None) -> float | None:
    """Resident memory of this process (or ``pid``) in MB: Linux /proc, else ``ps`` (5 s at most)."""
    target = os.getpid() if pid is None else pid
    try:
        with open(f"/proc/{target}/statm") as fh:
            return round(int(fh.read().split()[1]) * os.sysconf("SC_PAGE_SIZE") / 1e6, 1)
    except (OSError, ValueError, IndexError, AttributeError):
        pass
    try:
        out = subprocess.run(["ps", "-o", "rss=", "-p", str(target)], capture_output=True, text=True,
                             timeout=5).stdout.strip()
        return round(int(out) * 1024 / 1e6, 1) if out.isdigit() else None
    except (OSError, subprocess.SubprocessError, ValueError):
        return None


# ------------------------------------------------------------------------------------ the tick child


class TickProcess:
    """A tick started by the watcher: its own session / process group (pgid = pid), reaped with
    ``wait4`` (its peak resident size comes with the exit)."""

    def __init__(self, popen: subprocess.Popen[bytes]):
        self.popen = popen
        self.pid = popen.pid
        self.returncode: int | None = None
        self.peak_mb: float | None = None

    def poll(self) -> int | None:
        if self.returncode is not None:
            return self.returncode
        try:
            pid, status, usage = os.wait4(self.pid, os.WNOHANG)
        except ChildProcessError:
            self.returncode = self.popen.returncode if self.popen.returncode is not None else -1
            return self.returncode
        if pid == 0:
            return None
        self.returncode = os.waitstatus_to_exitcode(status)
        self.popen.returncode = self.returncode  # reaped here: Popen must not wait for it again
        peak = usage.ru_maxrss
        self.peak_mb = round(peak / 1e6 if sys.platform == "darwin" else peak * 1024 / 1e6, 1)
        return self.returncode

    def signal_group(self, sig: int) -> None:
        kill_group(self.pid, sig)


def kill_group(pgid: int, sig: int = signal.SIGKILL) -> None:
    """Signal a process group (a tick and its ``claude`` child); never raises."""
    killpg = getattr(os, "killpg", None)
    with contextlib.suppress(ProcessLookupError, PermissionError, OSError):
        if killpg is not None:
            killpg(pgid, sig)
        else:  # pragma: no cover - no process groups
            os.kill(pgid, sig)


def spawn_tick(config_path: Path, parent_pid: int) -> TickProcess:
    """``python -m apab.discovery.judge_open run --under-watch`` in its own session (the same
    interpreter and environment: PYTHONPATH carries)."""
    cmd = [sys.executable, "-m", "apab.discovery.judge_open", "run", "--config", str(config_path), "--json",
           "--under-watch", "--parent-pid", str(parent_pid)]
    popen = subprocess.Popen(cmd, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, start_new_session=True,
                             close_fds=True)
    return TickProcess(popen)


# ------------------------------------------------------------------------------------ the watcher


class Watcher:
    """``apab discover judge-open watch`` (see the module docstring). Every wait is injectable."""

    def __init__(self, config_path: str | os.PathLike[str], *,
                 load: Callable[[Path], Settings] = load_settings,
                 wall_ms: Callable[[], int] = wall_now_ms,
                 monotonic: Callable[[], float] = time.monotonic,
                 sleep: Callable[[float], None] = time.sleep,
                 rss: Callable[[], float | None] = rss_mb,
                 spawn: Callable[[Path, int], Any] = spawn_tick,
                 look_fn: Callable[..., dict[str, Any]] = look,
                 exit_now: Callable[[int], Any] = os._exit,
                 pid: int | None = None,
                 step_s: float = 1.0,
                 max_polls: int | None = None):
        self.config_path = Path(config_path)
        self.load = load
        self.wall_ms = wall_ms
        self.monotonic = monotonic
        self.sleep = sleep
        self.rss = rss
        self.spawn = spawn
        self.look_fn = look_fn
        self.exit_now = exit_now
        self.pid = os.getpid() if pid is None else pid
        self.step_s = step_s
        self.max_polls = max_polls
        self.settings: Settings | None = None
        self._mtime: float | None = None
        self._stop: str = ""
        self.exit_reason = ""
        self.child: Any = None
        self._beat = monotonic()
        self._fired = False
        self._next_tick_ms = 0
        self._hold_until_ms = 0
        self._started_mono = monotonic()
        self._started_ms = wall_ms()
        self._peak_mb = 0.0
        self._last_result = ""
        self._last_idle_log = 0
        self.polls = 0
        self.ticks = 0
        self._crash_sleeps = 0

    # -- control
    def request_stop(self, why: str = "signal") -> None:
        self._stop = self._stop or why

    def beat(self) -> None:
        self._beat = self.monotonic()

    def watchdog_check(self) -> bool:
        """The watchdog thread's check (also called by tests): the loop has not beaten for
        ``hang_s``: kill the tick's process group, note it, end the process hard (EXIT_HANG)."""
        if self._fired or self.settings is None:
            return False
        limit = hang_s(self.settings)
        if self.monotonic() - self._beat <= limit:
            return False
        self._fired = True
        child = self.child
        if child is not None:
            child.signal_group(signal.SIGKILL)
        with contextlib.suppress(Exception):
            log_event(self.settings, {"event": "hang", "silent_s": round(self.monotonic() - self._beat, 1)})
            update_state(self.settings, {"state": "hang", "child_pid": None, "pid": None,
                                         "last_error": f"watchdog: no beat for over {limit:.0f} s"}, wait_s=0.5)
        self.exit_now(EXIT_HANG)
        return True

    def _watchdog_thread(self) -> None:
        def loop() -> None:
            while not self._fired:
                time.sleep(1.0)
                with contextlib.suppress(Exception):
                    self.watchdog_check()
        threading.Thread(target=loop, name="judge-open-watchdog", daemon=True).start()

    # -- config
    def _reload(self, *, first: bool = False) -> None:
        try:
            mtime = self.config_path.stat().st_mtime
        except OSError:
            mtime = None
        if not first and mtime == self._mtime:
            return
        try:
            settings = self.load(self.config_path)
        except Exception as exc:
            if first:
                raise
            if self.settings is not None:
                log_event(self.settings, {"event": "config", "error": f"{type(exc).__name__}: {exc}"[:300],
                                          "kept": "the previous config"})
            self._mtime = mtime
            return
        self._mtime = mtime
        if not first and self.settings is not None:
            log_event(settings, {"event": "config", "reloaded": str(self.config_path)})
        self.settings = settings

    # -- the run
    def run(self, *, watchdog: bool = True) -> int:
        try:
            self._reload(first=True)
        except Exception as exc:  # noqa: BLE001
            print(f"judge-open watch: cannot read the config {self.config_path}: {exc}", file=sys.stderr)
            return EXIT_CONFIG
        s = self.settings
        assert s is not None
        own = DiscoveryLock(own_lock_path(s))
        try:
            own.acquire(0.0)
        except (DiscoveryBusy, OSError) as exc:
            print(f"judge-open watch: busy: {exc}", file=sys.stderr)
            return EXIT_BUSY
        code = EXIT_OK
        try:
            sleep_min = self._start()
            if watchdog:
                self._watchdog_thread()
            if sleep_min:
                self._crash_sleep(sleep_min)
            while not self._stop and not self.exit_reason:
                if self.max_polls is not None and self.polls >= self.max_polls:  # (tests)
                    self.exit_reason = "max polls"
                    break
                self._poll()
                if self._stop or self.exit_reason:
                    break
                self._nap(self._settings().discovery.judge_open_poll_s)
        except Exception as exc:  # noqa: BLE001 - noted in the state file, then launchd restarts it
            code = EXIT_CRASH
            self.exit_reason = "crashed"
            text = f"{type(exc).__name__}: {exc}"[:500]
            with contextlib.suppress(Exception):
                log_event(self._settings(), {"event": "crash", "error": text,
                                             "trace": traceback.format_exc()[-2000:]})
                update_state(self._settings(), {"last_error": text})
        finally:
            self._stop_child()
            end = "stopped" if self._stop or self.exit_reason == "max polls" else self.exit_reason or "stopped"
            with contextlib.suppress(Exception):
                update_state(self._settings(), {"state": end, "pid": None, "child_pid": None,
                                                "beat_ms": self.wall_ms(), "ended_ms": self.wall_ms()})
                log_event(self._settings(), {"event": "end", "state": end, "polls": self.polls, "ticks": self.ticks})
            own.release()
        return code

    def _settings(self) -> Settings:
        assert self.settings is not None
        return self.settings

    def _start(self) -> int:
        """The start log, a child left by a hard kill (reported, not killed), the crash loop:
        returns the minutes to sleep first (0: none)."""
        s = self._settings()
        now = self.wall_ms()
        st = read_state(s)
        starts = [x for x in st.get("starts") or [] if isinstance(x, dict) and now - int(x.get("ms") or 0) < HOUR_MS]
        starts = (starts + [{"ms": now, "prev": st.get("state")}])[-30:]
        recent = [x for x in starts if now - int(x["ms"]) <= CRASH_WINDOW_MS]
        fields: dict[str, Any] = {"mode": "watch", "pid": self.pid, "started_ms": now, "starts": starts,
                                  "state": "starting", "beat_ms": now, "orphan": None}
        old = st.get("child_pid")
        if pid_alive(old):
            fields["orphan"] = {"pid": old, "seen_ms": now,
                                "note": "a tick left by a hard kill is still running (reported, not killed)"}
            log_event(s, {"event": "orphan", "pid": old})
        sleep_min = 0
        if len(recent) > CRASH_STARTS:  # the count of sleeps goes back to 0 once a start ran 30 minutes
            n = int(st.get("crash_sleeps") or 0) + 1
            sleep_min = min(CRASH_SLEEP_MIN[0] * 2 ** (n - 1), CRASH_SLEEP_MIN[1])
            fields["crash_sleeps"] = n
        self._crash_sleeps = int(fields.get("crash_sleeps", st.get("crash_sleeps") or 0))
        update_state(s, fields)
        log_event(s, {"event": "start", "starts_10min": len(recent), "crash_sleep_min": sleep_min,
                      "prev": st.get("state"), "last_error": st.get("last_error")})
        return sleep_min

    def _crash_sleep(self, minutes: int) -> None:
        s = self._settings()
        until = self.wall_ms() + minutes * MINUTE_MS
        update_state(s, {"state": "crash loop", "crash_until_ms": until, "beat_ms": self.wall_ms()})
        end = self.monotonic() + minutes * 60.0
        while not self._stop and self.monotonic() < end:
            self.beat()
            self.sleep(self.step_s)
        update_state(s, {"crash_until_ms": None})

    def _nap(self, seconds: float) -> None:
        """Sleep ``seconds`` in steps (a stop is seen within a step); a wall clock that ran over a
        minute past the monotonic one meanwhile is a wake (or a clock jump)."""
        w0, m0 = self.wall_ms(), self.monotonic()
        end = m0 + seconds
        while not self._stop and self.monotonic() < end:
            self.beat()
            self.sleep(min(self.step_s, max(0.0, end - self.monotonic())))
        jump = (self.wall_ms() - w0) - (self.monotonic() - m0) * 1000.0
        if jump > WAKE_JUMP_MS:
            self._woke(int(jump))

    def _woke(self, jump_ms: int) -> None:
        """A wake: budgets and back-off are read again at the next poll anyway (by wall time); the
        first tick waits one poll for the network."""
        s = self._settings()
        self._hold_until_ms = self.wall_ms() + int(s.discovery.judge_open_poll_s * 1000)
        log_event(s, {"event": "wake", "jump_s": round(jump_ms / 1000.0, 1)})
        update_state(s, {"last_wake_ms": self.wall_ms()})

    def _poll(self) -> None:
        self.polls += 1
        self.beat()
        self._reload()
        s = self._settings()
        d = s.discovery
        now = self.wall_ms()
        rss = self.rss()
        if rss is not None:
            self._peak_mb = max(self._peak_mb, rss)
        fields: dict[str, Any] = {"mode": "watch", "pid": self.pid, "beat_ms": now, "rss_mb": rss,
                                  "rss_peak_mb": self._peak_mb or None, "started_ms": self._started_ms}
        if rss is not None and rss > d.judge_open_rss_restart_mb:
            self.exit_reason = "restart (memory)"
            log_event(s, {"event": "restart", "why": "memory", "rss_mb": rss})
            update_state(s, fields)
            return
        if self.monotonic() - self._started_mono > d.judge_open_max_uptime_h * 3600.0:
            self.exit_reason = "restart (uptime)"
            log_event(s, {"event": "restart", "why": "uptime"})
            update_state(s, fields)
            return
        if self._crash_sleeps and self.monotonic() - self._started_mono >= 3 * CRASH_WINDOW_MS / 1000.0:
            self._crash_sleeps = 0
            fields["crash_sleeps"] = 0  # it runs: a later crash loop starts again at the first sleep
        st = read_state(s)
        seen = self.look_fn(s, now, st)
        state = seen["result"]
        if seen.get("work"):
            if now < self._hold_until_ms:
                state = "waiting (wake)"
            elif now < self._next_tick_ms:
                state = f"waiting until {iso(self._next_tick_ms)} (after {st.get('result')})"
            else:
                self._tick()
                st = read_state(s)
                state = f"after tick ({st.get('result')})"
        fields |= {"state": state, "watch_detail": seen.get("detail") or "", "pending_fresh": seen.get("pending_fresh"),
                   "budgets": seen.get("budgets", st.get("budgets")), "beat_ms": self.wall_ms()}
        update_state(s, fields)
        if state != self._last_result or now - self._last_idle_log >= HOUR_MS:
            log_event(s, {"event": "poll", "state": state, "detail": seen.get("detail") or "",
                          "pending_fresh": seen.get("pending_fresh"), "rss_mb": rss})
            self._last_idle_log = now
        self._last_result = state

    def _tick(self) -> None:
        """One tick as a child process, waited for (beating) up to its hard deadline."""
        s = self._settings()
        d = s.discovery
        self.ticks += 1
        child = self.spawn(self.config_path, self.pid)
        self.child = child
        update_state(s, {"child_pid": child.pid, "state": "judging", "beat_ms": self.wall_ms()})
        deadline = self.monotonic() + d.judge_open_max_tick_s + TICK_GRACE_S + 60.0
        code = child.poll()
        killed = ""
        while code is None:
            self.beat()
            if self._stop:
                self._stop_child()
                killed = "stopped"
                break
            if self.monotonic() > deadline:
                child.signal_group(signal.SIGKILL)
                killed = "past its deadline"
                self._wait_child(CHILD_STOP_S)
                break
            self.sleep(self.step_s)
            code = child.poll()
        code = child.poll()
        self.child = None
        st = read_state(s)
        result = str(st.get("result") or "")
        fields: dict[str, Any] = {"child_pid": None, "tick_exit": code, "tick_peak_mb": getattr(child, "peak_mb", None)}
        if killed or code not in (EXIT_OK, None):
            fields["last_error"] = f"tick {'killed: ' + killed if killed else f'exit {code}'} ({result})"
            log_event(s, {"event": "tick", "exit": code, "killed": killed, "result": result})
        if killed or code != EXIT_OK or result.startswith(("memory", "backend", "errors", "busy", "error")):
            self._next_tick_ms = self.wall_ms() + int(d.judge_open_interval_s * 1000)
        update_state(s, fields)

    def _wait_child(self, seconds: float) -> None:
        child = self.child
        if child is None:
            return
        end = self.monotonic() + seconds
        while child.poll() is None and self.monotonic() < end:
            self.sleep(min(0.2, self.step_s))

    def _stop_child(self) -> None:
        """SIGTERM to the tick's group (it cancels its judgement: the request stays pending), then
        SIGKILL after CHILD_STOP_S."""
        child = self.child
        if child is None or child.poll() is not None:
            return
        child.signal_group(signal.SIGTERM)
        self._wait_child(CHILD_STOP_S)
        if child.poll() is None:
            child.signal_group(signal.SIGKILL)
            self._wait_child(2.0)


# ------------------------------------------------------------------------------------ status


def status(settings: Settings, now_ms: int | None = None) -> dict[str, Any]:
    """The state file and the gates as they are now (``apab discover judge-open status``)."""
    now = wall_now_ms() if now_ms is None else now_ms
    st = read_state(settings)
    beat = st.get("beat_ms")
    out = {
        "enabled": settings.discovery.judge_open,
        "watcher_running": held(own_lock_path(settings)),
        "lock_pid": lock_pid(own_lock_path(settings)),
        "night_judge": held(night_lock_path(settings)),
        "pause": read_pause(settings, now),
        "beat_age_s": round((now - beat) / 1000.0, 1) if isinstance(beat, int) else None,
        "now": look(settings, now, st),
        "state": st,
    }
    return out


def status_line(info: Mapping[str, Any]) -> str:
    st = info.get("state") or {}
    now = info.get("now") or {}
    today = st.get("today") or {}
    v = today.get("verdicts") or {}
    b = now.get("budgets") or st.get("budgets") or {}

    def bud(name: str) -> str:
        x = b.get(name)
        return f"{x[0]}/{x[1]}" if isinstance(x, list) and len(x) == 2 else "-"

    mode = st.get("mode") or "-"
    run = "running" if info.get("watcher_running") else "not running"
    return (f"judge on open: {'on' if info.get('enabled') else 'off'} ({now.get('result')}"
            f"{': ' + now['detail'] if now.get('detail') else ''}); {mode} {run}, state {st.get('state') or '-'}, "
            f"beat {info.get('beat_age_s')} s ago, rss {st.get('rss_mb')} MB (peak {st.get('rss_peak_mb')}); "
            f"today {today.get('judged', 0)} judged (valid {v.get('valid', 0)} / invalid {v.get('invalid', 0)} / "
            f"uncertain {v.get('uncertain', 0)}), median delay {today.get('delay_s_median')} s; budget hour "
            f"{bud('hour')}, 5h {bud('5h')}, day {bud('day_own')} (all judgements {bud('day_total')}); last tick "
            f"{iso(st.get('ts')) or '-'} ({st.get('result') or '-'})")


# ------------------------------------------------------------------------------------ entry point


def watch_main(config_path: Path) -> int:
    """The resident watcher with SIGTERM / SIGINT as a graceful stop."""
    watcher = Watcher(config_path)

    def stop(signum: int, _frame: Any) -> None:
        watcher.request_stop(signal.Signals(signum).name)

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    return watcher.run()


def main(argv: Sequence[str] | None = None) -> int:
    """The lean entry point (no typer / rich / observe imports): ``python -m
    apab.discovery.judge_open watch|run --config FILE``. The LaunchAgent and the watcher's ticks
    use it; ``apab discover judge-open watch`` hands over to it (exec)."""
    p = argparse.ArgumentParser(prog="python -m apab.discovery.judge_open")
    sub = p.add_subparsers(dest="cmd", required=True)
    w = sub.add_parser("watch")
    w.add_argument("--config", required=True)
    r = sub.add_parser("run")
    r.add_argument("--config", required=True)
    r.add_argument("--json", action="store_true")
    r.add_argument("--dry-run", action="store_true")
    r.add_argument("--max-judgements", type=int, default=None)
    r.add_argument("--under-watch", action="store_true")
    r.add_argument("--parent-pid", type=int, default=None)
    a = p.parse_args(argv)
    if a.cmd == "watch":
        return watch_main(Path(a.config))
    from apab.discovery.judge_open_tick import tick_main  # noqa: PLC0415 - the heavy half

    return tick_main(Path(a.config), as_json=a.json, dry_run=a.dry_run, max_judgements=a.max_judgements,
                     under_watch=a.under_watch, parent_pid=a.parent_pid)


if __name__ == "__main__":  # pragma: no cover - the LaunchAgent / the watcher's tick
    sys.exit(main())
