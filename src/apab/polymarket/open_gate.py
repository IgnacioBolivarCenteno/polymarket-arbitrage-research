"""The exchange refuses connections: one gate for every connection open of this machine.

In a measurement the exchange accepted about 458 market-channel connections from one address and
answered every further WebSocket handshake with HTTP 429. Each refused connection retried by
itself (the network back-off, ceiling 30 s), 6 to 7 attempts a second in total, without end. A
refusal is not a network failure: retrying it sooner or more often only asks again for what was
just refused, and puts the address at risk. So:

* A REFUSAL (the server answered the handshake with an HTTP status, 4xx or 5xx:
  :func:`refusal_status`) stops the opening of EVERY connection of every process of this machine.
  A network failure (DNS, timeout, reset) is not a refusal: the feed's back-off handles it.
* While refused, nothing opens except ONE try after a wait (``wait_s``, doubling per refused try
  up to ``wait_max_s``); all processes together make at most one attempt per wait.
* The try accepted: opening resumes at half the pace in force when the refusal came (not below
  ``min_pace`` opens a second, all processes together); the pace doubles back after each
  ``recover_s`` without a refusal, up to the configured pace (the episode ends there).
* A refusal while resuming stops the opening again, the wait going on doubling from where it was.

Both possible ceilings: on simultaneous connections every try is refused (the attempts settle at
one per ``wait_max_s``); on opens per time window the first try is accepted and the slower pace
stays under the window (or halves again).

Shared state: a small JSON file (``path``), written atomically under an exclusive ``flock`` of
``<path>.lock``, read before every open (cached by its size and modification time). A file and
not the coordinator: it works the same with one process or K workers, a worker that restarts
reads it before its first open, a coordinator that is busy or restarting does not delay it, and
it holds nothing but this decision. Times in it are the wall clock (epoch seconds): it goes on
through a sleep of the machine and a reboot, when the monotonic clock stops or restarts, so a wait
is a wait of real time; a next try further away than the longest wait (the clock set back) is due
at once. Without a path
(tests, tools) the state is kept in memory for this process alone.
"""

from __future__ import annotations

import contextlib
import json
import logging
import math
import os
import re
import time
from collections.abc import Awaitable, Callable, Iterator
from pathlib import Path
from typing import Any

log = logging.getLogger("apab.polymarket.ws")

DEFAULT_REFUSAL_WAIT_S = 60.0
DEFAULT_REFUSAL_WAIT_MAX_S = 900.0
DEFAULT_REFUSAL_RECOVER_S = 600.0
MIN_PACE = 1.0  # opens per second, all processes together, after a refusal (the floor of the halving)
FALLBACK_PACE = 10.0  # the pace taken as "earlier" when opening was not paced at all
POLL_S = 5.0  # while refused: how often a waiting process looks at the shared state again
_REJECTED = re.compile(r"rejected[^:]*: HTTP (\d{3})")

REFUSED, RECOVERING, OPEN = "refused", "recovering", "open"
WS_REFUSAL_FILENAME = "ws_refusal.json"  # in <data_dir>/observe: one state for every process of the machine


def refusal_status(exc: BaseException) -> int | None:
    """The HTTP status (400-599) with which the server (or a proxy on the way) answered the
    handshake, else None (a network failure: DNS, timeout, reset, TLS ...). ``websockets``:
    ``InvalidStatus.response.status_code`` (>= 14), ``InvalidStatusCode.status_code`` (legacy),
    and its message "server rejected WebSocket connection: HTTP 429"."""
    for obj in (exc, getattr(exc, "response", None)):
        code = getattr(obj, "status_code", None)
        if isinstance(code, int) and not isinstance(code, bool) and 400 <= code <= 599:
            return int(code)
    m = _REJECTED.search(str(exc))
    if m and 400 <= int(m.group(1)) <= 599:
        return int(m.group(1))
    return None


class OpenGate:
    """See the module docstring. ``full_pace``: the configured opens per second of all processes
    together (inf: not paced). ``set_pace(pace)`` is called with the pace of all processes
    together whenever it changes; ``counts()`` gives (connections up, connections) of this
    process for the log lines."""

    def __init__(self, full_pace: float, *, path: str | os.PathLike[str] | None = None,
                 wall_ms: Callable[[], float] | None = None,
                 sleep: Callable[[float], Awaitable[None]] | None = None,
                 wait_s: float = DEFAULT_REFUSAL_WAIT_S, wait_max_s: float = DEFAULT_REFUSAL_WAIT_MAX_S,
                 recover_s: float = DEFAULT_REFUSAL_RECOVER_S, min_pace: float = MIN_PACE, poll_s: float = POLL_S,
                 who: str = "", set_pace: Callable[[float], None] | None = None,
                 counts: Callable[[], tuple[int, int]] | None = None):
        self.full_pace = float(full_pace) if full_pace and full_pace > 0 else math.inf
        self.path = Path(path) if path else None
        self._wall_ms = wall_ms or (lambda: time.time() * 1000.0)
        if sleep is None:
            import asyncio  # noqa: PLC0415

            sleep = asyncio.sleep
        self._sleep = sleep
        self.wait_s = max(1.0, float(wait_s))
        self.wait_max_s = max(self.wait_s, float(wait_max_s))
        self.recover_s = max(1.0, float(recover_s))
        self.min_pace = max(0.01, float(min_pace))
        self.poll_s = max(0.1, float(poll_s))
        self.who = who or f"pid {os.getpid()}"
        self._set_pace = set_pace
        self._counts = counts
        self._mem: dict[str, Any] | None = None  # the state without a file (or when the file failed)
        self._file_ok = True
        self._cache: tuple[tuple[int, int] | None, dict[str, Any] | None] = (None, None)
        self._lock: Any = None  # asyncio.Lock, made in the running loop
        self._pace: float | None = None  # the pace last handed to set_pace
        self.refused_here = 0  # refused handshakes of this process
        self.tries_here = 0  # tries made by this process
        self.recycles_held = 0  # planned reconnects not made while refused (the feed counts them)

    # ------------------------------------------------------------------ shared state
    def _read_file(self) -> dict[str, Any] | None:
        assert self.path is not None
        try:
            st = self.path.stat()
        except OSError:
            self._cache = (None, None)
            return None
        sig = (st.st_mtime_ns, st.st_size)
        if self._cache[0] == sig:
            return self._cache[1]
        try:
            rec = json.loads(self.path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            rec = None
        rec = rec if isinstance(rec, dict) else None
        self._cache = (sig, rec)
        return rec

    def _read(self) -> dict[str, Any] | None:
        rec = self._read_file() if self.path is not None and self._file_ok else self._mem
        if rec is None or rec.get("state") not in (REFUSED, RECOVERING):
            return None
        try:
            due = float(rec["next_try_s"]) if rec["state"] == REFUSED else None
        except (KeyError, TypeError, ValueError):
            return None
        if due is not None and due > self._clock() + self.wait_max_s + 60.0:  # the clock was set back
            rec = dict(rec, next_try_s=self._clock())
        return rec

    def _clock(self) -> float:
        """Now, in wall-clock seconds."""
        return self._wall_ms() / 1000.0

    def _write(self, rec: dict[str, Any] | None) -> None:
        self._mem = rec
        if self.path is None or not self._file_ok:
            return
        tmp = self.path.with_name(f".{self.path.name}.{os.getpid()}.tmp")
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            tmp.write_text(json.dumps(rec if rec is not None else {"state": OPEN}), encoding="utf-8")
            os.replace(tmp, self.path)
        except OSError as exc:
            self._file_ok = False  # this process goes on alone (memory), never without a gate
            log.warning("ws: cannot write %s (%s): the refusal state is kept in this process only", self.path, exc)
            with contextlib.suppress(OSError):
                tmp.unlink()

    @contextlib.contextmanager
    def _locked(self) -> Iterator[None]:
        """An exclusive lock of the shared state between processes (``flock``; none where it does
        not exist, or without a file: one process alone is serialised by the event loop)."""
        if self.path is None or not self._file_ok:
            yield
            return
        try:
            import fcntl  # noqa: PLC0415
        except ImportError:  # (not on macOS or Linux)
            yield
            return
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            fh = open(self.path.with_name(self.path.name + ".lock"), "a")  # noqa: SIM115
        except OSError:
            yield
            return
        try:
            fcntl.flock(fh.fileno(), fcntl.LOCK_EX)
            yield
        finally:
            with contextlib.suppress(OSError):
                fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
            fh.close()

    def _update(self, fn: Callable[[dict[str, Any] | None, float], dict[str, Any] | None | bool]) -> Any:
        """Read-modify-write under the lock: ``fn(record, now)`` returns the new record (written),
        or False / True to leave it unchanged (returned as is)."""
        with self._locked():
            if self.path is not None:
                self._cache = (None, None)  # read it again under the lock
            rec = self._read()
            now = self._clock()
            out = fn(rec, now)
            if isinstance(out, bool):
                return out
            if out is not None:
                out["updated_s"], out["by"] = now, self.who
            self._write(out)
            return out

    # ------------------------------------------------------------------ the phase
    def _phase(self, rec: dict[str, Any] | None, now: float) -> tuple[str, float]:
        """(open / refused / recovering, the pace of all processes together now)."""
        if rec is None:
            return OPEN, self.full_pace
        if rec["state"] == REFUSED:
            return REFUSED, 0.0
        steps = max(0, math.floor((now - float(rec.get("resumed_s", now))) / self.recover_s))
        pace = float(rec.get("pace", self.min_pace)) * (2.0 ** min(steps, 60))
        if pace >= self._full():
            return OPEN, self.full_pace
        return RECOVERING, pace

    def _full(self) -> float:
        """The full pace as a number (unpaced opening: :data:`FALLBACK_PACE` is the pace halved
        after a refusal, and the one at which the episode ends)."""
        return self.full_pace if math.isfinite(self.full_pace) else FALLBACK_PACE

    def phase(self) -> tuple[str, float]:
        return self._phase(self._read(), self._clock())

    def stops_opening(self) -> bool:
        """While refused: nothing may close a working connection in order to reopen it."""
        return self.phase()[0] == REFUSED

    def _hand_pace(self, pace: float) -> None:
        if pace != self._pace:
            self._pace = pace
            if self._set_pace is not None:
                self._set_pace(pace)

    @staticmethod
    def _clock_text(at_s: float) -> str:
        return time.strftime("%H:%M:%S UTC", time.gmtime(at_s))

    def _up(self) -> str:
        if self._counts is None:
            return ""
        with contextlib.suppress(Exception):
            up, total = self._counts()
            return f"; {up} of {total} connection(s) up here"
        return ""

    # ------------------------------------------------------------------ the feed's calls
    async def admit(self) -> bool:
        """Before every open: returns at once while opening is allowed (False; the pace of the
        moment is handed to ``set_pace`` first), waits while refused, and returns True for the
        one open that is the try (it skips the pacing)."""
        if self._lock is None:
            import asyncio  # noqa: PLC0415

            self._lock = asyncio.Lock()
        async with self._lock:  # one waiter per process looks at the shared state
            while True:
                rec = self._read()
                now = self._clock()
                phase, pace = self._phase(rec, now)
                if phase != REFUSED:
                    if rec is not None and phase == OPEN:
                        self._finish()
                    self._hand_pace(pace)
                    return False
                due = float(rec["next_try_s"])  # type: ignore[index]
                if now >= due:
                    claimed = self._update(self._claim)
                    if isinstance(claimed, dict):
                        self.tries_here += 1
                        log.warning("ws: the exchange refused new connections: trying one now (try %d, after a wait "
                                    "of %.0f s)%s", int(claimed.get("tries") or 0), float(claimed["wait_s"]),
                                    self._up(), extra={"event": "ws_refusal_try"})
                        return True
                    continue
                await self._sleep(min(max(due - now, 0.05), self.poll_s))

    def _claim(self, rec: dict[str, Any] | None, now: float) -> dict[str, Any] | bool:
        """Take the one try of this wait (no other process may take it: the next one is a whole
        wait away from now, whatever this try gives)."""
        if rec is None or rec["state"] != REFUSED or now < float(rec["next_try_s"]):
            return False
        new = dict(rec)
        new["tries"] = int(rec.get("tries") or 0) + 1
        new["next_try_s"] = now + float(rec["wait_s"])
        return new

    def refused(self, status: int, trying: bool) -> None:
        """A handshake answered with HTTP ``status``. ``trying``: it was the try."""
        self.refused_here += 1
        before = self._read()
        was = self._phase(before, self._clock())[0]
        result = self._update(lambda rec, now: self._on_refused(rec, now, status, trying))
        if not isinstance(result, dict) or (was == REFUSED and not trying):
            return  # an open already under way when the refusal came: counted, no line of its own
        when = self._clock_text(float(result["next_try_s"]))
        if trying:
            log.warning("ws: the exchange still refuses new connections (HTTP %d): next try in %.0f s (%s)%s",
                        status, float(result["wait_s"]), when, self._up(), extra={"event": "ws_refused_again"})
        else:
            log.warning("ws: the exchange refuses new connections (HTTP %d)%s: opening stopped for every process%s; "
                        "next try in %.0f s (%s), one at a time", status,
                        " again while resuming" if was == RECOVERING else "", self._up(), float(result["wait_s"]),
                        when, extra={"event": "ws_refused"})

    def _on_refused(self, rec: dict[str, Any] | None, now: float, status: int, trying: bool) -> dict[str, Any]:
        phase, pace = self._phase(rec, now)
        wall = self._wall_ms()
        if rec is not None and phase == REFUSED:
            new = dict(rec)
            new["refusals"] = int(rec.get("refusals") or 0) + 1
            new["status"] = status
            if not trying:  # an open already under way when the refusal came: counted, nothing else
                return new
            wait = min(self.wait_max_s, float(rec["wait_s"]) * 2.0)
        elif rec is not None and phase == RECOVERING:
            new = dict(rec)
            new["refusals"] = int(rec.get("refusals") or 0) + 1
            new["pace_before"] = pace
            wait = min(self.wait_max_s, float(rec["wait_s"]) * 2.0)
        else:  # a new episode
            new = {"refusals": 1, "tries": 0, "since_ms": wall, "pace_before": self._full()}
            wait = self.wait_s
        new.update(state=REFUSED, status=status, wait_s=wait, refused_ms=wall, next_try_s=now + wait)
        new.pop("resumed_s", None)
        new.pop("resumed_ms", None)
        return new

    def accepted(self, trying: bool) -> None:
        """A handshake accepted. The try's acceptance resumes the opening at half the pace."""
        if not trying:
            return
        result = self._update(self._on_try_accepted)
        if isinstance(result, dict):
            log.warning("ws: the exchange accepts connections again: opening resumes at %.2f per second (all "
                        "processes together; was %.2f), doubling after each %.0f s without a refusal%s",
                        float(result["pace"]), float(result["pace_before"]), self.recover_s, self._up(),
                        extra={"event": "ws_refusal_resumed"})

    def _on_try_accepted(self, rec: dict[str, Any] | None, now: float) -> dict[str, Any] | bool:
        if rec is None or rec["state"] != REFUSED:
            return False
        before = min(float(rec.get("pace_before") or self._full()), self._full())
        new = dict(rec)
        new.update(state=RECOVERING, pace=max(self.min_pace, before / 2.0), resumed_s=now,
                   resumed_ms=self._wall_ms())
        return new

    def _finish(self) -> None:
        """The pace is back to full: the episode is over (the record is cleared once)."""
        def fn(rec: dict[str, Any] | None, now: float) -> Any:
            if rec is None or self._phase(rec, now)[0] != OPEN:
                return False
            log.info("ws: the exchange's refusal is over: opening at the full pace again (%d refusal(s), %d tr%s since"
                     " %s)", int(rec.get("refusals") or 0), int(rec.get("tries") or 0),
                     "y" if int(rec.get("tries") or 0) == 1 else "ies",
                     time.strftime("%H:%M UTC", time.gmtime(float(rec.get("since_ms") or 0) / 1000.0)),
                     extra={"event": "ws_refusal_over"})
            return None
        self._update(fn)

    def snapshot(self) -> dict[str, Any]:
        """For the status: ``state`` (open / refused / recovering), since when, the next try, the
        wait, the pace (all processes together), the counts of the episode and of this process."""
        rec = self._read()
        now = self._clock()
        phase, pace = self._phase(rec, now)
        out: dict[str, Any] = {"state": phase, "refused_here": self.refused_here, "tries_here": self.tries_here,
                               "recycles_held": self.recycles_held}
        if rec is None or phase == OPEN:
            return out
        out.update(since_ms=_int(rec.get("since_ms")), refused_ms=_int(rec.get("refused_ms")),
                   status=rec.get("status"), refusals=rec.get("refusals"), tries=rec.get("tries"),
                   wait_s=rec.get("wait_s"))
        if phase == REFUSED:
            out["next_try_ms"] = _int(float(rec["next_try_s"]) * 1000.0)
        else:
            out["resumed_ms"] = _int(rec.get("resumed_ms"))
            out["pace_per_s"] = round(pace, 3)
        return out


def _int(v: Any) -> int | None:
    return int(v) if isinstance(v, int | float) and math.isfinite(v) else None
