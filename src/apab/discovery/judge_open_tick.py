"""One tick of the judge on the first window (``apab discover judge-open run``): the heavy half of
``apab.discovery.judge_open`` (it imports the judging code; the watcher never does).

Gates, in order; each ends the tick at once with ``result`` in the state file (exit 0 unless
said): ``off``; ``refused`` (``verify_requests_change_status`` true, exit 1); ``paused``; ``busy``
(another watcher or tick holds ``judge_open.lock``); ``night judge`` (the nightly ``verify`` step
announced itself or holds ``judging.lock``); ``backing off``; ``budget (<which>)``; ``idle``
(nothing fresh to judge; only now is observe.db read); ``memory``; ``backend`` (the billing guard
refused, or not logged in: exit 1, a 60-minute back-off). Then :class:`DayJudge` judges the
fresh open requests (``judge_open_parallel`` at a time), checking before EACH new judgement the
pause file, the night, the budgets, memory and the tick's time limit; it reads the requests
again after each batch and goes on until none is left or ``judge_open_max_tick_s``. A judgement
still in flight ``TICK_GRACE_S`` after that is cancelled (its ``claude`` child killed; the request
stays pending). SIGTERM / SIGINT: the same, at once; the state says ``stopped``.

What a tick writes: ``verification_results`` rows exactly as the night writes them but with
``source_trigger = 'open_day'``, the ``llm_calls`` rows of its calls, the state file and the log.
No status, no template, no catalog market, nothing in observe.db (the night's guards: decide
only, ``request_settings(judge=True)``, no Gamma client). It takes NO discovery lock: like
``apab discover judge`` it only reads relationships and markets and writes those two tables.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import signal
import sys
import threading
import time
from collections.abc import Callable, Mapping
from datetime import datetime
from pathlib import Path
from typing import Any

from apab.config import Settings, load_settings
from apab.discovery.judge_open import (
    DAY_MS,
    EXIT_HANG,
    EXIT_OK,
    EXIT_REFUSED,
    HOUR_MS,
    MINUTE_MS,
    OPEN,
    RETRY_MS,
    SOURCE,
    TICK_GRACE_S,
    JudgingLock,
    backoff,
    budget_left,
    budgets,
    day_eligible,
    day_start,
    held,
    iso,
    iso_ms,
    judging_lock_path,
    log_event,
    night_lock_path,
    observe_db_file,
    own_lock_path,
    read_pause,
    read_state,
    update_state,
    wall_now_ms,
)
from apab.discovery.llm import ClaudeCLIBackend, LLMBackend, LLMError
from apab.discovery.pipeline import STOP_COST_CAP, STOP_USAGE_LIMIT, STOP_WINDOW
from apab.discovery.runlock import DiscoveryBusy, DiscoveryLock
from apab.discovery.verify import (
    NIGHT_DONE,
    NIGHT_TIME,
    NightJudge,
    NightReport,
    VerifyRequest,
    _quantile,
    _verifiable,
    judgeable,
)
from apab.models import Relationship
from apab.storage.db import Database, utc_now_iso

BACKOFF_MAX_MIN = 300.0
COST_BACKOFF_MIN = 30.0
ERRORS_IN_A_ROW = 3
ERRORS_BACKOFF_MIN = 10.0
AUTH_BACKOFF_MIN = 60.0
RESULT_ERRORS, RESULT_AUTH = "errors", "auth"

# ``claude`` children of this process (pids), killed on every exit path (``kill_children``)
CHILDREN: set[int] = set()
_CHILDREN_LOCK = threading.Lock()


def kill_children() -> list[int]:
    """SIGKILL every ``claude`` child this process started that is still running; never raises."""
    with _CHILDREN_LOCK:
        pids = sorted(CHILDREN)
    for pid in pids:
        with contextlib.suppress(ProcessLookupError, PermissionError, OSError):
            os.kill(pid, signal.SIGKILL)
    return pids


def track_children(backend: Any) -> Any:
    """A ClaudeCLIBackend whose ``claude`` children are registered in CHILDREN while they run (the
    backend's own runner, with the pid kept): its timeout and cancellation kill them as usual; the
    tick's watchdog and exit paths can kill them too."""
    if not isinstance(backend, ClaudeCLIBackend):
        return backend

    async def run(cmd: list[str], stdin_text: str, env: dict[str, str]) -> tuple[int, str, str]:
        os.makedirs(backend.workdir, exist_ok=True)
        proc = await asyncio.create_subprocess_exec(*cmd, stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
                                                    stderr=asyncio.subprocess.PIPE, env=env, cwd=backend.workdir)
        with _CHILDREN_LOCK:
            CHILDREN.add(proc.pid)
        try:
            out, err = await asyncio.wait_for(proc.communicate(stdin_text.encode()), timeout=backend.timeout_s)
        except TimeoutError:
            proc.kill()
            await proc.wait()
            raise LLMError(f"claude CLI timed out after {backend.timeout_s:.0f}s") from None
        except BaseException:
            if proc.returncode is None:
                with contextlib.suppress(ProcessLookupError):
                    proc.kill()
            raise
        finally:
            with _CHILDREN_LOCK:
                CHILDREN.discard(proc.pid)
        return proc.returncode or 0, out.decode(errors="replace"), err.decode(errors="replace")

    backend._runner = run
    return backend


def available_mb() -> float | None:
    from apab.observe.doctor import read_available_memory  # noqa: PLC0415 - shared with the doctor

    b = read_available_memory()
    return None if b is None else b / 1e6


class DayJudge(NightJudge):
    """The nightly judge on the fresh open requests (see the module docstring)."""

    source = SOURCE

    def __init__(self, db: Database, settings: Settings, backend: LLMBackend | None, night: NightReport, *,
                 observe_db: str | Path, judging: JudgingLock, state: dict[str, Any],
                 wall_ms: Callable[[], int] | None = None, monotonic: Callable[[], float] = time.monotonic,
                 clock: Callable[[], datetime] | None = None, avail_mb: Callable[[], float | None] = available_mb,
                 max_judgements: int | None = None, beat: Callable[[], None] | None = None):
        super().__init__(db, settings, backend, night, observe_db=observe_db, lock=_NoLock(), wall_ms=wall_ms,
                         monotonic=monotonic, clock=clock)
        self.judging = judging
        self.state = state
        self.avail_mb = avail_mb
        self.max_judgements = max_judgements
        self.beat = beat or (lambda: None)
        self.stop_reason = ""
        self.in_a_row = 0
        self.succeeded = False
        self.left_to_night = 0
        self.waiting_retry = 0
        self.last_judged: dict[str, Any] | None = None

    # -- what it picks
    def _plan(self) -> tuple[str | None, list[str], dict[str, list[VerifyRequest]], dict[str, str]]:
        night = self.night
        uid, pending = self.pending()
        night.obs_uid, night.observe_error = uid, self.report.observe_error
        mine = [r for r in pending if r.trigger == OPEN]
        night.pending_before = {OPEN: len(mine)}
        fresh, self.left_to_night, self.waiting_retry = day_eligible(mine, self.wall_ms(), self.settings,
                                                                     self.state.get("attempts") or {})
        order = list(dict.fromkeys(r.rid for r in fresh))
        groups: dict[str, list[VerifyRequest]] = {}
        for r in fresh:
            groups.setdefault(r.rid, []).append(r)
        for g in groups.values():
            g.sort(key=lambda r: (r.requested_ms, r.req_id))
        night.waiting = {OPEN: len(order)}
        return uid, order, groups, dict.fromkeys(order, OPEN)

    def night_allowance(self, now_ms: int) -> dict[str, int]:
        left, _ = budget_left(budgets(self.db, self.settings, now_ms))
        n = int(self.night.waiting.get(OPEN, 0))
        allowed = n if left is None else min(n, left)
        if self.max_judgements is not None:
            allowed = min(allowed, max(0, self.max_judgements - self.night.judged))
        self.night.allowed = {OPEN: allowed}
        return {OPEN: allowed}

    # -- before each judgement
    def _may_start(self) -> bool:
        self.beat()
        if self.stop_reason:
            return False
        now = self.wall_ms()
        why = ""
        if read_pause(self.settings, now) is not None:
            why = "paused"
        elif held(night_lock_path(self.settings)):
            why = "night judge"
        else:
            _, first = budget_left(budgets(self.db, self.settings, now))
            if first:
                why = f"budget ({first})"
            elif self.max_judgements is not None and self.night.judged >= self.max_judgements:
                why = "max judgements"
            else:
                mb = self.avail_mb()
                if mb is not None and mb < self.settings.discovery.judge_open_min_available_mb:
                    why = "memory"
        if why:
            self.stop_reason = why
            return False
        return True

    # -- one judgement
    async def _judge(self, uid: str, rel: Relationship, group: list[VerifyRequest], kind: str) -> None:
        night = self.night
        if not self.judging.enter():
            self._give_back(kind)
            self.stop_reason = self.stop_reason or "night judge"
            self._halt = True
            return
        try:
            done = self.db.answered_among(uid, [r.req_id for r in group])
            group = [r for r in group if r.req_id not in done]
            may = judgeable if self.settings.discovery.verify_judge_any_status else _verifiable
            settled = self._settle(uid, rel.id, group, may_verify=may) if group else None
            if settled is None:  # answered meanwhile (the night, a sample's verdict): no call
                self._give_back(kind)
                return
            rel, group = settled
            attempts = self.state.setdefault("attempts", {})
            before = attempts.get(rel.id)
            n = int(before[0]) if isinstance(before, list) and before else 0
            attempts[rel.id] = [n + 1, self.wall_ms() + RETRY_MS]  # counted before: a crash counts it too
            self._save({"attempts": attempts})
            errors, stopped, judged = night.errors, night.stopped, night.judged
            since = utc_now_iso()
            try:
                await super()._judge(uid, rel, group, kind)
            except asyncio.CancelledError:  # a stop or the tick's limit: not the relationship's failure
                self._restore(rel.id, before)
                raise
            if night.stopped != stopped:  # usage limit, cost cap, call window: not its failure either
                self._restore(rel.id, before)
                self.stop_reason = self.stop_reason or str(night.stopped)
            elif night.errors > errors:
                self.in_a_row += 1
                auth = self.db.last_failed_call("LLMAuthError", since)
                if auth is not None:
                    self.stop_reason = RESULT_AUTH
                    self._halt = True
                elif self.in_a_row >= ERRORS_IN_A_ROW:
                    self.stop_reason = RESULT_ERRORS
                    self._halt = True
            else:
                self.in_a_row = 0
                attempts.pop(rel.id, None)
                self._save({"attempts": attempts})
                if night.judged > judged:
                    self.succeeded = True
                    self.last_judged = {"rid": rel.id, "ms": self.wall_ms(),
                                        "verdict": "invalid" if rel.id in night.invalid else "valid/uncertain"}
        finally:
            self.judging.leave()
            self.beat()

    def _restore(self, rid: str, before: Any) -> None:
        attempts = self.state.setdefault("attempts", {})
        if before is None:
            attempts.pop(rid, None)
        else:
            attempts[rid] = before
        self._save({"attempts": attempts})

    def _save(self, fields: Mapping[str, Any]) -> None:
        with contextlib.suppress(OSError):
            update_state(self.settings, fields)

    async def run_day(self, deadline: float) -> None:
        """One pass: plan, allowance, judge (no lock but judging.lock per judgement; no conflict
        pass, no recheck: those stay nightly)."""
        uid, order, groups, _ = self._plan()
        self._allowed = self.night_allowance(self.wall_ms())  # type: ignore[assignment]
        if uid is None or not order:
            return
        self._deadline = deadline
        await self._judge_all(uid, order, groups)


class _NoLock:
    """The discovery lock the day judge does NOT take (amendment A)."""

    def acquire(self, wait_s: float = 0.0) -> None:
        return None

    def release(self) -> None:
        return None


def _prune_attempts(attempts: Mapping[str, Any], now_ms: int) -> dict[str, Any]:
    return {rid: v for rid, v in attempts.items()
            if isinstance(v, list) and len(v) >= 2 and now_ms - int(v[1]) < DAY_MS}


def today_counts(db: Database, now_ms: int) -> dict[str, Any]:
    """The day judge's own judgements of the UTC day, from the rows (so a restart loses nothing)."""
    rows = db.source_rows_since(day_start(now_ms), SOURCE)
    verdicts = {"valid": 0, "invalid": 0, "uncertain": 0}
    for r in rows:
        if r.get("verdict") in verdicts:
            verdicts[str(r["verdict"])] += 1
    judge = [int(r["done_ms"]) - int(r["picked_ms"]) for r in rows if r.get("picked_ms") is not None]
    delay = [int(r["done_ms"]) - int(r["requested_ms"]) for r in rows if r.get("requested_ms") is not None]
    med_j, med_d = _quantile(judge, 0.5), _quantile(delay, 0.5)
    return {"judged": len({(r["rid"], r["def_hash"]) for r in rows}), "calls": sum(int(r["calls"] or 0) for r in rows),
            "verdicts": verdicts,
            "wrong_direction": sum(1 for r in rows if r.get("failure_category") == "wrong_direction"),
            "judge_s_median": None if med_j is None else round(med_j / 1000.0, 1),
            "delay_s_median": None if med_d is None else round(med_d / 1000.0, 1)}


async def run_tick(settings: Settings, *, backend_factory: Callable[[Settings], Any] | None = None,
                   dry_run: bool = False, max_judgements: int | None = None, under_watch: bool = False,
                   wall_ms: Callable[[], int] = wall_now_ms, monotonic: Callable[[], float] = time.monotonic,
                   avail_mb: Callable[[], float | None] = available_mb, clock: Callable[[], datetime] | None = None,
                   beat: Callable[[], None] | None = None) -> dict[str, Any]:
    """One tick (see the module docstring); returns its summary (also merged into the state file,
    except in a dry run, which writes nothing). ``exit`` in the summary: the process's exit code."""
    d = settings.discovery
    start = wall_ms()
    st = read_state(settings)
    out: dict[str, Any] = {"ts": start, "result": "", "detail": "", "exit": EXIT_OK, "dry_run": dry_run}

    def end(result: str, detail: str = "", **fields: Any) -> dict[str, Any]:
        out.update(fields)
        out["result"], out["detail"] = result, detail
        if not dry_run:
            _finish(settings, st, out, wall_ms())
        return out

    if not d.judge_open:
        return end("off", "discovery.judge_open is false")
    if d.verify_requests_change_status:
        return end("refused", "discovery.verify_requests_change_status is true: the judge never changes a status",
                   exit=EXIT_REFUSED)
    pause = read_pause(settings, start)
    if pause is not None:
        return end("paused", f"until {pause.get('until') or 'resumed'}")
    own = DiscoveryLock(own_lock_path(settings))
    have_own = False
    if not dry_run:
        if under_watch and held(own_lock_path(settings)):
            pass  # the watcher that started this tick holds it
        else:
            try:
                own.acquire(0.0)
                have_own = True
            except (DiscoveryBusy, OSError) as exc:
                out.update(result="busy", detail=str(exc)[:300])
                return out  # the state belongs to whoever holds it: nothing written
    try:
        if held(night_lock_path(settings)) or held(judging_lock_path(settings)):
            return end("night judge", "the nightly verify step runs")
        db = Database.reader(settings.general.db_path, max_s=30.0) if dry_run else Database(settings.general.db_path)
        try:
            return await _tick_body(settings, db, st, out, end, backend_factory=backend_factory, dry_run=dry_run,
                                    max_judgements=max_judgements, wall_ms=wall_ms, monotonic=monotonic,
                                    avail_mb=avail_mb, clock=clock, beat=beat)
        finally:
            db.close()
    finally:
        if have_own:
            own.release()


async def _tick_body(settings: Settings, db: Database, st: dict[str, Any], out: dict[str, Any],
                     end: Callable[..., dict[str, Any]], *, backend_factory: Callable[[Settings], Any] | None,
                     dry_run: bool, max_judgements: int | None, wall_ms: Callable[[], int],
                     monotonic: Callable[[], float], avail_mb: Callable[[], float | None],
                     clock: Callable[[], datetime] | None, beat: Callable[[], None] | None) -> dict[str, Any]:
    d = settings.discovery
    now = wall_ms()
    st["attempts"] = _prune_attempts(st.get("attempts") or {}, now)
    off = backoff(st, db, settings, now)
    b = budgets(db, settings, now)
    out["budgets"] = b
    if off is not None:
        return end("backing off", f"{off[1]} until {iso(off[0])}")
    left, first = budget_left(b)
    if left is not None and left <= 0:
        return end(f"budget ({first})")
    if not observe_db_file(settings).is_file():
        return end("idle", f"no {observe_db_file(settings)}")
    night = NightReport(triggers=[OPEN], cap=d.verify_max_per_night, dry_run=dry_run)
    judging = JudgingLock(judging_lock_path(settings))
    judge = DayJudge(db, settings, None, night, observe_db=observe_db_file(settings), judging=judging, state=st,
                     wall_ms=wall_ms, monotonic=monotonic, clock=clock, avail_mb=avail_mb,
                     max_judgements=max_judgements, beat=beat)
    uid, order, groups, _ = judge._plan()
    out |= {"pending_fresh": len(order), "left_to_night": judge.left_to_night, "waiting_retry": judge.waiting_retry}
    if night.observe_error:
        return end("error", f"observe.db: {night.observe_error}")
    if dry_run:
        judge.night_allowance(now)
        out["queue"] = [{"rid": rid, "requests": len(groups[rid]), "profit": groups[rid][0].profit,
                         "age_s": round((now - groups[rid][0].requested_ms) / 1000.0, 1)} for rid in order[:50]]
        out["allowed"] = night.allowed.get(OPEN, 0)
        return end("dry run" if order else "idle")
    if not order:
        return end("idle")
    mb = avail_mb()
    if mb is not None and mb < d.judge_open_min_available_mb:
        return end("memory", f"{mb:.0f} MB available, under {d.judge_open_min_available_mb}")
    if backend_factory is None:
        from apab.daily import subscription_backend  # noqa: PLC0415

        backend_factory = subscription_backend()
    try:
        # in a thread: the subscription factory checks the CLI's login with its own asyncio.run,
        # which cannot start inside this running loop
        backend = await asyncio.to_thread(backend_factory, settings)
    except Exception as exc:  # noqa: BLE001 - BackendRefused (billing guard, not logged in), a missing CLI
        st["backoff_until_ms"] = wall_ms() + int(AUTH_BACKOFF_MIN * MINUTE_MS)
        st["backoff_reason"] = f"backend: {exc}"[:300]
        return end("backend", f"{type(exc).__name__}: {exc}"[:300], exit=EXIT_REFUSED)
    if backend is None:
        return end("backend", "discovery.llm_backend is 'none'", exit=EXIT_REFUSED)
    judge.backend = track_children(backend)
    deadline = monotonic() + float(d.judge_open_max_tick_s)
    stop = ""
    try:
        while True:
            try:
                await asyncio.wait_for(judge.run_day(deadline), timeout=max(0.0, deadline - monotonic()) + TICK_GRACE_S)
            except TimeoutError:
                night.stopped = NIGHT_TIME
            if judge._halt or judge.stop_reason or night.stopped != NIGHT_DONE or monotonic() >= deadline:
                break
            _, again, _, _ = judge._plan()  # requests that arrived meanwhile
            if not again:
                break
    except asyncio.CancelledError:
        stop = "stopped"
        kill_children()
    finally:
        out |= _judge_summary(judge, night)
    now = wall_ms()
    result = stop or _result_of(judge, night)
    _backoff_after(settings, st, judge, night, result, now)
    out["last_judged"] = judge.last_judged
    end(result, night.stop_detail or ("" if result != "errors" else "; ".join(night.messages[:3])))
    if stop:
        raise asyncio.CancelledError
    return out


def _judge_summary(judge: DayJudge, night: NightReport) -> dict[str, Any]:
    return {"judged": night.judged, "calls": night.calls, "answered": night.answered, "reused": night.reused,
            "errors": night.errors, "messages": night.messages[:5],
            "verdicts": night.verdicts.get(OPEN, {}), "invalid": len(night.invalid)}


def _result_of(judge: DayJudge, night: NightReport) -> str:
    if judge.stop_reason:
        return judge.stop_reason
    if night.stopped == NIGHT_TIME:
        return "time"
    if night.stopped not in (NIGHT_DONE, "cap"):
        return str(night.stopped)
    return "done" if night.judged or night.answered else "idle"


def _backoff_after(settings: Settings, st: dict[str, Any], judge: DayJudge, night: NightReport, result: str,
                   now: int) -> None:
    """The back-off of section 2.3 after a tick (one probe per period, never a storm)."""
    d = settings.discovery
    resume = iso_ms(night.resume_after)
    if night.stopped == STOP_USAGE_LIMIT:
        n = int(st.get("consecutive_limits") or 0) + 1
        st["consecutive_limits"] = n
        wait = min(d.judge_open_backoff_min * 2 ** (n - 1), BACKOFF_MAX_MIN)
        st["backoff_until_ms"] = resume if resume is not None and resume > now else now + int(wait * MINUTE_MS)
        st["backoff_reason"] = "usage limit"
    elif night.stopped in (STOP_COST_CAP, STOP_WINDOW):
        st["backoff_until_ms"] = resume if resume is not None and resume > now else now + int(COST_BACKOFF_MIN * MINUTE_MS)
        st["backoff_reason"] = str(night.stopped)
    elif result == RESULT_AUTH:
        st["backoff_until_ms"] = now + int(AUTH_BACKOFF_MIN * MINUTE_MS)
        st["backoff_reason"] = "auth: the Claude Code CLI is not logged in, or bills an API key"
    elif result == RESULT_ERRORS:
        st["backoff_until_ms"] = now + int(ERRORS_BACKOFF_MIN * MINUTE_MS)
        st["backoff_reason"] = f"{ERRORS_IN_A_ROW} failed judgements in a row"
    if judge.succeeded:
        st["consecutive_limits"] = 0


def _finish(settings: Settings, st: dict[str, Any], out: dict[str, Any], now: int) -> None:
    """The tick's keys of the state file, and its log line (when it judged or its result changed,
    else one idle line an hour)."""
    db_today: dict[str, Any] = {}
    with contextlib.suppress(Exception):
        reader = Database.reader(settings.general.db_path, max_s=10.0)
        try:
            db_today = today_counts(reader, now)
        finally:
            reader.close()
    day = iso(day_start(now))
    counters = st.get("day") if isinstance(st.get("day"), dict) and st["day"].get("date") == day else {"date": day}
    for k in ("reused", "errors"):
        counters[k] = int(counters.get(k) or 0) + int(out.get(k) or 0)
    counters["ticks"] = int(counters.get("ticks") or 0) + 1
    fields = {
        "ts": now, "result": out["result"], "detail": out.get("detail") or "", "enabled": settings.discovery.judge_open,
        "paused": read_pause(settings, now) is not None, "backoff_until_ms": st.get("backoff_until_ms"),
        "backoff_until": iso(st.get("backoff_until_ms")) if isinstance(st.get("backoff_until_ms"), int) else None,
        "backoff_reason": st.get("backoff_reason"), "consecutive_limits": int(st.get("consecutive_limits") or 0),
        "today": db_today | {"reused": counters.get("reused", 0), "errors": counters.get("errors", 0)}, "day": counters,
        "budgets": out.get("budgets"), "pending_fresh": out.get("pending_fresh"),
        "left_to_night": out.get("left_to_night"), "attempts": st.get("attempts") or {}, "tick_pid": None,
        "last_judged": out.get("last_judged") or st.get("last_judged"),
        "last_tick": {k: out.get(k) for k in ("ts", "result", "judged", "calls", "errors", "reused")},
    }
    if fields["backoff_until_ms"] is not None and fields["backoff_until_ms"] <= now:
        fields["backoff_until_ms"] = fields["backoff_until"] = fields["backoff_reason"] = None
    previous = st.get("result")
    with contextlib.suppress(OSError):
        update_state(settings, fields)
    last_idle = st.get("last_idle_log_ms")
    if out.get("judged") or out.get("answered") or out["result"] != previous or not isinstance(last_idle, int) \
            or now - last_idle >= HOUR_MS:
        log_event(settings, {"event": "tick", **{k: v for k, v in out.items() if k not in ("queue",)}}, now)
        with contextlib.suppress(OSError):
            update_state(settings, {"last_idle_log_ms": now})


# ------------------------------------------------------------------------------------ the process


def _watchdog(settings: Settings, parent_pid: int | None, exit_now: Callable[[int], Any] = os._exit,
              period_s: float = 1.0) -> threading.Event:
    """A daemon thread: past the tick's hard deadline (max tick + grace + 120 s), or once the
    watcher that started it is gone, kill the ``claude`` children and end the process. Set the
    returned event to end the thread (the tick is over)."""
    hard = time.monotonic() + settings.discovery.judge_open_max_tick_s + TICK_GRACE_S + 120.0
    done = threading.Event()

    def loop() -> None:
        while not done.wait(period_s):
            orphan = parent_pid is not None and os.getppid() != parent_pid
            if orphan or time.monotonic() > hard:
                kill_children()
                with contextlib.suppress(Exception):
                    log_event(settings, {"event": "tick watchdog", "why": "orphaned" if orphan else "hard deadline"})
                exit_now(EXIT_HANG)
                return

    threading.Thread(target=loop, name="judge-open-tick-watchdog", daemon=True).start()
    return done


def tick_main(config_path: Path, *, as_json: bool = False, dry_run: bool = False, max_judgements: int | None = None,
              under_watch: bool = False, parent_pid: int | None = None,
              backend_factory: Callable[[Settings], Any] | None = None) -> int:
    """One tick as a process: signals cancel it (the request stays pending, the child is killed,
    the state says ``stopped``), a watchdog bounds it, every exit path kills the children."""
    try:
        settings = load_settings(config_path)
    except Exception as exc:  # noqa: BLE001
        print(f"judge-open run: cannot read the config {config_path}: {exc}", file=sys.stderr)
        return 2
    guard = None if dry_run else _watchdog(settings, parent_pid if under_watch else None)

    async def go() -> dict[str, Any]:
        loop = asyncio.get_running_loop()
        task = asyncio.current_task()
        for sig in (signal.SIGTERM, signal.SIGINT):
            with contextlib.suppress(NotImplementedError, RuntimeError):
                loop.add_signal_handler(sig, task.cancel)  # type: ignore[union-attr]
        return await run_tick(settings, backend_factory=backend_factory, dry_run=dry_run,
                              max_judgements=max_judgements, under_watch=under_watch)

    try:
        out = asyncio.run(go())
    except (asyncio.CancelledError, KeyboardInterrupt):
        out = {"result": "stopped", "exit": EXIT_OK}
        with contextlib.suppress(Exception):
            update_state(settings, {"result": "stopped", "ts": wall_now_ms(), "tick_pid": None})
            log_event(settings, {"event": "tick", "result": "stopped"})
    finally:
        kill_children()
        if guard is not None:
            guard.set()
    if as_json:
        print(json.dumps(out, indent=2, default=str))
    elif out.get("result") not in ("idle", "off"):
        print(f"judge-open: {out.get('result')}{': ' + out['detail'] if out.get('detail') else ''}; "
              f"judged {out.get('judged', 0)}, calls {out.get('calls', 0)}")
    return int(out.get("exit") or 0)
