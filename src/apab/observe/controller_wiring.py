"""The load controller inside ``apab observe`` (:class:`ControllerWiring`): what the runtime calls,
and what it does with the controller's actions. Built only when ``observe.controller.enabled``;
otherwise the runtime is exactly as without a controller.

* Universe (re)load (:meth:`split`, from ``_install``): the universe keeps the relationships the
  controller has OUT (``ControllerPolicy`` in panel mode; without the panel every selected one is
  there), the runtime evaluates and subscribes only the tracked ones; the out ones are HELD (their
  evaluators kept, nothing subscribed) for the sweep and for a re-add without a reload. A
  ``max_tracked_tokens`` cap is applied here, before anything is subscribed.
* Every evaluation (:meth:`evaluated`): two counters per relationship (evaluations, seconds) and,
  at most once per period per relationship, a sample of its gap for its movement.
* Every ``period_s`` (:meth:`period`, the "controller" job): signals (cheap, see
  :mod:`apab.observe.controller_signals`); the per-relationship inputs only when the controller
  says it may act; then each action LIVE:
  ``shed``: windows close ``shed`` (``Observer.shed``), the coverage interval ends ``shed``, the
  ``obs_universe`` row gets ``tracked = 0``, the tokens no tracked relationship needs any more are
  unsubscribed; ``readd``: the tokens are subscribed, coverage starts (an interval opens once
  every book is usable), the relationship is evaluated as soon as its books arrive (the usability
  drain marks it dirty; it is also marked dirty at once).
  Decision rows go to ``obs_controller``; every change of level and every batch of actions also
  gets ONE line in the observer's log (:func:`log_line`).
* The sweep (:mod:`apab.observe.sweep`, the "sweep" job) rotates over the held relationships on
  the public CLOB client; its promotions go to the controller at the next period.
"""

from __future__ import annotations

import asyncio
import dataclasses
import logging
import time
from collections.abc import Mapping
from typing import Any

from apab.observe.controller import (
    Controller,
    ControllerPolicy,
    Decision,
    RelInput,
    decision_rows,
)
from apab.observe.controller_signals import SignalsAdapter
from apab.observe.stall import in_thread
from apab.observe.sweep import Sweep, SweepTarget

log = logging.getLogger(__name__)

H48_MS = 48 * 3_600_000
SLEEP_JUMP_S = 10.0  # a period this much later than period_s: the process was paused (runtime.SLEEP_GAP_S)


def _iso_ms(text: Any) -> int | None:
    from apab.observe.universe import iso_ms  # noqa: PLC0415

    return iso_ms(text)


def log_line(decision: Decision, sig: Any, why: str = "") -> str:
    """One log line for a period that changed the level or acted: the level (and the hold's
    reason), why (the signals above their marks), the signals, how many were shed / re-added by
    reason."""
    lvl = decision.level if decision.hold is None else f"{decision.level} ({decision.hold})"
    prev = decision.previous if decision.previous_hold is None else f"{decision.previous} ({decision.previous_hold})"
    text = f"controller: level {lvl}" if not decision.changed else f"controller: level {prev} -> {lvl}"
    if why:
        text += f"; why: {why}"
    counts: dict[tuple[str, str], int] = {}
    for a in decision.actions:
        counts[(a.kind, a.reason)] = counts.get((a.kind, a.reason), 0) + 1
    shed = sum(n for (k, _r), n in counts.items() if k == "shed")
    readd = sum(n for (k, _r), n in counts.items() if k == "readd")
    text += f"; shed {shed}, re-added {readd}"
    if counts:
        text += " (" + ", ".join(f"{k} {r}: {n}" for (k, r), n in sorted(counts.items())) + ")"
    if sig is not None:
        vals = sig.as_dict()
        text += "; signals " + " ".join(f"{k}={'-' if v is None else round(v, 1)}" for k, v in vals.items()
                                        if k != "ts_ms")
    return text


def weighted_median(values: list[tuple[float, float]]) -> float:
    """The value at half of the total weight of (value, weight) pairs (the lower one at a tie)."""
    vals = sorted(values)
    half = sum(w for _v, w in vals) / 2.0
    acc = 0.0
    for v, w in vals:
        acc += w
        if acc >= half:
            return v
    return vals[-1][0]


def log_extra(decision: Decision, state: str) -> dict[str, Any]:
    """The fields of the controller's log line in the JSON logs (``apab.observe.logs``): an
    explicit ``event`` - ``controller_shed`` / ``controller_readd`` / ``controller_level`` - so a
    worker's log can be grepped for it (logged with the template "%s" alone, its derived event name
    would be ``apab.observe.controller_wiring:s``), the levels, the counts by kind and reason, and the plain-words state."""
    counts: dict[str, int] = {}
    for a in decision.actions:
        counts[f"{a.kind}_{a.reason}"] = counts.get(f"{a.kind}_{a.reason}", 0) + 1
    kinds = {a.kind for a in decision.actions}
    event = "controller_shed" if "shed" in kinds else "controller_readd" if "readd" in kinds else "controller_level"
    return {"event": event, "level": decision.level, "previous": decision.previous, "hold": decision.hold,
            "actions": counts, "state": state}


class ControllerWiring:
    def __init__(self, rt: Any):
        self.rt = rt
        settings = rt.settings
        self.cfg = settings.observe.controller
        self.ctl = Controller.from_settings(settings)
        self.policy = ControllerPolicy(self.ctl)
        # cpu_pct = the event loop's own CPU (gather runs on the loop): the whole process's also
        # counts the universe preparation thread of every reload, which alone took it over
        # high_cpu_pct on the live feed and shed 40-46% of the relationships with the loop idle
        # (loop delay p95 1 ms, backlog 0). A runtime given its own process_time (tests) keeps it.
        loop_cpu = time.thread_time if rt._process_time is time.process_time else rt._process_time
        self.signals = SignalsAdapter(clock=rt._clock, process_time=loop_cpu)
        self.held: dict[str, Any] = {}  # out relationship -> its evaluator (not evaluated, not subscribed)
        self.entries: dict[str, Any] = {}  # rid -> UniverseEntry of the current universe
        self._eval_n: dict[str, int] = {}
        self._eval_s: dict[str, float] = {}
        self._eval_base: tuple[float, dict[str, float]] = (rt._clock(), {})
        self._gap_at: dict[str, float] = {}  # rid -> monotonic time of its last gap sample
        self._end_ms: dict[str, int | None] = {}  # condition id -> end date ms
        self._gapfns: dict[str, tuple[Any, Any]] = {}  # rid -> (evaluator, gap function) for the sweep
        self._sweep_sig: frozenset[str] | None = None
        self.sweep: Sweep | None = None
        if callable(getattr(rt.clob, "get_books", None)):
            self.sweep = Sweep.from_settings(settings, rt.clob, wall_ms=rt._wall_ms, clock=rt._clock, sleep=rt._sleep)
        self.periods = 0
        self.last_period_ms: float | None = None
        self.last_inputs_ms: float | None = None
        self.last_snapshot_ms: float | None = None  # the deciding period's share on the event loop
        self.applied = {"shed": 0, "readd": 0}
        self.last_apply: dict[str, float] = {}  # ms each step of the last apply held the loop
        self.busy = False  # a decision is running in a worker thread
        self._pending_reconcile: set[str] | None = None
        self._sleeps_seen = 0  # "sleep" gaps recorded by the runtime so far
        self._last_tick: tuple[float, int] | None = None  # (monotonic s, wall ms) of the last period
        self._startup_seen = False  # the controller saw the start-up (or held for it once)
        self._backlog: list[tuple[float, float]] = []  # (monotonic s, backlog age ms) since the last period
        self._backlog_from: float | None = None  # monotonic s of the last period (the first sample's start)

    # ------------------------------------------------------------------ session
    def open_session(self, store: Any, session_id: int | None) -> None:
        if self.sweep is not None:
            self.sweep.store = store if callable(getattr(store, "record_sweep", None)) else None
            self.sweep.session_id = session_id

    # ------------------------------------------------------------------ universe
    def split(self, universe: Any, evaluators: dict[str, Any], now_ms: int) -> dict[str, Any]:
        """The evaluators to track; the out ones are held."""
        self.entries = {e.relationship_id: e for e in universe.entries}
        panel = {rid for rid, e in self.entries.items() if e.panel}
        ids = {rid for rid in evaluators if rid not in panel}
        if self.busy:  # the controller is deciding in a worker thread: reconciled when it is done
            self._pending_reconcile = ids
        else:
            self.ctl.reconcile(ids)
        if self.cfg.max_tracked_tokens > 0 and not self.busy:
            held = {rid for rid in evaluators if not self.ctl.is_tracked(rid) and rid not in panel}
            rels, rates = self._inputs_for(evaluators, held)
            actions = self.ctl.cap_actions(rels, rates, now_ms)
            live = [a.rid for a in actions if a.rid in self.rt.evaluators]
            if live and self.rt.observer is not None:  # tracked until now: their windows close "shed"
                try:
                    self.rt.observer.shed(live, now_ms)
                except Exception:
                    self.rt._error("observer shed")
            self._log(Decision(now_ms, self.ctl.level, self.ctl.level, tuple(actions)))
        self.held = {rid: ev for rid, ev in evaluators.items() if rid not in panel and not self.ctl.is_tracked(rid)}
        self._gapfns = {rid: v for rid, v in self._gapfns.items() if rid in self.held and v[0] is self.held[rid]}
        self._update_sweep()
        return {rid: ev for rid, ev in evaluators.items() if rid not in self.held}

    def untracked_rows(self) -> list[dict[str, Any]]:
        """``obs_universe`` rows (``tracked = 0``) of the held non-panel relationships."""
        return [e.record_row(tracked=False) for rid, e in self.entries.items() if rid in self.held and not e.panel]

    # ------------------------------------------------------------------ evaluation counters
    def evaluated(self, rid: str, seconds: float, now: float) -> None:
        self._eval_n[rid] = self._eval_n.get(rid, 0) + 1
        self._eval_s[rid] = self._eval_s.get(rid, 0.0) + seconds
        last = self._gap_at.get(rid)
        if last is None or now - last >= self.cfg.period_s:
            self._gap_at[rid] = now
            latest = getattr(self.rt.observer, "latest_gap", None)
            g = latest(rid) if callable(latest) else None
            if g is not None:
                self.ctl.gaps.add(rid, g[0].value)

    # ------------------------------------------------------------------ the backlog between periods
    def backlog_age_ms(self) -> float:
        """Age of the oldest relationship waiting for evaluation, ms (0: none)."""
        since = self.rt._dirty_since
        return max(0.0, (self.rt._clock() - min(since.values())) * 1000.0) if since else 0.0

    async def sample_backlog(self) -> None:
        """The "backlog" job (every ``backlog_sample_s``): one sample of the backlog age."""
        self._backlog.append((self.rt._clock(), self.backlog_age_ms()))

    def take_backlog(self, now: float, at_tick: float | None) -> tuple[float, float] | None:
        """(time-weighted median, max) of the samples since the last period plus the tick's own,
        each standing for the time since the previous one: a sample taken late after a stall
        stands for the whole stall (a stall is never under-counted). None without samples (the
        sampler is off, or a replay without it: the rows then carry no backlog median)."""
        samples, self._backlog = self._backlog, []
        start, self._backlog_from = self._backlog_from, now
        if not samples:
            return None
        if at_tick is not None:
            samples.append((now, at_tick))
        prev = start if start is not None else samples[0][0] - float(self.cfg.backlog_sample_s)
        weighted = []
        for t, age in samples:
            weighted.append((age, max(1e-6, t - prev)))
            prev = t
        return weighted_median(weighted), max(a for a, _w in weighted)

    # ------------------------------------------------------------------ the period
    async def period(self) -> None:
        rt = self.rt
        started = time.perf_counter()
        now_ms = rt._wall_ms()
        sig = self.signals.gather(rt.feed, rt._dirty_since, now_ms)
        bl = self.take_backlog(rt._clock(), sig.backlog_age_ms)
        if bl is not None:
            sig = dataclasses.replace(sig, backlog_p50_ms=round(bl[0], 3), backlog_max_ms=round(bl[1], 3))
        stall = getattr(rt, "stall", None)
        if stall is not None and getattr(stall, "started", False):
            worst = stall.take_period_worst()
            if worst is not None:
                sig = dataclasses.replace(sig, stall_ms=worst)
        if self.sweep is not None:
            promos = self.sweep.take_promotions()
            if promos:
                self.ctl.promote(promos)

        ctl = self.ctl
        level, needs = ctl.assess(sig, self._pause(now_ms))
        if needs:  # snapshots on the loop, the per-relationship work in a worker thread
            t0 = time.perf_counter()
            snap = self._snapshot({**rt.evaluators, **self.held}, set(self.held))
            self.last_snapshot_ms = (time.perf_counter() - t0) * 1000.0
            self.busy = True
            try:
                decision = await in_thread("controller", self._decide, sig, level, snap)
            finally:
                self.busy = False
            if self._pending_reconcile is not None:  # a reload arrived meanwhile
                ids, self._pending_reconcile = self._pending_reconcile, None
                ctl.reconcile(ids)
        else:
            decision = ctl.idle(sig, level)
        self.periods += 1
        if decision.actions:
            await self.apply(decision, now_ms)
        if decision.actions or decision.changed:
            self._log(decision, sig)
        self.last_period_ms = (time.perf_counter() - started) * 1000.0

    def _pause(self, now_ms: int) -> str | None:
        """The process-wide interruption going on now, for the controller's hold: an open
        ``startup`` gap, a ``feed_down`` gap with every connection down, a ``lag`` gap that has
        covered every connection, a ``sleep`` gap recorded since the last period, or a jump of
        either clock between two periods (this job may run before the tick that records the
        sleep)."""
        rt = self.rt
        mono = rt._clock()
        last, self._last_tick = self._last_tick, (mono, now_ms)
        sleeps = int((getattr(rt, "gap_counts", None) or {}).get("sleep", 0))
        slept, self._sleeps_seen = sleeps > self._sleeps_seen, sleeps
        if slept:
            return "sleep"
        if last is not None and max(mono - last[0], (now_ms - last[1]) / 1000.0) > self.cfg.period_s + SLEEP_JUMP_S:
            return "sleep"
        gaps = getattr(rt, "_gaps", None) or {}
        if "startup" in gaps:
            self._startup_seen = True
            return "startup"
        if not self._startup_seen and getattr(rt, "_startup_done", False):
            # the start-up ended before this job's first period (a slow load: the jobs start after
            # it): hold once all the same, so that its grace applies (live: a shed 16 s after it)
            self._startup_seen = True
            return "startup"
        detail = getattr(rt, "_gap_detail", None) or {}
        stats = getattr(rt, "_feed_stats", None) or {}
        if "feed_down" in gaps:
            d = detail.get("feed_down") or {}
            total = int(d.get("connections") or stats.get("connections") or 0)
            if total > 0 and max(int(d.get("down") or 0), int(d.get("max_down") or 0)) >= total:
                return "feed_down"
        if "lag" in gaps:
            shards = len(stats.get("shards") or ())
            if shards > 0 and int((detail.get("lag") or {}).get("max_sockets") or 0) >= shards:
                return "lag"
        return None

    def _log(self, decision: Decision, sig: Any = None) -> None:
        if not (decision.actions or decision.changed):
            return
        rt = self.rt
        try:
            line = log_line(decision, sig, self.ctl.why(sig))
            log.log(logging.WARNING if decision.level in ("emergency", "overloaded") or any(
                a.kind == "shed" for a in decision.actions) else logging.INFO, "%s", line,
                extra=log_extra(decision, self.ctl.explain()))
        except Exception:
            log.exception("controller: log line")
        record = getattr(rt.obs_store, "record_controller", None)
        if not callable(record):
            return
        from apab.observe.controller import Signals  # noqa: PLC0415

        keys = {a.rid: (e.panel_key if (e := self.entries.get(a.rid)) is not None else "") for a in decision.actions}
        try:
            record(rt.session_id, decision_rows(decision, sig or Signals(ts_ms=decision.ts_ms), keys))
        except Exception:
            rt._error("record controller decisions")

    def _decide(self, sig: Any, level: str, snap: dict[str, Any]) -> Decision:
        """Worker thread: build the inputs from the snapshot and decide."""
        t0 = time.perf_counter()
        rels, rates = self._build(snap)
        self.last_inputs_ms = (time.perf_counter() - t0) * 1000.0
        return self.ctl.act(sig, level, rels, rates)

    def _inputs_for(self, evaluators: Mapping[str, Any], held: set[str]) -> tuple[list[RelInput], dict[str, float]]:
        """One :class:`RelInput` per relationship and the subscribed tokens' message rates."""
        return self._build(self._snapshot(evaluators, held))

    def _snapshot(self, evaluators: Mapping[str, Any], held: set[str]) -> dict[str, Any]:
        """On the event loop: copies of what the inputs read (C-level copies: no Python code
        runs while they are taken), so :meth:`_build` can run in a worker thread."""
        rt = self.rt
        obs = rt.observer
        try:
            open_w = set(obs.recheck_ids()) if obs is not None else set()
        except Exception:
            open_w = set()
        vp = getattr(getattr(obs, "vp", None), "_open", None)
        vp_rids = {v.rid for v in list(vp.values())} if isinstance(vp, dict) else set()
        done = getattr(getattr(obs, "verify", None), "_done", None)
        verify_rids = {k[0] for k in list(done)} if isinstance(done, set) else set()
        mirrors_of = getattr(rt.store, "mirrors", None)
        now = rt._clock()
        base = self._eval_base
        eval_s = dict(self._eval_s)
        self._eval_base = (now, eval_s)
        return {"evaluators": list(evaluators.items()), "held": held, "open": open_w, "vp": vp_rids,
                "verify": verify_rids, "subscribed": list(rt.subscribed),
                "mirrors": dict(mirrors_of()) if callable(mirrors_of) else {},
                "swept": dict(self.sweep.latest) if self.sweep is not None else {},
                "entries": self.entries, "now": now, "now_ms": rt._wall_ms(), "base": base, "eval_s": eval_s}

    def _build(self, snap: dict[str, Any]) -> tuple[list[RelInput], dict[str, float]]:
        rt = self.rt
        latest = getattr(rt.observer, "latest_gap", None)
        held, open_w, vp_rids, verify_rids = snap["held"], snap["open"], snap["vp"], snap["verify"]
        swept, entries, now_ms, eval_s = snap["swept"], snap["entries"], snap["now_ms"], snap["eval_s"]
        base_t, base_s = snap["base"]
        dt = max(1e-3, snap["now"] - base_t)
        rels: list[RelInput] = []
        for rid, ev in snap["evaluators"]:
            e = entries.get(rid)
            gap = size = None
            if rid in held:
                r = swept.get(rid)
                if r is not None:
                    gap, size = r.gap, r.size
            elif callable(latest):
                g = latest(rid)
                if g is not None:
                    gap, size = g[0].value, g[0].size
            bonuses = set()
            if e is not None and str(e.provenance).startswith("import:"):
                bonuses.add("opus_only")
            if rid in verify_rids:
                bonuses.add("verify_pending")
            if rid in vp_rids:
                bonuses.add("virtual_position")
            if self._ending(ev, now_ms):
                bonuses.add("ending_48h")
            stratum = e.panel_stratum if e is not None else ""
            cost = None
            if rid in eval_s:
                cost = max(0.0, eval_s[rid] - base_s.get(rid, 0.0)) / dt
            rels.append(RelInput(rid=rid, tokens=frozenset(ev.token_ids), panel=bool(e is not None and e.panel),
                                 panel_key=e.panel_key if e is not None else "", stratum=stratum,
                                 tier=stratum.rsplit("|", 1)[-1] if stratum else "",
                                 gap=gap, size_usd=size, eval_cost=cost, open_window=rid in open_w,
                                 bonuses=frozenset(bonuses)))
        load = getattr(rt.store, "token_load", None)
        mirrors = snap["mirrors"]
        rates: dict[str, float] = {}
        if callable(load):
            for t in snap["subscribed"]:
                rates[t] = 0.0 if t in mirrors else float(load(t)[0])  # a market's load counted once
        return rels, rates

    def _ending(self, ev: Any, now_ms: int) -> bool:
        for m in ev.markets.values():
            cid = m.condition_id
            if cid not in self._end_ms:
                self._end_ms[cid] = _iso_ms(getattr(m, "end_date", None))
            end = self._end_ms[cid]
            if end is not None and 0 <= end - now_ms <= H48_MS:
                return True
        return False

    # ------------------------------------------------------------------ actions
    async def apply(self, decision: Decision, now_ms: int) -> None:
        """Apply a decision's actions, sliced over turns of the event loop (each step holds
        the loop for one piece of work; measured at worker size by ``backlog_bench --actions``).
        Every step records at ``now_ms``, the decision's time, so what is recorded does not
        depend on when a step runs, and in the order of meaning: a shed
        relationship leaves the evaluated set, its windows close ``shed`` and its coverage
        interval ends ``shed`` in the FIRST step (its exposure ends at or before the moment it
        stops being followed); a re-added one is subscribed before its coverage starts, which
        opens only once its books are usable (fresh)."""
        rt = self.rt
        shed = [a.rid for a in decision.actions if a.kind == "shed" and a.rid in rt.evaluators]
        add = [a.rid for a in decision.actions if a.kind == "readd" and a.rid in self.held]
        self.busy = True  # a reload meanwhile reconciles after the last step (split)
        timing: dict[str, float] = {}
        perf = time.perf_counter
        u0 = rt.universe

        async def turn() -> bool:
            """Yield; False when a universe reload was installed meanwhile: it split the
            relationships by the controller's state (which already holds this decision) and
            recorded them, so the remaining steps must not run on the old state."""
            await asyncio.sleep(0)
            return rt.universe is u0

        self.applied["shed"] += len(shed)
        self.applied["readd"] += len(add)
        try:
            t = perf()
            evaluators = dict(rt.evaluators)
            token_rels = rt._token_rels
            if shed:  # 1. shed: out of the evaluated set, windows and coverage end now
                try:
                    rt.observer.shed(shed, now_ms)  # windows close "shed", gaps unknown
                except Exception:
                    rt._error("observer shed")
                for rid in shed:
                    ev = evaluators.pop(rid)
                    self.held[rid] = ev
                    rt._dirty.discard(rid)
                    rt._dirty_since.pop(rid, None)
                    for tok in ev.token_ids:
                        rels = token_rels.get(tok)
                        if rels is not None:
                            rels.discard(rid)
                            if not rels:
                                del token_rels[tok]
                rt.evaluators = dict(evaluators)
                self._coverage(shed, now_ms)
                timing["shed"] = perf() - t
                if not await turn():
                    return
            if add:  # 2. re-add: into the evaluated set (not subscribed yet: its books are not usable)
                t = perf()
                for rid in add:
                    ev = self.held.pop(rid)
                    evaluators[rid] = ev
                    for tok in ev.token_ids:
                        token_rels.setdefault(tok, set()).add(rid)
                rt.evaluators = evaluators
                if rt.observer is not None:
                    u = rt.universe
                    strata = {rid: s for rid, s in (u.strata.items() if u is not None else ()) if rid in evaluators}
                    try:
                        rt.observer.set_universe(evaluators, strata, now_ms)
                    except Exception:
                        rt._error("observer set_universe")
                timing["readd"] = perf() - t
                if not await turn():
                    return
            tokens = set(token_rels)
            if tokens != rt.subscribed:  # 3. the subscriptions: one batch, the ordering in a thread
                t = perf()
                rt.subscribed = tokens
                if rt.feed is not None:
                    order = await self._feed_order(tokens)
                    if rt.universe is not u0:  # a reload subscribed its own set meanwhile
                        return
                    t2 = perf()
                    await rt.feed.set_assets(order)
                    timing["subscribe"] = perf() - t2
                timing["subscribe_total"] = perf() - t
                if not await turn():
                    return
            if add:  # 4. coverage of the re-added (an interval opens once every book is usable)
                t = perf()
                self._coverage([], now_ms)
                timing["coverage"] = perf() - t
                if not await turn():
                    return
            t = perf()  # 5. the obs_universe rows of the relationships that changed
            if rt.universe is not None:
                rt._record_universe(rt.universe, rt.evaluators, now_ms, changed=set(shed) | set(add))
            if add:
                rt._mark_dirty(add)
            timing["record"] = perf() - t
            await self._update_sweep_sliced(timing)  # 6. the sweep hands over (sliced)
        finally:
            self.busy = False
            self.last_apply = {k: round(v * 1000.0, 1) for k, v in timing.items()}
            if self._pending_reconcile is not None:  # a reload arrived meanwhile
                ids, self._pending_reconcile = self._pending_reconcile, None
                self.ctl.reconcile(ids)

    def _coverage(self, shed: list[str], now_ms: int) -> None:
        rt = self.rt
        try:
            tracker = rt._coverage_tracker()
            members = {rid: (ev.token_ids, tuple(ev.markets)) for rid, ev in rt.evaluators.items()}
            tracker.set_tracked(members, now_ms, dict.fromkeys(shed, "shed"))
        except Exception:
            rt._error("coverage after controller actions")

    async def _feed_order(self, tokens: set[str]) -> list[str]:
        """``rt._feed_tokens(tokens)`` with its sort in a worker thread (34,000 tokens: 50-60 ms
        on the loop otherwise); the mirrors are set on the loop."""
        rt = self.rt
        wanted = set(tokens)
        set_mirrors = getattr(rt.store, "set_mirrors", None)
        if rt.settings.polymarket.single_token_per_market and callable(set_mirrors):
            mirrors: dict[str, str] = {}
            by_token = rt.markets_by_token
            for tok in wanted:
                m = by_token.get(tok)
                if m is not None and tok == m.no_token_id and m.yes_token_id in wanted and m.yes_token_id != m.no_token_id:
                    mirrors[tok] = m.yes_token_id
            set_mirrors(mirrors)
            wanted -= mirrors.keys()
        return await in_thread("subscription-order", rt._subscription_order, wanted)

    # ------------------------------------------------------------------ sweep
    def _update_sweep(self) -> None:
        sw = self.sweep
        if sw is None:
            return
        sig = frozenset(self.held)
        if sig == self._sweep_sig:
            return
        self._sweep_sig = sig
        targets = []
        for rid, ev in self.held.items():
            fn = self._gap_fn(rid, ev)
            if fn is not None:
                targets.append(SweepTarget(rid, tuple(sorted(ev.token_ids)), fn))
        sw.set_targets(targets)

    async def _update_sweep_sliced(self, timing: dict[str, float], budget_s: float = 0.02) -> None:
        """:meth:`_update_sweep` after an action: the gap functions of the newly held ones are
        built first, ``budget_s`` at a time between yields (an emergency holds thousands)."""
        if self.sweep is None:
            return
        t = time.perf_counter()
        spent = 0.0
        held_from = t
        for rid, ev in list(self.held.items()):
            cached = self._gapfns.get(rid)
            if cached is not None and cached[0] is ev:
                continue
            self._gap_fn(rid, ev)
            if time.perf_counter() - held_from >= budget_s:
                spent += time.perf_counter() - held_from
                await asyncio.sleep(0)
                held_from = time.perf_counter()
        t2 = time.perf_counter()
        self._update_sweep()
        timing["sweep_gapfns"] = spent + (t2 - held_from)
        timing["sweep_targets"] = time.perf_counter() - t2

    def _gap_fn(self, rid: str, ev: Any) -> Any:
        cached = self._gapfns.get(rid)
        if cached is not None and cached[0] is ev:
            return cached[1]
        from apab.observe.gap import GapFunction  # noqa: PLC0415
        from apab.observe.recorder import relaxed_settings  # noqa: PLC0415

        try:
            fn = GapFunction(ev.with_settings(relaxed_settings(self.rt.settings)))
        except Exception:
            self.rt._error("sweep gap function")
            return None
        self._gapfns[rid] = (ev, fn)
        return fn

    async def run_sweep(self) -> None:
        assert self.sweep is not None
        await self.sweep.run()

    # ------------------------------------------------------------------ status
    def status(self) -> dict[str, Any]:
        out = self.ctl.status()
        if self.ctl.inputs_built == 0 and not out["tracked"]:  # no deciding period yet: from the runtime
            rt, entries = self.rt, self.entries
            tracked = len(getattr(rt, "evaluators", None) or {})
            known = tracked + len(self.held)
            out.update(tracked=tracked, shed=len(self.held),
                       panel=sum(1 for rid in (getattr(rt, "evaluators", None) or {})
                                 if (e := entries.get(rid)) is not None and e.panel),
                       share_tracked=tracked / known if known else 1.0)
        out.update({"enabled": True, "held": len(self.held), "periods": self.periods,
                    "inputs_built": self.ctl.inputs_built,
                    "period_ms": None if self.last_period_ms is None else round(self.last_period_ms, 3),
                    "inputs_ms": None if self.last_inputs_ms is None else round(self.last_inputs_ms, 1),
                    "snapshot_ms": None if self.last_snapshot_ms is None else round(self.last_snapshot_ms, 1),
                    "applied": dict(self.applied), "last_apply_ms": dict(self.last_apply),
                    "sweep": None if self.sweep is None else {"targets": len(self.sweep._order), **self.sweep.n}})
        return out

