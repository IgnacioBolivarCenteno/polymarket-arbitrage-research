"""Merge a fork's proposer pass into a run-2 catalog: ``apab discover merge-fork --fork PATH``.

The Opus pass works on a FORK of the run's catalog (``discovery/fork.py``). When run 1 ends, a
COPY of its catalog becomes run 2's, and this module merges the fork's work into it, so that
every relationship of run 2 can be labelled by who found it (``discovery.wide_models``,
``Database.provenance_summary``). Run with the config of the TARGET (the copy); the fork is only
read (a read-only connection, one snapshot).

What is merged: the fork's proposer events after its baseline (``kv["catalog.fork"]
.max_proposer_event``), their ``relationship_provenance`` rows, and the relationships they name.

* A relationship id the target HAS ("found too"): the fork's rows are added (finder ``llm``, the
  fork's model and run index, the event's NEW id, group key, the fork's ``first_seen_at``). The
  relationship row is not touched.
* An id the target LACKS: inserted with its members, constraints, reasoning, risks and source as
  the fork has them and RE-CHECKED against the target's markets as ``seed.import_seed`` does: a
  member the target does not know, or a closed / inactive member, skips it (counted, not
  inserted: run 2 could not observe it); otherwise ``pipeline.check_relationship`` decides
  PROPOSED or REJECTED, as for a fresh proposal under ``verify_mode = "on_demand"`` (never
  VERIFIED / ACTIVE; a verdict the fork had is not carried). The fork's non-LLM finder rows of
  it (a code source) come along, so its label is honest.
* ``implied`` (``--implied``): an id the target lacks is first compared with the target's
  relationships on the SAME member set (``benchmark.Premises``): when the two imply each other
  it is not inserted, the existing one gets the rows ("found too, worded differently").
* Proposer events get new ids; ``llm_calls`` are not copied (the fork keeps its costs; the
  target's caps and call window must not see them): the events' ``call_ids`` are ``[]`` and the
  rows' ``call_id`` NULL. ``discovery_seen``, group members and the rest of the kv are not
  merged.

The record ``kv["catalog.merge.<label>"]`` holds the fork's path and baseline, the map fork event
id -> target event id, the implied pairs and the counts of every run. One transaction per batch of
events, the record written in it: a second run of the same fork adds nothing, a later run adds
only the fork's new events, a crash leaves a state the next run completes.
"""

from __future__ import annotations

import json
import sqlite3
from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from apab.config import Settings
from apab.discovery.benchmark import Premises, parse_claim
from apab.discovery.fork import FORK_KV
from apab.discovery.pipeline import (
    NEGRISK_EVENT_MARKETS,
    PROPOSER_MODEL,
    PROPOSER_RUN,
    PROPOSER_RUNS,
    PROPOSER_TIER,
    RULES_FINGERPRINTS,
    RUNS_ASKED,
    RUNS_PROPOSING,
    SPLIT,
    SPLIT_OF,
    _storable_legs,
    _stored_problems,
    check_relationship,
    event_markets_for,
    member_fingerprints,
    negrisk_event_markets,
    relationship_risk_notes,
)
from apab.models import Event, Market, Relationship, RelationshipKind, RelationshipMarket, RelationshipStatus
from apab.storage.db import LLM_FINDER, Database, utc_now_iso

MERGE_KV = "catalog.merge."  # + label: the record of a merge (module docstring)
MERGE_KEY = "merged_from"  # in Relationship.verification of a relationship the merge inserted
BATCH_EVENTS = 200  # fork events per transaction
# what a merged relationship keeps of the fork's verification record (the proposal; never a verdict)
_KEPT_VERIFICATION = ("group_key", "group_reason", PROPOSER_TIER, PROPOSER_MODEL, PROPOSER_RUN, PROPOSER_RUNS,
                      RUNS_PROPOSING, RUNS_ASKED, SPLIT_OF, SPLIT, "proposal")
# skip reasons
SKIP_UNKNOWN_MEMBER = "member unknown to the target"
SKIP_CLOSED_MEMBER = "member closed or inactive in the target"
SKIP_NOT_IN_FORK = "relationship not in the fork"


class MergeError(ValueError):
    """The merge was refused (nothing written)."""


def merge_key(label: str) -> str:
    return MERGE_KV + label


@dataclass
class MergeReport:
    fork: str
    label: str
    dry_run: bool
    implied: bool
    baseline: dict[str, Any] = field(default_factory=dict)
    events_after_baseline: int = 0
    events_merged: int = 0  # now (dry run: would be)
    events_already: int = 0  # merged by an earlier run
    provenance_rows: int = 0  # rows added
    found_too: dict[str, int] = field(default_factory=dict)  # target label before the merge -> relationships
    found_too_implied: dict[str, int] = field(default_factory=dict)  # same, matched by --implied
    new_by_status: dict[str, int] = field(default_factory=dict)
    new_by_strength: dict[str, int] = field(default_factory=dict)  # likely / possible / unknown
    rejected_reasons: dict[str, int] = field(default_factory=dict)
    implied_one_way: int = 0  # new, but one direction implied by an existing relationship (stronger / weaker)
    implied_undecided: int = 0  # new; the implication could not be decided
    skipped: dict[str, int] = field(default_factory=dict)  # reason -> relationships
    implied_pairs: dict[str, str] = field(default_factory=dict)  # fork id -> target id (this run)

    @property
    def new(self) -> int:
        return sum(self.new_by_status.values())

    def as_dict(self) -> dict[str, Any]:
        out = dict(vars(self))
        out["new"] = self.new
        out["found_too_total"] = sum(self.found_too.values())
        out["found_too_implied_total"] = sum(self.found_too_implied.values())
        out["new_without_implied"] = self.new + out["found_too_implied_total"]
        out["nothing_to_merge"] = self.events_merged == 0
        return out


# ------------------------------------------------------------------------------------ refusals


def _held(path: Path) -> bool | None:
    from apab.observe.status import lock_held  # noqa: PLC0415 - light, but keep discovery imports small

    return lock_held(path)


def live_holders(data_dir: str | Path) -> list[str]:
    """The locks of ``data_dir`` a live process holds that forbid a merge there: the observer
    (its monitor lock, the supervisor's, a worker's), the nightly job (``daily.lock``). A lock
    whose state cannot be read counts as held."""
    from apab.observe.status import DAILY_LOCK_FILENAME, observe_dir  # noqa: PLC0415
    from apab.runtime.core import MONITOR_LOCK_FILENAME  # noqa: PLC0415

    base = Path(data_dir)
    obs = observe_dir(base)
    paths = [base / MONITOR_LOCK_FILENAME, base / DAILY_LOCK_FILENAME, obs / "supervisor.lock",
             *sorted((obs / "workers").glob("worker-*.lock"))]
    return [str(p) for p in paths if _held(p) is not False]


def _open_fork(path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(f"{path.resolve().as_uri()}?mode=ro", uri=True, timeout=60.0)
    conn.row_factory = sqlite3.Row
    return conn


def check_merge(db: Database, fork: str | Path, *, data_dir: str | Path | None) -> tuple[Path, dict[str, Any]]:
    """Refusals (``MergeError``): no fork file, the fork being the target, a fork without
    ``kv["catalog.fork"]``, a discovery session holding the fork's lock, a live observer or
    nightly job on the target's data directory. Returns the fork's path and baseline."""
    path = Path(fork).expanduser()
    if not path.is_file():
        raise MergeError(f"no fork catalog at {path}")
    if db.path != ":memory:" and path.resolve() == Path(db.path).resolve():
        raise MergeError(f"--fork {path} is the target catalog itself")
    conn = _open_fork(path)
    try:
        row = conn.execute("SELECT value FROM kv WHERE key = ?", (FORK_KV,)).fetchone()
    except sqlite3.Error as exc:
        raise MergeError(f"{path} cannot be read as a catalog: {exc}") from None
    finally:
        conn.close()
    if row is None:
        raise MergeError(f"{path} is not a fork (no kv {FORK_KV}: `apab discover fork` writes it)")
    baseline = json.loads(row["value"])
    if _held(path.parent / "discovery.lock"):
        raise MergeError(f"a discovery run holds {path.parent / 'discovery.lock'}: merge once the fork's session ended")
    if data_dir is not None and (busy := live_holders(data_dir)):
        raise MergeError("the target's data directory is in use (a live observer or nightly job holds "
                         + ", ".join(busy) + "): a merge is only made into a catalog nobody runs on")
    return path, baseline


# ------------------------------------------------------------------------------------ merge


class _Fork:
    """The fork, read in ONE read transaction (a consistent snapshot)."""

    def __init__(self, path: Path):
        self.conn = _open_fork(path)
        self.conn.execute("BEGIN")

    def close(self) -> None:
        self.conn.close()

    def events_after(self, baseline: int) -> list[sqlite3.Row]:
        return self.conn.execute("SELECT * FROM proposer_events WHERE id > ? ORDER BY id", (baseline,)).fetchall()

    def rows_of_events(self, ids: Sequence[int]) -> list[sqlite3.Row]:
        out: list[sqlite3.Row] = []
        for i in range(0, len(ids), 500):
            chunk = list(ids[i:i + 500])
            out += self.conn.execute(
                f"SELECT * FROM relationship_provenance WHERE finder = ? AND proposer_event IN "
                f"({','.join('?' * len(chunk))}) ORDER BY proposer_event, relationship_id, run_index",
                (LLM_FINDER, *chunk)).fetchall()
        return out

    def relationship(self, rid: str) -> Relationship | None:
        row = self.conn.execute("SELECT * FROM relationships WHERE id = ?", (rid,)).fetchone()
        if row is None:
            return None
        legs = [RelationshipMarket(m["alias"], m["condition_id"]) for m in self.conn.execute(
            "SELECT alias, condition_id FROM relationship_markets WHERE relationship_id = ? ORDER BY position", (rid,))]
        return Database._relationship_from_parts(row, legs)

    def other_finders(self, rid: str) -> list[sqlite3.Row]:
        return self.conn.execute("SELECT * FROM relationship_provenance WHERE relationship_id = ? AND finder != ?",
                                 (rid, LLM_FINDER)).fetchall()

    def strength(self, group_key: str, event_ids: Iterable[str]) -> str:
        """The screen's strength of the pair whose group proposed it: the events of the group's
        analysed members (``discovery_group_members``), else of the relationship's members."""
        evs = sorted({str(r[0]) for r in self.conn.execute(
            "SELECT DISTINCT m.event_id FROM discovery_group_members g JOIN markets m ON m.condition_id = "
            "g.condition_id WHERE g.group_key = ? AND m.event_id IS NOT NULL", (group_key,))})
        if len(evs) != 2:
            evs = sorted({e for e in event_ids if e})
        if len(evs) != 2:
            return "unknown"
        row = self.conn.execute("SELECT strength FROM screen_pairs WHERE event_a = ? AND event_b = ?",
                                tuple(evs)).fetchone()
        return str(row["strength"]) if row is not None else "unknown"


def _claim(rel: Relationship) -> Any:
    claim, _why = parse_claim({rm.alias: rm.condition_id for rm in rel.markets}, rel.constraints,
                              [rm.condition_id for rm in rel.markets])
    return claim


def compare_logic(a: Relationship, b: Relationship) -> str:
    """"equal" (each implies the other), "one_way", "none" or "undecided", over the same members
    (``benchmark.Premises``: the DSL is boolean over the members' outcomes, the test is exact
    enumeration; an undecided implication is never taken as one)."""
    ca, cb = _claim(a), _claim(b)
    if ca is None or cb is None:
        return "undecided"
    ab, ba = Premises([ca]).implies(cb), Premises([cb]).implies(ca)
    if ab is True and ba is True:
        return "equal"
    if ab is True or ba is True:
        return "one_way"
    return "undecided" if ab is None or ba is None else "none"


class _Merger:
    def __init__(self, db: Database, settings: Settings, fork: _Fork, record: dict[str, Any], rep: MergeReport,
                 labels: Mapping[str, str]):
        self.db, self.settings, self.fork, self.record, self.rep = db, settings, fork, record, rep
        self.labels = labels  # target id -> label before the merge
        self.decided: dict[str, tuple[str, str]] = {}  # fork id -> (what, target id or skip reason)
        self.index: dict[tuple[str, ...], list[str]] | None = None
        self.now = utc_now_iso()

    # ---- the implied index: target relationships by sorted member set (not negRisk partitions)
    def _index(self, c: sqlite3.Connection) -> dict[tuple[str, ...], list[str]]:
        if self.index is None:
            members: dict[str, list[str]] = {}
            for rid, cid in c.execute(
                    "SELECT rm.relationship_id, rm.condition_id FROM relationship_markets rm JOIN relationships r "
                    "ON r.id = rm.relationship_id WHERE r.kind != ?", (str(RelationshipKind.NEGRISK_PARTITION),)):
                members.setdefault(rid, []).append(cid)
            self.index = {}
            for rid, cids in sorted(members.items()):
                self.index.setdefault(tuple(sorted(set(cids))), []).append(rid)
        return self.index

    def decide(self, c: sqlite3.Connection, rid: str, group_key: str = "") -> tuple[str, str]:
        """("existing" | "implied" | "new", target id) or ("skip", reason), once per id and run."""
        if rid in self.decided:
            return self.decided[rid]
        out = self._decide(c, rid, group_key)
        self.decided[rid] = out
        return out

    def _decide(self, c: sqlite3.Connection, rid: str, group_key: str) -> tuple[str, str]:
        if c.execute("SELECT 1 FROM relationships WHERE id = ?", (rid,)).fetchone() is not None:
            label = self.labels.get(rid, "merged earlier")
            self.rep.found_too[label] = self.rep.found_too.get(label, 0) + 1
            return "existing", rid
        if rid in self.record["implied"]:  # an earlier run matched it
            target = self.record["implied"][rid]
            self.rep.found_too_implied["merged earlier"] = self.rep.found_too_implied.get("merged earlier", 0) + 1
            return "implied", target
        rel = self.fork.relationship(rid)
        if rel is None:
            return self._skip(SKIP_NOT_IN_FORK)
        cids = [rm.condition_id for rm in rel.markets]
        markets = self.db.get_markets(cids)
        if any(cid not in markets for cid in cids):
            return self._skip(SKIP_UNKNOWN_MEMBER)
        if any(m.closed or not m.active for m in markets.values()):
            return self._skip(SKIP_CLOSED_MEMBER)
        key = tuple(sorted(set(cids)))
        if self.rep.implied:
            one_way = undecided = False
            for other_id in self._index(c).get(key, []):
                other = self.db.get_relationship(other_id)
                if other is None:
                    continue
                verdict = compare_logic(rel, other)
                if verdict == "equal":
                    label = self.labels.get(other_id, "merged now")
                    self.rep.found_too_implied[label] = self.rep.found_too_implied.get(label, 0) + 1
                    self.record["implied"][rid] = other_id
                    self.rep.implied_pairs[rid] = other_id
                    return "implied", other_id
                one_way |= verdict == "one_way"
                undecided |= verdict == "undecided"
            self.rep.implied_one_way += one_way
            self.rep.implied_undecided += undecided and not one_way
        self._insert(c, rel, markets, group_key)
        if self.index is not None:
            self.index.setdefault(key, []).append(rid)
        return "new", rid

    def _skip(self, reason: str) -> tuple[str, str]:
        self.rep.skipped[reason] = self.rep.skipped.get(reason, 0) + 1
        return "skip", reason

    def _insert(self, c: sqlite3.Connection, rel: Relationship, markets: dict[str, Market], group_key: str) -> None:
        """Re-check a fork relationship against the target's markets and insert it (module docstring)."""
        events: dict[str, Event] = {}
        for m in markets.values():
            if m.event_id and m.event_id not in events and (ev := self.db.get_event(m.event_id)) is not None:
                events[m.event_id] = ev
        fork_status = str(rel.status)
        old = rel.verification if isinstance(rel.verification, dict) else {}
        problems = check_relationship(rel, markets, self.settings, event_markets=event_markets_for(self.db, rel, markets),
                                      events=events)
        proposal = old.get("proposal") if isinstance(old.get("proposal"), dict) else {}
        if str(proposal.get("confidence", "")) == "low":
            problems.append("proposer confidence is low")  # as pipeline.process_proposal
        notes = relationship_risk_notes(rel, markets)
        rel.verification = {
            **{k: old[k] for k in _KEPT_VERIFICATION if k in old},
            "checks": {"problems": _stored_problems(problems), "risk_notes": notes},
            RULES_FINGERPRINTS: member_fingerprints(rel, markets, events),
            NEGRISK_EVENT_MARKETS: negrisk_event_markets(rel, markets, events),
            MERGE_KEY: {"label": self.rep.label, "fork": self.rep.fork, "fork_status": fork_status, "at": self.now},
        }
        rel.risks = list(dict.fromkeys([*rel.risks, *notes]))
        rel.status = RelationshipStatus.REJECTED if problems else RelationshipStatus.PROPOSED
        if problems:
            _storable_legs(rel)
            kind = problems[0].split(":")[0][:60]
            self.rep.rejected_reasons[kind] = self.rep.rejected_reasons.get(kind, 0) + 1
        created = rel.created_at or self.now
        c.execute("INSERT INTO relationships(id, kind, title, constraints, reasoning, risks, status, source, "
                  "verification, created_at, updated_at, approved_by, approved_at) "
                  "VALUES(?,?,?,?,?,?,?,?,?,?,?,NULL,NULL) ON CONFLICT(id) DO NOTHING",
                  (rel.id, str(rel.kind), rel.title, _json(rel.constraints), rel.reasoning, _json(rel.risks),
                   str(rel.status), rel.source, _json(rel.verification), created, self.now))
        c.execute("DELETE FROM relationship_markets WHERE relationship_id = ?", (rel.id,))
        c.executemany("INSERT INTO relationship_markets(relationship_id, position, alias, condition_id) VALUES(?,?,?,?)",
                      [(rel.id, i, rm.alias, rm.condition_id) for i, rm in enumerate(rel.markets)])
        for p in self.fork.other_finders(rel.id):  # a code source of it in the fork: its label stays honest
            self.rep.provenance_rows += c.execute(
                "INSERT OR IGNORE INTO relationship_provenance(relationship_id, finder, model, run_index, "
                "proposer_event, group_key, call_id, first_seen_at) VALUES(?,?,?,?,0,?,NULL,?)",
                (rel.id, p["finder"], p["model"], int(p["run_index"]), p["group_key"], p["first_seen_at"])).rowcount
        status = str(rel.status)
        self.rep.new_by_status[status] = self.rep.new_by_status.get(status, 0) + 1
        strength = self.fork.strength(group_key, (m.event_id or "" for m in markets.values()))
        self.rep.new_by_strength[strength] = self.rep.new_by_strength.get(strength, 0) + 1

    def batch(self, c: sqlite3.Connection, events: Sequence[sqlite3.Row]) -> None:
        emap: dict[str, int] = self.record["events"]
        new_ids: dict[int, int] = {}
        for ev in events:
            cur = c.execute("INSERT INTO proposer_events(group_key, group_kind, tier, model, runs_asked, runs_ok, "
                            "call_ids, started_at, finished_at) VALUES(?,?,?,?,?,?,'[]',?,?)",
                            (ev["group_key"], ev["group_kind"], ev["tier"], ev["model"], int(ev["runs_asked"]),
                             int(ev["runs_ok"]), ev["started_at"], ev["finished_at"]))
            new_ids[int(ev["id"])] = int(cur.lastrowid)
            emap[str(ev["id"])] = int(cur.lastrowid)
        for p in self.fork.rows_of_events(list(new_ids)):
            what, target = self.decide(c, p["relationship_id"], p["group_key"])
            if what == "skip":
                continue
            self.rep.provenance_rows += c.execute(
                "INSERT OR IGNORE INTO relationship_provenance(relationship_id, finder, model, run_index, "
                "proposer_event, group_key, call_id, first_seen_at) VALUES(?,?,?,?,?,?,NULL,?)",
                (target, LLM_FINDER, p["model"], int(p["run_index"]), new_ids[int(p["proposer_event"])],
                 p["group_key"], p["first_seen_at"])).rowcount
        self.rep.events_merged += len(events)


def _json(obj: Any) -> str:
    return json.dumps(obj, sort_keys=True, default=str)


class _DryRun(Exception):
    """Rolls a dry run's transaction back."""


def merge_fork(db: Database, settings: Settings, fork: str | Path, *, label: str | None = None, dry_run: bool = False,
               implied: bool = False, data_dir: str | Path | None = None,
               batch_events: int = BATCH_EVENTS) -> MergeReport:
    """Merge the fork ``fork`` into ``db`` (module docstring). ``data_dir``: the target's data
    directory, checked for a live observer / nightly job (the caller holds its discovery lock).
    ``dry_run``: the same work in one transaction that is rolled back."""
    path, baseline = check_merge(db, fork, data_dir=data_dir)
    name = (label or str(baseline.get("label") or "")).strip()
    if not name or any(ch.isspace() for ch in name):
        raise MergeError("the merge needs a label without spaces (--label, default the fork's label)")
    rep = MergeReport(fork=str(path.resolve()), label=name, dry_run=dry_run, implied=implied, baseline=baseline)
    raw = db.get_kv(merge_key(name))
    record: dict[str, Any] = json.loads(raw) if raw else {
        "fork": rep.fork, "label": name, "baseline": baseline, "events": {}, "implied": {}, "runs": []}
    if raw and record.get("fork") != rep.fork:
        raise MergeError(f"the merge {name!r} was made from {record.get('fork')}, not {rep.fork}: use another --label")
    record.setdefault("implied", {})
    fk = _Fork(path)
    try:
        events = fk.events_after(int(baseline.get("max_proposer_event") or 0))
        rep.events_after_baseline = len(events)
        todo = [e for e in events if str(e["id"]) not in record["events"]]
        rep.events_already = len(events) - len(todo)
        rids = {p["relationship_id"] for p in fk.rows_of_events([int(e["id"]) for e in todo])}
        # the labels before the merge: of the ids it names (with --implied: of every relationship)
        wanted = None if implied else rids
        before = db.provenance_summary(wanted, wide_models=settings.discovery.wide_models) if rids else {}
        merger = _Merger(db, settings, fk, record, rep, {rid: str(s["label"]) for rid, s in before.items()})
        batches = [todo[i:i + max(1, batch_events)] for i in range(0, len(todo), max(1, batch_events))]
        if dry_run:
            try:
                with db.transaction() as c:
                    for b in batches:
                        merger.batch(c, b)
                    raise _DryRun
            except _DryRun:
                pass
        else:
            for i, b in enumerate(batches):
                with db.transaction() as c:
                    merger.batch(c, b)
                    if i == len(batches) - 1:
                        record["runs"].append({"at": merger.now, **_counts(rep)})
                    record["updated_at"] = utc_now_iso()
                    c.execute("INSERT INTO kv(key, value) VALUES(?, ?) ON CONFLICT(key) DO UPDATE SET "
                              "value = excluded.value", (merge_key(name), json.dumps(record, sort_keys=True)))
    finally:
        fk.close()
    return rep


def _counts(rep: MergeReport) -> dict[str, Any]:
    d = rep.as_dict()
    return {k: d[k] for k in ("events_merged", "provenance_rows", "found_too", "found_too_implied", "new_by_status",
                              "new_by_strength", "implied_one_way", "skipped", "implied")}


def report_lines(rep: MergeReport) -> list[str]:
    """The merge report as text."""
    d = rep.as_dict()
    verb = "would merge" if rep.dry_run else "merged"
    lines = [f"fork {rep.fork} (label {rep.label}, baseline event {rep.baseline.get('max_proposer_event')}): "
             f"{rep.events_after_baseline} proposer event(s) after the baseline, {rep.events_already} merged before, "
             f"{rep.events_merged} {verb} now; {rep.provenance_rows} provenance row(s)"]
    if d["nothing_to_merge"]:
        lines.append("nothing new to merge")
    lines.append(f"found too (provenance added, relationship unchanged): {d['found_too_total']} by the target's label "
                 f"before the merge: {_fmt(rep.found_too)}")
    if rep.implied:
        lines.append(f"found too, worded differently (--implied): {d['found_too_implied_total']}: "
                     f"{_fmt(rep.found_too_implied)}; one direction only (inserted as new): {rep.implied_one_way}; "
                     f"undecided (inserted as new): {rep.implied_undecided}")
    lines.append(f"new relationships: {rep.new} by status after the re-check: {_fmt(rep.new_by_status)}; by pair "
                 f"strength: {_fmt(rep.new_by_strength)}" + (f"; without --implied: {d['new_without_implied']}"
                                                             if rep.implied else ""))
    if rep.rejected_reasons:
        lines.append(f"rejected by the checks: {_fmt(rep.rejected_reasons)}")
    lines.append(f"skipped: {_fmt(rep.skipped) or 'none'}")
    return lines


def _fmt(counts: Mapping[str, int]) -> str:
    return ", ".join(f"{k} {v}" for k, v in sorted(Counter(counts).items()))
