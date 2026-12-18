"""Import a benchmark-derived seed of relationships: ``apab discover import-seed``.

The coverage benchmark (one directory per sample, ``<sample>/``) found constraints that only the
strongest proposer model proposed and that the code layer plus the cheap proposer asked four times
do not imply: the ``lost`` atoms of each sample's score file (``score_pairs_r13p.json`` where it
exists, else ``score_pairs.json``: the scorer's current rules). They are the study's "hard to find"
subset, so they are loaded into the relation database with their own provenance:

* one relationship per JUDGED-VALID atom (the judge verdict is looked up exactly as the scorer
  does: ``out/judge*.output`` by claim id, ``judge*/claims.json`` by group and constraint); an atom
  judged invalid or uncertain, or never judged, is skipped and counted. Atoms are imported as they
  are: no attempt to rebuild the stronger model's whole relationship;
* the refs ``M1..Mn`` map to condition ids through the sample's ``pairs/gold.json``; every leg must
  be an open market of the CURRENT catalog, else the atom is skipped as dead (counted per sample);
* the relationship is built and checked like a fresh proposal (``pipeline.check_relationship``,
  rules fingerprints, negRisk event market sets, id ``pipeline.llm_relationship_id``) and saved
  PROPOSED - or REJECTED when the deterministic checks fail - so the observer treats it like any
  other proposal and production verification still applies; no model is called;
* provenance: ``relationships.source`` and a ``relationship_provenance`` row ``import:<name>``.
  A later production pass proposing the same relationship adds its own finder row next to it
  (``Database.add_provenance``): the import row is never removed;
* idempotent: the save is insert-only and the provenance row is insert-or-ignore, so a second
  import writes nothing and says so (``already``).

The benchmark files are only read.
"""

from __future__ import annotations

import json
import logging
import re
from collections import Counter
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from apab.config import Settings
from apab.discovery.benchmark import load_gold
from apab.discovery.negrisk import make_aliases
from apab.discovery.pipeline import (
    NEGRISK_EVENT_MARKETS,
    RULES_FINGERPRINTS,
    _stored_problems,
    check_relationship,
    event_markets_for,
    llm_relationship_id,
    member_fingerprints,
    negrisk_event_markets,
    relationship_risk_notes,
)
from apab.logic.dsl import DSLError, parse_constraint, to_text, variables
from apab.models import Event, Market, Relationship, RelationshipKind, RelationshipMarket, RelationshipStatus
from apab.storage.db import IMPORT_FINDER_PREFIX, Database

log = logging.getLogger(__name__)

DEFAULT_SEED_NAME = "opus_only_v1"
SCORE_FILES = ("score_pairs_r13p.json", "score_pairs.json")  # first one present wins (the scorer's current rules)
IMPORT_KEY = "import"  # in Relationship.verification: where the atom came from
_REF_RE = re.compile(r"\bM\d+\b")
_NAME_RE = re.compile(r"^[A-Za-z0-9_.\-]+$")
MAX_DEAD_EXAMPLES = 5


@dataclass
class SeedAtom:
    """One judged constraint atom of a benchmark sample (``lost`` entry of its score file)."""

    sample: str
    group: str
    slice: str
    stratum: str  # the pair's screen strength: "likely" | "possible"
    sample_stratum: str  # the sampling stratum of the benchmark ("likely", "random", "template", ...)
    constraint: str  # in refs M1..Mn of the group
    titles: list[str]
    verdict: str  # judge verdict: valid | invalid | uncertain | unjudged
    claim_id: str | None
    issues: list[str]
    legs: dict[str, Market]  # ref -> the market as the benchmark saw it (gold.json)
    reply_file: str  # the stronger model's reply the atom came from (relative to the seed root)


@dataclass
class SeedReport:
    name: str
    root: str
    dry_run: bool
    samples: dict[str, dict[str, int]] = field(default_factory=dict)  # sample -> counts
    atoms: int = 0  # lost atoms in the score files
    judged_valid: int = 0
    not_valid: dict[str, int] = field(default_factory=dict)  # verdict -> atoms skipped
    unparsable: int = 0
    live: int = 0  # judged-valid atoms whose legs are all open in the catalog
    dead: int = 0
    dead_by_reason: dict[str, int] = field(default_factory=dict)  # missing | closed
    dead_examples: list[str] = field(default_factory=list)
    duplicates_in_seed: int = 0  # live atoms that are the same relationship as an earlier one
    relationships: int = 0  # distinct relationships of the live atoms
    by_stratum: dict[str, int] = field(default_factory=dict)  # relationships per screen strength
    rules_changed_since_judged: int = 0  # a leg's rules differ from what the judge read
    imported: int = 0  # saved now (dry run: would be)
    proposed: int = 0
    rejected: int = 0  # failed the deterministic checks (saved REJECTED, as a proposal would be)
    already: int = 0  # stored before (a second import, or found by discovery first)
    provenance_added: int = 0  # import rows added (also to relationships that existed already)
    rejected_reasons: dict[str, int] = field(default_factory=dict)
    ids: list[str] = field(default_factory=list)

    def as_dict(self) -> dict[str, Any]:
        out = dict(vars(self))
        out["ids"] = self.ids[:50]
        return out


class SeedError(ValueError):
    """The seed directory cannot be read."""


def check_seed_name(name: str) -> str:
    if not name or not _NAME_RE.match(name):
        raise SeedError(f"seed name {name!r}: use letters, digits, '_', '-' or '.'")
    return name


def seed_label(name: str) -> str:
    return IMPORT_FINDER_PREFIX + name


def _score_file(sample: Path) -> Path | None:
    return next((sample / f for f in SCORE_FILES if (sample / f).is_file()), None)


def _load_json_output(path: Path) -> Any:
    raw = path.read_text()
    data = json.loads(raw[raw.find("{"):])
    return data.get("result") or data


def judge_verdicts(sample: Path) -> dict[tuple[str, str], dict[str, Any]]:
    """(group, constraint text) -> the judge's verdict record, as the benchmark scorer reads them
    (``audit2/score.py`` ``load_verdicts``: later files win)."""
    by_id: dict[str, dict[str, Any]] = {}
    for f in sorted((sample / "out").glob("judge*.output")):
        for r in _load_json_output(f).get("results") or []:
            for v in r.get("verdicts") or []:
                by_id[str(v["id"])] = v
    out: dict[tuple[str, str], dict[str, Any]] = {}
    for f in sorted(sample.glob("judge*/claims.json")):
        for gid, v in json.loads(f.read_text()).items():
            for c in v.get("claims") or []:
                if c["id"] in by_id:
                    out[(gid, c["constraint"])] = {**by_id[c["id"]], "id": c["id"]}
    return out


def load_seed(root: str | Path) -> list[SeedAtom]:
    """Every ``lost`` atom of every sample under ``root`` (a directory with ``<sample>/pairs/gold.json``
    and a score file), in sample and file order."""
    base = Path(root)
    if not base.is_dir():
        raise SeedError(f"{base} is not a directory")
    atoms: list[SeedAtom] = []
    samples = [p for p in sorted(base.iterdir()) if (p / "pairs" / "gold.json").is_file() and _score_file(p)]
    if not samples:
        raise SeedError(f"{base}: no benchmark sample (<sample>/pairs/gold.json with a score file) found")
    for sample in samples:
        score = json.loads(_score_file(sample).read_text())  # type: ignore[union-attr]
        gold = load_gold(sample / "pairs" / "gold.json")
        index = json.loads((sample / "pairs" / "index.json").read_text())
        verdicts = judge_verdicts(sample)
        for entry in score.get("lost") or []:
            _slice, sample_stratum, _where, gid, text, titles = entry[:6]
            ix = index.get(gid) or {}
            strength = (ix.get("by") or {}).get("screen") or ix.get("strength") or sample_stratum
            v = verdicts.get((gid, text))
            refs = gold.group(gid).refs
            try:
                names = sorted(variables(parse_constraint(text)))
            except DSLError:
                names = _REF_RE.findall(text)
            atoms.append(SeedAtom(
                sample=sample.name, group=gid, slice=str(_slice), stratum=str(strength),
                sample_stratum=str(sample_stratum), constraint=text, titles=list(titles),
                verdict=str(v["verdict"]) if v else "unjudged", claim_id=v.get("id") if v else None,
                issues=[str(x) for x in (v.get("issues") or [])] if v else [],
                legs={r: refs[r] for r in names if r in refs},
                reply_file=f"{sample.name}/pairs/replies/opus_ref/{gid}.r1.json"))
    return atoms


def _relationship(atom: SeedAtom, current: Mapping[str, Market], name: str) -> Relationship:
    """The atom as a relationship over the catalog's markets: its legs get aliases from their
    titles (``negrisk.make_aliases``), the constraint is rewritten from refs to aliases."""
    refs = sorted(atom.legs, key=lambda r: int(r[1:]))
    markets = [current[atom.legs[r].condition_id] for r in refs]
    aliases = make_aliases(markets)
    to_alias = dict(zip(refs, aliases, strict=True))
    text = _REF_RE.sub(lambda mo: to_alias.get(mo.group(), mo.group()), to_text(parse_constraint(atom.constraint)))
    alias_to_cid = {a: m.condition_id for a, m in zip(aliases, markets, strict=True)}
    events = {m.event_id for m in markets}
    titles = " | ".join(atom.titles) if atom.titles else "benchmark seed"
    return Relationship(
        id=llm_relationship_id(alias_to_cid, [text]),
        kind=RelationshipKind.INTRA_EVENT if len(events) == 1 else RelationshipKind.CROSS_EVENT,
        title=f"{titles}: {text}"[:300],
        markets=[RelationshipMarket(a, cid) for a, cid in alias_to_cid.items()],
        constraints=[text],
        reasoning=("Imported benchmark constraint (one atom): proposed only by the strongest proposer model in the "
                   "coverage benchmark and judged valid by one judge; verify it like any proposal."),
        risks=[f"judge: {x}" for x in atom.issues][:5],
        status=RelationshipStatus.PROPOSED,
        source=seed_label(name),
    )


def _origin(atom: SeedAtom) -> dict[str, Any]:
    return {"sample": atom.sample, "group": atom.group, "slice": atom.slice, "stratum": atom.stratum,
            "sample_stratum": atom.sample_stratum, "constraint_refs": atom.constraint,
            "refs": {r: m.condition_id for r, m in sorted(atom.legs.items())}, "claim_id": atom.claim_id,
            "verdict": atom.verdict, "issues": atom.issues, "reply_file": atom.reply_file}


def import_seed(db: Database, settings: Settings, root: str | Path, *, name: str = DEFAULT_SEED_NAME,
                dry_run: bool = False) -> SeedReport:
    """Import the seed under ``root`` (module docstring). ``dry_run``: count and check, write nothing."""
    check_seed_name(name)
    label = seed_label(name)
    rep = SeedReport(name=name, root=str(root), dry_run=dry_run)
    atoms = load_seed(root)
    rep.atoms = len(atoms)
    current = db.get_markets({m.condition_id for a in atoms for m in a.legs.values()})
    event_cache: dict[str, Event | None] = {}
    # relationship id -> (relationship, the atoms it came from)
    wanted: dict[str, tuple[Relationship, list[SeedAtom]]] = {}
    for atom in atoms:
        counts = rep.samples.setdefault(atom.sample, Counter())  # type: ignore[arg-type]
        counts["atoms"] += 1
        if atom.verdict != "valid":
            rep.not_valid[atom.verdict] = rep.not_valid.get(atom.verdict, 0) + 1
            counts[f"skipped_{atom.verdict}"] += 1
            continue
        rep.judged_valid += 1
        try:
            names = variables(parse_constraint(atom.constraint))
        except DSLError:
            names = set()
        if len(names) < 2 or set(atom.legs) != names:
            rep.unparsable += 1
            counts["unparsable"] += 1
            continue
        reason = None
        for leg in atom.legs.values():
            m = current.get(leg.condition_id)
            if m is None:
                reason = "missing"
                break
            if m.closed or not m.active:
                reason = "closed"
                break
        if reason is not None:
            rep.dead += 1
            rep.dead_by_reason[reason] = rep.dead_by_reason.get(reason, 0) + 1
            counts["dead"] += 1
            if len(rep.dead_examples) < MAX_DEAD_EXAMPLES:
                rep.dead_examples.append(f"{atom.sample}/{atom.group} {atom.constraint} ({reason})")
            continue
        rep.live += 1
        counts["live"] += 1
        rel = _relationship(atom, current, name)
        if rel.id in wanted:
            rep.duplicates_in_seed += 1
            wanted[rel.id][1].append(atom)
        else:
            wanted[rel.id] = (rel, [atom])
    rep.samples = {k: dict(v) for k, v in rep.samples.items()}
    rep.relationships = len(wanted)
    for rid, (rel, origin) in wanted.items():
        first = origin[0]
        rep.by_stratum[first.stratum] = rep.by_stratum.get(first.stratum, 0) + 1
        markets = {rm.condition_id: current[rm.condition_id] for rm in rel.markets}
        events = _events(db, markets.values(), event_cache)
        changed = any(_rules_changed(first.legs[r], markets[first.legs[r].condition_id], events) for r in first.legs)
        rep.rules_changed_since_judged += changed
        if db.get_relationship(rid) is not None:
            rep.already += 1
            if not dry_run and db.add_provenance(rid, label):
                rep.provenance_added += 1
            continue
        event_markets = event_markets_for(db, rel, markets)
        problems = check_relationship(rel, markets, settings, event_markets=event_markets, events=events)
        notes = relationship_risk_notes(rel, markets)
        rel.verification = {
            IMPORT_KEY: {"name": name, "label": label, "benchmark": [_origin(a) for a in origin],
                         "rules_changed_since_judged": changed},
            "proposal": {"edge_cases": [], "confidence": "high",
                         "refs": {r: m.condition_id for r, m in sorted(first.legs.items())}},
            "checks": {"problems": _stored_problems(problems), "risk_notes": notes},
            RULES_FINGERPRINTS: member_fingerprints(rel, markets, events),
            NEGRISK_EVENT_MARKETS: negrisk_event_markets(rel, markets, events),
        }
        rel.risks = list(dict.fromkeys([*rel.risks, *notes]))
        if problems:
            rel.status = RelationshipStatus.REJECTED
            kind = problems[0].split(":")[0][:60]
            rep.rejected_reasons[kind] = rep.rejected_reasons.get(kind, 0) + 1
        if not dry_run:
            if not db.save_relationship(rel, insert_only=True):
                rep.already += 1  # saved by someone else meanwhile
                if db.add_provenance(rid, label):
                    rep.provenance_added += 1
                continue
            if db.add_provenance(rid, label):
                rep.provenance_added += 1
        rep.imported += 1
        rep.ids.append(rid)
        if problems:
            rep.rejected += 1
        else:
            rep.proposed += 1
    log.info("seed %s: %d atoms, %d judged valid, %d live, %d dead -> %d relationships: %d %s (%d proposed, %d "
             "rejected by the checks), %d already stored", label, rep.atoms, rep.judged_valid, rep.live, rep.dead,
             rep.relationships, rep.imported, "would be imported" if dry_run else "imported", rep.proposed,
             rep.rejected, rep.already)
    return rep


def _events(db: Database, markets: Iterable[Market], cache: dict[str, Event | None]) -> dict[str, Event]:
    out: dict[str, Event] = {}
    for m in markets:
        if m.event_id not in cache:
            cache[m.event_id] = db.get_event(m.event_id)
        ev = cache[m.event_id]
        if ev is not None:
            out[m.event_id] = ev
    return out


def _rules_changed(judged: Market, now: Market, events: Mapping[str, Event]) -> bool:
    """True when the rules text the judge read (gold.json, without the event description it did
    not store separately) differs from the catalog's."""
    from apab.discovery.candidates import rules_text  # noqa: PLC0415

    return rules_text(judged, "") != rules_text(now, "")
