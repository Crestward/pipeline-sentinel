"""The incident sets (task 10.7): 150 training bundles and 150 eval incidents (dev 60, test 90),
all derived from one seed.

**Split by fault target.** Targets are grouped into *families* (a source and its staging models
form one family; every other model is its own), and each family belongs to exactly one split, so
nothing learnt about a node in training can be reused on dev or test.

**Candidate streams.** For each split, a seeded stream interleaves candidates of all six classes
(so an incident's id says nothing about its class). The live pass walks the stream and accepts a
candidate only if the pipeline actually fails; a fault that the project shrugs off (e.g. a
retyped column nobody computes with) is recorded as rejected. Everything about a candidate
(target, parameters, noise) is fixed by the seed, and the warehouse is deterministic, so the
accepted set is reproducible: `incidents check` regenerates the streams and compares.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import math
import random
import re
from collections.abc import Iterator
from dataclasses import dataclass, field
from functools import cached_property
from pathlib import Path
from typing import Any

from pydantic import BaseModel, ConfigDict
from warehouse_graph.graph import GraphArtifact
from warehouse_graph.graph.schema import ColumnNode, EdgeType, ModelNode, SourceNode

from pipeline_sentinel.faults import FaultClass, FaultSpec, GroundTruth
from pipeline_sentinel.noise import CHATTER_LINES, FLAKY, Level, NoiseSpec

SPLITS = ("train", "dev", "test")
SPLIT_SHARE = {"train": 0.5, "dev": 0.2, "test": 0.3}
PER_CLASS = {"train": 25, "dev": 10, "test": 15}
STREAM_FACTOR = 4  # candidates per accepted incident, enough to absorb rejections
GENERATOR_VERSION = 1

AUTHORS = [
    "Aroha Ngata <aroha.ngata@kiwiretail.example>",
    "Sam Patel <sam.patel@kiwiretail.example>",
    "Mei Chen <mei.chen@kiwiretail.example>",
    "Liam O'Connor <liam.oconnor@kiwiretail.example>",
    "Hana Kim <hana.kim@kiwiretail.example>",
]
CODE_MESSAGES = [
    "refactor: tidy up {m}",
    "fix: column naming in {m}",
    "perf: simplify the joins in {m}",
    "chore: formatting ({m})",
    "feat: prepare {m} for the new reporting layer",
]
BENIGN_MESSAGES = [
    "docs: clarify {m}",
    "docs: fix typo in {m} description",
    "chore: add review note to {m}",
]


class Incident(BaseModel):
    model_config = ConfigDict(frozen=True)

    id: str  # "<split>-NNN" once accepted; "<split>-cand-NNNN" before
    split: str
    candidate: str | None = None  # the candidate id it was accepted from
    fault: FaultSpec
    noise: NoiseSpec
    ground_truth: GroundTruth | None = None
    # What the faulted run looked like: (node or source id, status) for everything not "pass".
    signature: list[tuple[str, str]] | None = None


@dataclass
class Catalog:
    """Everything a fault can be aimed at, read from the graph and the dbt project's SQL."""

    graph: GraphArtifact
    project: Path

    @cached_property
    def sources(self) -> dict[str, SourceNode]:
        return {i: n for i, n in self.graph.nodes.items() if isinstance(n, SourceNode)}

    @cached_property
    def models(self) -> dict[str, ModelNode]:
        return {i: n for i, n in self.graph.nodes.items() if isinstance(n, ModelNode)}

    def _edges(self, kind: EdgeType) -> list[tuple[str, str]]:
        return [(e.source, e.target) for e in self.graph.edges if e.type == kind]

    @cached_property
    def staging_of(self) -> dict[str, list[str]]:
        """Source id -> the models that read it directly (its staging models)."""
        out: dict[str, list[str]] = {s: [] for s in self.sources}
        for model, upstream in self._edges(EdgeType.DEPENDS_ON):
            if upstream in self.sources and model in self.models:
                out[upstream].append(model)
        return {s: sorted(m) for s, m in out.items()}

    @cached_property
    def columns(self) -> dict[str, list[ColumnNode]]:
        out: dict[str, list[ColumnNode]] = {}
        for n in self.graph.nodes.values():
            if isinstance(n, ColumnNode):
                out.setdefault(n.parent, []).append(n)
        return out

    @cached_property
    def derives_from(self) -> dict[str, list[str]]:
        out: dict[str, list[str]] = {}
        for col, upstream in self._edges(EdgeType.COLUMN_DERIVES_FROM):
            out.setdefault(col, []).append(upstream)
        return out

    @cached_property
    def used_columns(self) -> set[str]:
        return {up for ups in self.derives_from.values() for up in ups}

    def family(self, node_id: str) -> str:
        for source, staging in self.staging_of.items():
            if node_id == source or node_id in staging:
                return source
        return node_id

    @cached_property
    def families(self) -> list[str]:
        return sorted({self.family(n) for n in [*self.sources, *self.models]})

    def sql_path(self, model_id: str) -> str:
        name = self.models[model_id].name
        found = sorted((self.project / "models").rglob(f"{name}.sql"))
        if len(found) != 1:
            raise ValueError(f"expected one file for {name}, found {found}")
        return found[0].relative_to(self.project).as_posix()

    def sql(self, model_id: str) -> str:
        return (self.project / self.sql_path(model_id)).read_text(encoding="utf-8")

    @staticmethod
    def table(source: SourceNode) -> str:
        return source.relation.split(".")[-1].strip('"')


# -- splits -----------------------------------------------------------------------------------


def assign_splits(catalog: Catalog, seed: int) -> dict[str, str]:
    """Family -> split. Sources with a freshness check (the only possible stale_source targets)
    go one to each split; the rest are shared out 50/20/30."""
    rng = random.Random(f"splits:{seed}")
    fresh = sorted(s for s, n in catalog.sources.items() if n.freshness_error_hours)
    if len(fresh) < len(SPLITS):
        raise ValueError("need a freshness-checked source for every split")
    rng.shuffle(fresh)
    out = {f: SPLITS[i % len(SPLITS)] for i, f in enumerate(fresh)}
    for group in (
        sorted(f for f in catalog.families if f in catalog.sources and f not in out),
        sorted(f for f in catalog.families if f not in catalog.sources),
    ):
        rng.shuffle(group)
        n_dev = round(len(group) * SPLIT_SHARE["dev"])
        n_test = round(len(group) * SPLIT_SHARE["test"])
        for i, fam in enumerate(group):
            out[fam] = "dev" if i < n_dev else "test" if i < n_dev + n_test else "train"
    return out


# -- candidate bases: the structural choices for each class -----------------------------------


@dataclass
class Base:
    target: str
    params: dict[str, Any]
    vary: list[str] = field(default_factory=list)  # numeric params drawn per candidate


def _schema_drift(c: Catalog, fams: set[str]) -> list[Base]:
    out = []
    for sid, src in c.sources.items():
        if sid not in fams:
            continue
        for col in c.columns.get(sid, []):
            if col.name == src.loaded_at_field or col.id not in c.used_columns:
                continue
            p = {"source": src.source_name, "table": c.table(src), "column": col.name}
            out.append(Base(sid, {**p, "mode": "rename"}, ["new_name"]))
            out.append(Base(sid, {**p, "mode": "drop"}))
            if col.data_type and col.data_type != "text":
                out.append(Base(sid, {**p, "mode": "retype"}))
    return out


def _stale_source(c: Catalog, fams: set[str]) -> list[Base]:
    return [
        Base(
            sid,
            {"source": s.source_name, "table": c.table(s), "error_after": s.freshness_error_hours},
            ["hours"],
        )
        for sid, s in c.sources.items()
        if sid in fams and s.freshness_error_hours
    ]


def _staging_columns(c: Catalog, fams: set[str]) -> Iterator[tuple[SourceNode, str, ColumnNode]]:
    """(source, staging model, staging column) for every staging column in these families."""
    for sid, staging in c.staging_of.items():
        if sid not in fams:
            continue
        for model in staging:
            for col in c.columns.get(model, []):
                yield c.sources[sid], model, col


def _raw_column(c: Catalog, source: SourceNode, col: ColumnNode) -> ColumnNode | None:
    """The raw column a staging column is a straight copy of, if it is one."""
    ups = [u for u in c.derives_from.get(col.id, []) if u.startswith("column.")]
    if len(ups) != 1:
        return None
    up = c.graph.nodes[ups[0]]
    return up if isinstance(up, ColumnNode) and up.parent == source.id else None


def _duplicate_keys(c: Catalog, fams: set[str]) -> list[Base]:
    return [
        Base(
            model,
            {"source": s.source_name, "table": c.table(s), "key": col.name},
            ["rows", "salt"],
        )
        for s, model, col in _staging_columns(c, fams)
        if "unique" in col.tests
    ]


def _cascade(c: Catalog, fams: set[str]) -> list[Base]:
    out = []
    pks: dict[str, ColumnNode] = {}
    for s, _model, col in _staging_columns(c, fams):
        raw = _raw_column(c, s, col)
        if "unique" in col.tests and raw is not None and raw.data_type == "integer":
            pks[s.id] = raw
    for s, model, col in _staging_columns(c, fams):
        raw = _raw_column(c, s, col)
        pk = pks.get(s.id)
        if raw is None or pk is None:
            continue
        for test in ("not_null", "accepted_values", "relationships"):
            if test not in col.tests:
                continue
            if test == "accepted_values" and raw.data_type != "text":
                continue
            if test == "relationships" and (raw.data_type != "integer" or raw.id == pk.id):
                continue
            out.append(
                Base(
                    model,
                    {
                        "source": s.source_name,
                        "table": c.table(s),
                        "pk": pk.name,
                        "column": raw.name,
                        "staging_column": col.name,
                        "test": test,
                    },
                    ["rows", "salt"],
                )
            )
    return out


_COLUMN_LINE = re.compile(r"^(\s+)(?:(\w+)\.)?(\w+)(\s+as\s+\w+)?(,?)\s*$", re.M)
_REF = re.compile(r"\{\{\s*ref\('(\w+)'\)\s*\}\}\s+(?:as\s+)?(\w+)")
_JOIN = re.compile(r"\bon\s+(\w+)\.(\w+)\s*=\s*(\w+)\.(\w+)")


def _typo(name: str) -> str:
    """A plausible typo: drop the first underscore, else double the last letter."""
    return name.replace("_", "", 1) if "_" in name else name + name[-1]


def code_mutations(c: Catalog, model_id: str) -> list[dict[str, str]]:
    """Single-line edits to a model's SQL that a careless commit could make."""
    text = c.sql(model_id)
    out: list[dict[str, str]] = []

    def add(kind: str, find: str, replace: str) -> None:
        if text.count(find) == 1 and find != replace:
            out.append({"mutation": kind, "find": find, "replace": replace})

    for m in _COLUMN_LINE.finditer(text):
        indent, alias, col, as_, comma = m.groups()
        if col.lower() in {"select", "from", "where", "end", "and", "or", "on"}:
            continue
        line = m.group(0).rstrip()
        prefix = f"{alias}." if alias else ""
        add("typo_column", line, f"{indent}{prefix}{_typo(col)}{as_ or ''}{comma}")
        if comma:
            add("missing_comma", line, line[:-1])
    aliases = {alias: ref for ref, alias in _REF.findall(text)}
    for m in _JOIN.finditer(text):
        _la, _lc, ra, rc = m.groups()
        ref = aliases.get(ra)
        if not ref or f"model.{ref}" not in c.models:
            continue
        cols = {col.name: col.data_type for col in c.columns.get(f"model.{ref}", [])}
        others = sorted(
            n for n, t in cols.items() if n.endswith("_id") and n != rc and t == cols.get(rc)
        )
        if others:
            find = m.group(0)
            add("wrong_join_key", find, find[: -len(rc)] + others[0])
    return out


def _bad_code_change(c: Catalog, fams: set[str]) -> list[Base]:
    out = []
    for model in sorted(c.models):
        if c.family(model) not in fams:
            continue
        path = c.sql_path(model)
        for m in code_mutations(c, model):
            out.append(Base(model, {"path": path, **m}, ["commit"]))
    return out


def _infra(c: Catalog, fams: set[str]) -> list[Base]:
    out = []
    for sid, s in c.sources.items():
        if sid in fams:
            p = {"schema": "raw", "relation": c.table(s), "source": s.source_name}
            p["table"] = p["relation"]
            for variant in ("lock_timeout", "connection_drop"):
                out.append(Base(sid, {**p, "variant": variant}))
    for mid, m in c.models.items():
        if c.family(mid) in fams and m.materialization == "table" and m.layer == "marts":
            p = {"schema": "marts", "relation": m.name}
            for variant in ("lock_timeout", "connection_drop"):
                out.append(Base(mid, {**p, "variant": variant}))
    return out


BUILDERS = {
    FaultClass.SCHEMA_DRIFT: _schema_drift,
    FaultClass.STALE_SOURCE: _stale_source,
    FaultClass.DUPLICATE_KEYS: _duplicate_keys,
    FaultClass.BAD_CODE_CHANGE: _bad_code_change,
    FaultClass.UPSTREAM_FAILURE_CASCADE: _cascade,
    FaultClass.INFRA_TRANSIENT: _infra,
}


# -- streams ----------------------------------------------------------------------------------


def _vary(base: Base, rng: random.Random, c: Catalog) -> dict[str, Any]:
    p = dict(base.params)
    for name in base.vary:
        if name == "new_name":
            col = p["column"]
            p["new_name"] = rng.choice(
                [f"{col}_v2", f"src_{col}", col.upper(), _camel(col), f"{col}_raw"]
            )
            if p["new_name"] == col:
                p["new_name"] = f"{col}_v2"
        elif name == "hours":
            err = float(p.pop("error_after"))
            p["hours"] = round(rng.uniform(err + 2, err * 8), 1)
        elif name == "rows":
            p["rows"] = max(1, int(math.exp(rng.uniform(0, math.log(300)))))
        elif name == "salt":
            p["salt"] = rng.getrandbits(32)
        elif name == "commit":
            model = base.target.split(".", 1)[1]
            p["message"] = rng.choice(CODE_MESSAGES).format(m=model)
            p["author"] = rng.choice(AUTHORS)
            p["date"] = _commit_date(rng)
    return p


def _camel(name: str) -> str:
    head, *rest = name.split("_")
    return head + "".join(w.title() for w in rest)


def _commit_date(rng: random.Random) -> str:
    base = dt.datetime(2026, 11, 30, 21, 0, tzinfo=dt.timezone(dt.timedelta(hours=13)))
    return (base + dt.timedelta(minutes=rng.randrange(5, 240))).isoformat()


def _noise(
    rng: random.Random, c: Catalog, fault: FaultSpec, benign: list[dict[str, str]]
) -> NoiseSpec:
    levels: list[Level] = ["low", "medium", "high"]
    level = rng.choices(levels, weights=[3, 5, 2])[0]
    p_flaky = {"low": 0.1, "medium": 0.3, "high": 0.6}[level]
    flaky = {
        var: str(rng.randrange(lo, hi)) for var, (lo, hi) in FLAKY.items() if rng.random() < p_flaky
    }
    freshness_warn = None
    if rng.random() < {"low": 0.1, "medium": 0.3, "high": 0.5}[level]:
        own = fault.params.get("table")
        options = [
            s
            for s in c.sources.values()
            if s.freshness_warn_hours and s.freshness_error_hours and c.table(s) != own
        ]
        if options:
            s = rng.choice(sorted(options, key=lambda s: s.id))
            assert s.freshness_warn_hours and s.freshness_error_hours
            freshness_warn = {
                "source": s.source_name,
                "table": c.table(s),
                "hours": round(
                    rng.uniform(s.freshness_warn_hours + 1, s.freshness_error_hours - 1), 1
                ),
            }
    benign_commit = None
    if rng.random() < 0.35:
        edit = rng.choice(benign)
        if edit["path"] != fault.params.get("path"):
            benign_commit = {
                **edit,
                "message": rng.choice(BENIGN_MESSAGES).format(m=edit["name"]),
                "author": rng.choice(AUTHORS),
                "date": _commit_date(rng),
            }
    lo, hi = CHATTER_LINES[level]
    return NoiseSpec(
        level=level,
        seed=rng.getrandbits(32),
        flaky=flaky,
        freshness_warn=freshness_warn,
        benign_commit=benign_commit,
        chatter=rng.randrange(lo, hi),
    )


_DESCRIPTION = re.compile(r"^(\s+description: )([A-Z][^\n>|]{20,})$", re.M)


def benign_edits(c: Catalog) -> list[dict[str, str]]:
    """Harmless one-line edits: a model description reworded, or a review comment added."""
    out = []
    for model in sorted(c.models):
        path = c.sql_path(model)
        text = c.sql(model)
        first = text.splitlines()[0] if text else ""
        name = c.models[model].name
        if first and text.count(first) == 1:
            out.append(
                {
                    "path": path,
                    "find": first,
                    "replace": f"-- Reviewed for the Q4 reporting refresh.\n{first}",
                    "name": name,
                }
            )
    for yml in sorted((c.project / "models").rglob("*.yml")):
        text = yml.read_text(encoding="utf-8")
        for m in _DESCRIPTION.finditer(text):
            line = m.group(0)
            if text.count(line) == 1 and line.rstrip().endswith("."):
                out.append(
                    {
                        "path": yml.relative_to(c.project).as_posix(),
                        "find": line,
                        "replace": line.rstrip()[:-1] + " (see the data catalogue).",
                        "name": yml.stem.strip("_"),
                    }
                )
    return out


def candidate_stream(c: Catalog, seed: int, split: str) -> list[Incident]:
    """The seeded candidate stream for one split, classes interleaved."""
    splits = assign_splits(c, seed)
    fams = {f for f, s in splits.items() if s == split}
    benign = benign_edits(c)
    per_class: dict[FaultClass, list[Incident]] = {}
    for fc, build in BUILDERS.items():
        rng = random.Random(f"stream:{seed}:{split}:{fc.value}")
        # Sorted first, so the stream doesn't depend on the order of nodes in the graph file.
        bases = sorted(
            build(c, fams), key=lambda b: (b.target, json.dumps(b.params, sort_keys=True))
        )
        if not bases:
            raise ValueError(f"no {fc.value} targets in the {split} split")
        rng.shuffle(bases)
        bases = _interleave_by_target(bases)
        items = []
        for i in range(PER_CLASS[split] * STREAM_FACTOR):
            base = bases[i % len(bases)]
            spec = FaultSpec(fault_class=fc, target=base.target, params=_vary(base, rng, c))
            items.append((spec, _noise(rng, c, spec, benign)))
        per_class[fc] = [
            Incident(id="", split=split, fault=spec, noise=noise) for spec, noise in items
        ]
    rng = random.Random(f"interleave:{seed}:{split}")
    out: list[Incident] = []
    for r in range(PER_CLASS[split] * STREAM_FACTOR):
        order = list(per_class)
        rng.shuffle(order)
        out.extend(per_class[fc][r] for fc in order)
    return [i.model_copy(update={"id": f"{split}-cand-{n:04d}"}) for n, i in enumerate(out, 1)]


def _interleave_by_target(bases: list[Base]) -> list[Base]:
    """Round-robin over targets, so the stream spreads across nodes before repeating one."""
    by_target: dict[str, list[Base]] = {}
    for b in bases:
        by_target.setdefault(b.target, []).append(b)
    queues = list(by_target.values())
    out = []
    while any(queues):
        for q in queues:
            if q:
                out.append(q.pop(0))
    return out


# -- files ------------------------------------------------------------------------------------


def split_file(directory: Path, split: str) -> Path:
    return directory / f"{split}.jsonl"


def load_split(directory: Path, split: str) -> list[Incident]:
    path = split_file(directory, split)
    if not path.exists():
        return []
    return [Incident.model_validate_json(line) for line in path.read_text("utf-8").splitlines()]


def write_jsonl(path: Path, items: list[Incident]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        "".join(i.model_dump_json(exclude_none=False) + "\n" for i in items),
        encoding="utf-8",
        newline="\n",  # committed files: the same bytes (and hashes) on every OS
    )


def sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def write_manifest(directory: Path, seed: int, pin: str) -> dict[str, Any]:
    files = sorted(p for p in directory.glob("*.jsonl"))
    manifest = {
        "seed": seed,
        "generator_version": GENERATOR_VERSION,
        "warehouse_graph": pin,
        "per_class": PER_CLASS,
        "files": {
            p.name: {"sha256": sha256(p), "lines": len(p.read_text("utf-8").splitlines())}
            for p in files
        },
    }
    (directory / "MANIFEST.json").write_text(
        json.dumps(manifest, indent=2) + "\n", "utf-8", newline="\n"
    )
    return manifest
