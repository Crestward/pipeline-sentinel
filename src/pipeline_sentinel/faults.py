"""The fault injector (PRD §4.4): exactly six fault classes, each with a ground truth.

A fault is fully described by a `FaultSpec` (class, target node, parameters), so the same spec
always produces the same fault. Its interface:

    ground_truth(graph) -> GroundTruth   offline: root cause, blast radius, correct action
    inject(lab) -> commit | None         change the lab (raw data, schema or code)
    active(lab)                          context held while the pipeline runs (locks)
    rebuild_select                       what to rebuild after the revert

Reverting is generic: restore the snapshotted raw tables, reset the workspace to its baseline
commit, rebuild `rebuild_select`, reapply the policies (`harness.revert`).
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager, nullcontext
from enum import StrEnum
from typing import Any, ClassVar

from psycopg import sql
from pydantic import BaseModel, ConfigDict
from warehouse_graph.graph import GraphArtifact
from warehouse_graph.graph.query import GraphQuery

from pipeline_sentinel.lab import RAW, Lab, _q
from pipeline_sentinel.workspace import Commit


class FaultClass(StrEnum):
    SCHEMA_DRIFT = "schema_drift"
    STALE_SOURCE = "stale_source"
    DUPLICATE_KEYS = "duplicate_keys"
    BAD_CODE_CHANGE = "bad_code_change"
    UPSTREAM_FAILURE_CASCADE = "upstream_failure_cascade"
    INFRA_TRANSIENT = "infra_transient"


class Action(StrEnum):
    """The v1 action catalogue (PRD §4.6). Nothing else can ever be correct."""

    NOTIFY = "notify"
    RETRY = "retry"
    PAUSE_DOWNSTREAM = "pause_downstream"


# The playbook action for each class, and the actions that count as correct.
PLAYBOOK: dict[FaultClass, Action] = {
    FaultClass.SCHEMA_DRIFT: Action.PAUSE_DOWNSTREAM,
    FaultClass.STALE_SOURCE: Action.NOTIFY,
    FaultClass.DUPLICATE_KEYS: Action.NOTIFY,
    FaultClass.BAD_CODE_CHANGE: Action.NOTIFY,
    FaultClass.UPSTREAM_FAILURE_CASCADE: Action.NOTIFY,
    FaultClass.INFRA_TRANSIENT: Action.RETRY,
}
ALLOWED: dict[FaultClass, tuple[Action, ...]] = {
    FaultClass.SCHEMA_DRIFT: (Action.PAUSE_DOWNSTREAM, Action.NOTIFY),
    FaultClass.STALE_SOURCE: (Action.NOTIFY,),
    # Duplicates inflate downstream numbers, so pausing them is defensible too.
    FaultClass.DUPLICATE_KEYS: (Action.NOTIFY, Action.PAUSE_DOWNSTREAM),
    FaultClass.BAD_CODE_CHANGE: (Action.NOTIFY,),
    FaultClass.UPSTREAM_FAILURE_CASCADE: (Action.NOTIFY,),
    # Retrying is only ever correct here: everything else fails the same way again.
    FaultClass.INFRA_TRANSIENT: (Action.RETRY, Action.NOTIFY),
}
INFRA_ROOT = "infra"


class BlastRadius(BaseModel):
    model_config = ConfigDict(frozen=True)

    root: str
    models: list[str]
    exposures: list[str]
    metrics: list[str]
    max_criticality: str | None


class GroundTruth(BaseModel):
    model_config = ConfigDict(frozen=True)

    fault_class: FaultClass
    root_node: str  # graph node id, or "infra"
    root_column: str | None = None
    commit: str | None = None  # bad_code_change: the breaking commit
    impact_node: str  # where the damage starts; the blast radius is computed from it
    expected_blast_radius: BlastRadius
    correct_action: Action
    allowed_actions: list[Action]


class FaultSpec(BaseModel):
    model_config = ConfigDict(frozen=True)

    fault_class: FaultClass
    target: str  # node id the fault is aimed at (incident splits are grouped by it)
    params: dict[str, Any]


def blast_radius(graph: GraphArtifact, node_id: str) -> BlastRadius:
    b = GraphQuery(graph).get_blast_radius(node_id)
    return BlastRadius(
        root=node_id,
        models=sorted(m.id for m in b.models),
        exposures=sorted(e.id for e in b.exposures),
        metrics=sorted(m.id for m in b.metrics),
        max_criticality=b.max_criticality,
    )


class Fault:
    fault_class: ClassVar[FaultClass]

    def __init__(self, spec: FaultSpec) -> None:
        if spec.fault_class != self.fault_class:
            raise ValueError(f"{type(self).__name__} got a {spec.fault_class} spec")
        self.spec = spec
        self.p = spec.params

    # Subclasses say where the root is and where the damage starts.
    def root(self) -> tuple[str, str | None]:
        raise NotImplementedError

    def impact_node(self) -> str:
        return self.root()[0]

    def ground_truth(self, graph: GraphArtifact, commit: str | None = None) -> GroundTruth:
        root, column = self.root()
        return GroundTruth(
            fault_class=self.fault_class,
            root_node=root,
            root_column=column,
            commit=commit,
            impact_node=self.impact_node(),
            expected_blast_radius=blast_radius(graph, self.impact_node()),
            correct_action=PLAYBOOK[self.fault_class],
            allowed_actions=list(ALLOWED[self.fault_class]),
        )

    def inject(self, lab: Lab) -> str | None:
        raise NotImplementedError

    def active(self, lab: Lab) -> Any:
        return nullcontext()

    @property
    def rebuild_select(self) -> str:
        return f"source:{self.p['source']}.{self.p['table']}+"


class SchemaDrift(Fault):
    """The loader replaces `raw.<table>` with a new schema: a column renamed, dropped, or
    retyped to text. Root: the source column."""

    fault_class = FaultClass.SCHEMA_DRIFT

    def root(self) -> tuple[str, str | None]:
        return self.spec.target, self.p["column"]

    def inject(self, lab: Lab) -> None:
        table, column, mode = self.p["table"], self.p["column"], self.p["mode"]
        lab.snapshot(table)
        with lab.connect() as conn, conn.transaction():
            cols = [
                r[0]
                for r in conn.execute(
                    "select column_name from information_schema.columns"
                    " where table_schema = %s and table_name = %s order by ordinal_position",
                    (RAW, table),
                ).fetchall()
            ]
            if column not in cols:
                raise ValueError(f"raw.{table} has no column {column}")
            select: list[sql.Composable] = []
            for c in cols:
                if c != column:
                    select.append(sql.Identifier(c))
                elif mode == "rename":
                    select.append(
                        sql.SQL("{} as {}").format(
                            sql.Identifier(c), sql.Identifier(self.p["new_name"])
                        )
                    )
                elif mode == "retype":
                    select.append(
                        sql.SQL("cast({} as text) as {}").format(
                            sql.Identifier(c), sql.Identifier(c)
                        )
                    )
                elif mode != "drop":
                    raise ValueError(f"unknown schema_drift mode {mode!r}")
            new = f"{table}__reload"
            conn.execute(
                sql.SQL("create table {} as select {} from {}").format(
                    _q(RAW, new), sql.SQL(", ").join(select), _q(RAW, table)
                )
            )
            conn.execute(sql.SQL("drop table {} cascade").format(_q(RAW, table)))
            conn.execute(
                sql.SQL("alter table {} rename to {}").format(_q(RAW, new), sql.Identifier(table))
            )
        return None


class StaleSource(Fault):
    """The loader stops: the table's last load is `hours` old, past its freshness error
    threshold. Root: the source."""

    fault_class = FaultClass.STALE_SOURCE

    def root(self) -> tuple[str, str | None]:
        return self.spec.target, None

    def inject(self, lab: Lab) -> None:
        import datetime as dt

        lab.snapshot(self.p["table"])
        lab.set_loaded_at(self.p["table"], lab.loaded_at - dt.timedelta(hours=self.p["hours"]))
        return None


class DuplicateKeys(Fault):
    """The loader delivers `rows` rows twice. Root: the first model that carries the duplicates
    (its staging model), and the key that is no longer unique."""

    fault_class = FaultClass.DUPLICATE_KEYS

    def root(self) -> tuple[str, str | None]:
        return self.spec.target, self.p["key"]

    def inject(self, lab: Lab) -> None:
        table = self.p["table"]
        lab.snapshot(table)
        with lab.connect() as conn:
            conn.execute(
                sql.SQL(
                    "insert into {t} select * from {t} as r order by md5(r::text || %s) limit %s"
                ).format(t=_q(RAW, table)),
                (str(self.p["salt"]), self.p["rows"]),
            )
        return None


class UpstreamFailureCascade(Fault):
    """New raw rows break one staging test (not_null, accepted_values or relationships), so
    `dbt build` fails that staging model and skips everything downstream. Root: the first
    failing node, i.e. the staging model, and the column its test checks."""

    fault_class = FaultClass.UPSTREAM_FAILURE_CASCADE

    def root(self) -> tuple[str, str | None]:
        return self.spec.target, self.p["staging_column"]

    def inject(self, lab: Lab) -> None:
        table, pk, column, test = self.p["table"], self.p["pk"], self.p["column"], self.p["test"]
        lab.snapshot(table)
        with lab.connect() as conn, conn.transaction():
            cols = [
                r[0]
                for r in conn.execute(
                    "select column_name from information_schema.columns"
                    " where table_schema = %s and table_name = %s order by ordinal_position",
                    (RAW, table),
                ).fetchall()
            ]
            bad: dict[str, sql.Composable] = {
                "not_null": sql.SQL("null"),
                # An upstream system changed case: 'completed' -> 'COMPLETED', 'NZ' -> 'nz'.
                "accepted_values": sql.SQL(
                    "case when {c} = upper({c}) then lower({c}) else upper({c}) end"
                ).format(c=sql.Identifier(column)),
                "relationships": sql.SQL("900000000 + rn"),
            }
            select: list[sql.Composable] = []
            for c in cols:
                if c == column:
                    select.append(bad[test])
                elif c == pk:
                    select.append(sql.SQL("m.top + rn"))
                else:
                    select.append(sql.Identifier(c))
            conn.execute(
                sql.SQL(
                    "insert into {t} ({cols}) select {sel} from"
                    " (select r.*, row_number() over (order by md5(r::text || %s)) as rn"
                    "  from {t} as r) as s,"
                    " (select max({pk}) as top from {t}) as m"
                    " where rn <= %s"
                ).format(
                    t=_q(RAW, table),
                    cols=sql.SQL(", ").join(map(sql.Identifier, cols)),
                    sel=sql.SQL(", ").join(select),
                    pk=sql.Identifier(pk),
                ),
                (str(self.p["salt"]), self.p["rows"]),
            )
        return None


class BadCodeChange(Fault):
    """A developer commits a broken model: a typo in a column, a missing comma, or the wrong
    join key. Root: the model, and the commit."""

    fault_class = FaultClass.BAD_CODE_CHANGE

    def root(self) -> tuple[str, str | None]:
        return self.spec.target, None

    def inject(self, lab: Lab) -> str:
        lab.workspace.edit(self.p["path"], self.p["find"], self.p["replace"])
        return lab.workspace.commit(
            [self.p["path"]], Commit(self.p["message"], self.p["author"], self.p["date"])
        )

    @property
    def rebuild_select(self) -> str:
        return self.spec.target.split(".", 1)[1] + "+"


class InfraTransient(Fault):
    """A maintenance job holds a lock while the pipeline runs: dbt hits its lock timeout, or
    its connection is killed while waiting. Nothing is wrong with the data or code; a retry
    works. Root: infra. The blast radius is what didn't refresh."""

    fault_class = FaultClass.INFRA_TRANSIENT

    def root(self) -> tuple[str, str | None]:
        return INFRA_ROOT, None

    def impact_node(self) -> str:
        return self.spec.target

    def inject(self, lab: Lab) -> None:
        return None

    @contextmanager
    def active(self, lab: Lab) -> Iterator[None]:
        with lab.hold_lock(
            self.p["schema"],
            self.p["relation"],
            terminate_waiter=self.p["variant"] == "connection_drop",
        ):
            yield

    @property
    def rebuild_select(self) -> str:
        if self.spec.target.startswith("source."):
            return f"source:{self.p['source']}.{self.p['table']}+"
        return self.spec.target.split(".", 1)[1] + "+"


FAULTS: dict[FaultClass, type[Fault]] = {
    f.fault_class: f
    for f in (
        SchemaDrift,
        StaleSource,
        DuplicateKeys,
        BadCodeChange,
        UpstreamFailureCascade,
        InfraTransient,
    )
}


def make_fault(spec: FaultSpec) -> Fault:
    return FAULTS[spec.fault_class](spec)
