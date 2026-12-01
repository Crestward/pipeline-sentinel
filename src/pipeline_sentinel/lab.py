"""The fault lab: its own Postgres database, built from the same seed, dbt project and
`policies.yml` as the demo warehouse, so faults never touch warehouse-qa's eval warehouse.

- `reset()` builds it from nothing and records a **fingerprint** of the clean state.
- `verify_clean()` compares the current state with that fingerprint: every relation, column, row
  (content hashes, ignoring `_loaded_at`), view definition, grant, row-level policy and policy
  function, plus the workspace's git state. "Clean" means *all* of it matches.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
import tempfile
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from functools import cached_property
from pathlib import Path
from typing import Any

import psycopg
from psycopg import sql
from warehouse_graph.adapters.postgres import PostgresAdapter, principal_conninfo
from warehouse_graph.demo.datagen import DEFAULT_SEED, generate
from warehouse_graph.demo.load import conninfo_from_env, load_tables
from warehouse_graph.governance import load_policies, resolve
from warehouse_graph.governance.policies import PolicySpec
from warehouse_graph.governance.postgres import compile_postgres
from warehouse_graph.graph import GraphArtifact

from pipeline_sentinel.config import Env
from pipeline_sentinel.workspace import Workspace

RAW = "raw"
SNAPSHOTS = "sentinel_snap"
SCHEMAS = ("raw", "staging", "intermediate", "marts", "marts_base", "policy", "audit")
# The nightly load is simulated by refreshing `_loaded_at`; older than this, refresh again.
REFRESH_AFTER = dt.timedelta(hours=4)
SENTINEL = "sentinel"
SAMPLE_ROWS = 5


class LabError(RuntimeError):
    pass


def _q(schema: str, table: str) -> sql.Composed:
    return sql.SQL("{}.{}").format(sql.Identifier(schema), sql.Identifier(table))


def _first_line(e: Exception) -> str:
    return str(e).strip().splitlines()[0] if str(e).strip() else type(e).__name__


class Lab:
    def __init__(self, env: Env, graph: GraphArtifact | None = None) -> None:
        self.env = env
        self.graph = graph or GraphArtifact.load(env.graph)
        self.workspace = Workspace(env.workspace, env.database)
        self.state_file = env.workspace.parent / "lab-state.json"
        # warehouse-graph's adapters and loader read the database name from the environment.
        os.environ["POSTGRES_DB"] = env.database

    # -- connections -------------------------------------------------------------------------

    def conninfo(self, dbname: str | None = None) -> str:
        return psycopg.conninfo.make_conninfo(
            conninfo_from_env(), dbname=dbname or self.env.database
        )

    def connect(self) -> psycopg.Connection[Any]:
        return psycopg.connect(self.conninfo(), autocommit=True)

    @cached_property
    def spec(self) -> PolicySpec:
        return resolve(load_policies(self.env.policies), self.graph)

    # -- state -------------------------------------------------------------------------------

    def _state(self) -> dict[str, Any]:
        if not self.state_file.exists():
            raise LabError("no lab yet: run `pipeline-sentinel lab reset` (make reset-warehouse)")
        state: dict[str, Any] = json.loads(self.state_file.read_text(encoding="utf-8"))
        return state

    def _save_state(self, state: dict[str, Any]) -> None:
        self.state_file.parent.mkdir(parents=True, exist_ok=True)
        self.state_file.write_text(json.dumps(state, indent=1, sort_keys=True), encoding="utf-8")

    @property
    def loaded_at(self) -> dt.datetime:
        return dt.datetime.fromisoformat(self._state()["loaded_at"])

    # -- build -------------------------------------------------------------------------------

    def reset(self) -> dict[str, str]:
        """Drop and rebuild the lab: raw data, dbt build, policies. Records the clean state."""
        with psycopg.connect(self.conninfo("postgres"), autocommit=True) as c:
            c.execute(
                sql.SQL("drop database if exists {} with (force)").format(
                    sql.Identifier(self.env.database)
                )
            )
            c.execute(sql.SQL("create database {}").format(sql.Identifier(self.env.database)))
        with psycopg.connect(self.conninfo()) as conn:
            load_tables(conn, generate(DEFAULT_SEED))
        self.workspace.create(self.env.dbt_project)
        with tempfile.TemporaryDirectory() as logs:
            run = self.workspace.dbt(["build"], Path(logs))
        if run.returncode != 0:
            raise LabError("dbt build failed on the clean lab:\n" + run.stdout[-3000:])
        self.govern(strict=True)
        loaded_at = self._max_loaded_at()
        fingerprint = self.fingerprint()
        self._save_state(
            {
                "loaded_at": loaded_at.isoformat(),
                "baseline": fingerprint,
                "commit": self.workspace.head(),
            }
        )
        return fingerprint

    def _max_loaded_at(self) -> dt.datetime:
        with self.connect() as conn:
            parts = [
                sql.SQL("select max(_loaded_at) from {}").format(_q(RAW, t)) for t in self._raw()
            ]
            row = conn.execute(sql.SQL(" union all ").join(parts)).fetchall()
        latest: dt.datetime = max(r[0] for r in row)
        return latest

    def _raw(self) -> list[str]:
        with self.connect() as conn:
            rows = conn.execute(
                "select tablename from pg_tables where schemaname = %s order by 1", (RAW,)
            ).fetchall()
        return [r[0] for r in rows]

    def prepare(self) -> dt.datetime:
        """The nightly load: every raw table counts as loaded recently. Returns the load time."""
        state = self._state()
        loaded_at = dt.datetime.fromisoformat(state["loaded_at"])
        now = dt.datetime.now(dt.UTC)
        if now - loaded_at < REFRESH_AFTER:
            return loaded_at
        with self.connect() as conn:
            for t in self._raw():
                conn.execute(sql.SQL("update {} set _loaded_at = %s").format(_q(RAW, t)), (now,))
        state["loaded_at"] = now.isoformat()
        self._save_state(state)
        return now

    def set_loaded_at(self, table: str, when: dt.datetime) -> None:
        with self.connect() as conn:
            conn.execute(sql.SQL("update {} set _loaded_at = %s").format(_q(RAW, table)), (when,))

    def build(self, select: str | None = None) -> None:
        """Rebuild (part of) the project after a revert; it must pass."""
        args = ["build"] + (["--select", select] if select else [])
        with tempfile.TemporaryDirectory() as logs:
            run = self.workspace.dbt(args, Path(logs))
        if run.returncode != 0:
            raise LabError(f"revert build `{' '.join(args)}` failed:\n" + run.stdout[-3000:])

    # -- raw table snapshots -----------------------------------------------------------------

    def snapshot(self, table: str) -> None:
        """Copy `raw.<table>` (structure and rows) before a fault changes it."""
        with self.connect() as conn, conn.transaction():
            conn.execute(
                sql.SQL("create schema if not exists {}").format(sql.Identifier(SNAPSHOTS))
            )
            conn.execute(
                sql.SQL("create table {} (like {} including all)").format(
                    _q(SNAPSHOTS, table), _q(RAW, table)
                )
            )
            conn.execute(
                sql.SQL("insert into {} select * from {}").format(
                    _q(SNAPSHOTS, table), _q(RAW, table)
                )
            )

    def restore_snapshots(self) -> list[str]:
        """Put back every snapshotted raw table, exactly. Dependent views are dropped with the
        changed table; the caller rebuilds them."""
        with self.connect() as conn:
            tables = [
                r[0]
                for r in conn.execute(
                    "select tablename from pg_tables where schemaname = %s order by 1",
                    (SNAPSHOTS,),
                ).fetchall()
            ]
            for t in tables:
                with conn.transaction():
                    conn.execute(sql.SQL("drop table if exists {} cascade").format(_q(RAW, t)))
                    conn.execute(
                        sql.SQL("create table {} (like {} including all)").format(
                            _q(RAW, t), _q(SNAPSHOTS, t)
                        )
                    )
                    conn.execute(
                        sql.SQL("insert into {} select * from {}").format(
                            _q(RAW, t), _q(SNAPSHOTS, t)
                        )
                    )
                    conn.execute(sql.SQL("drop table {}").format(_q(SNAPSHOTS, t)))
        return tables

    # -- locks (infra_transient) -------------------------------------------------------------

    @contextmanager
    def hold_lock(self, schema: str, table: str, terminate_waiter: bool = False) -> Iterator[None]:
        """Hold an exclusive lock on one relation, like a maintenance job would. With
        `terminate_waiter`, also kill the first dbt connection that queues behind it (a dropped
        connection, from dbt's side)."""
        holder = psycopg.connect(self.conninfo(), application_name="kiwi-maintenance")
        stop = threading.Event()
        watcher: threading.Thread | None = None
        try:
            row = holder.execute(
                "select relkind from pg_class where oid = to_regclass(%s)",
                (f'"{schema}"."{table}"',),
            ).fetchone()
            if row and row[0] == "v":
                # LOCK on a policy view checks the view owner's rights on its base table, which
                # are read-only. An ALTER takes the same lock; it is rolled back at the end.
                holder.execute(
                    sql.SQL("alter view {} set (security_barrier = true)").format(_q(schema, table))
                )
            else:
                holder.execute(
                    sql.SQL("lock table {} in access exclusive mode").format(_q(schema, table))
                )
            if terminate_waiter:
                watcher = threading.Thread(
                    target=self._terminate_waiter, args=(schema, table, stop), daemon=True
                )
                watcher.start()
            yield
        finally:
            stop.set()
            if watcher:
                watcher.join(timeout=10)
            holder.rollback()
            holder.close()

    def _terminate_waiter(self, schema: str, table: str, stop: threading.Event) -> None:
        query = """
            select l.pid from pg_locks l
            join pg_stat_activity a on a.pid = l.pid
            where not l.granted and l.relation = to_regclass(%s)
              and a.application_name not like 'kiwi-%%'
            limit 1"""
        with psycopg.connect(self.conninfo(), autocommit=True) as conn:
            while not stop.is_set():
                row = conn.execute(query, (f'"{schema}"."{table}"',)).fetchone()
                if row:
                    conn.execute("select pg_terminate_backend(%s)", (row[0],))
                    return
                time.sleep(0.05)

    # -- governance --------------------------------------------------------------------------

    def govern(self, strict: bool) -> list[str]:
        """Reapply `policies.yml` (dbt replaces tables, which drops their grants and policies).

        Strict: one transaction, any error raises (used on the clean lab). Otherwise each
        statement runs on its own savepoint and failures are returned: the nightly job's policy
        step after a failed build, where some relations may be missing. Grants come after the
        revokes, so a statement that fails leaves *less* access, never more.
        """
        if strict:
            PostgresAdapter(self.graph, admin_conninfo=self.conninfo()).apply_policies(self.spec)
            return []
        failures: list[str] = []
        with psycopg.connect(self.conninfo()) as conn, conn.transaction():
            for stmt in compile_postgres(self.spec):
                try:
                    with conn.transaction():
                        conn.execute(stmt)
                except psycopg.Error as e:
                    failures.append(f"{stmt.split(chr(10))[0][:120]} -> {_first_line(e)}")
        return failures

    # -- what the sentinel principal can see -------------------------------------------------

    def observe(self, run_results: dict[str, Any] | None) -> dict[str, Any]:
        """Collected as `sentinel`, through the same policies as any other principal: row counts
        of every relation it may read, and up to five rows from each failing or warning test."""
        access = self.spec.access[SENTINEL]
        counts: dict[str, Any] = {}
        samples: dict[str, Any] = {}
        with psycopg.connect(principal_conninfo(access.principal), autocommit=True) as conn:
            conn.execute("set statement_timeout = '10s'")
            for node_id, rel in sorted(access.relations.items()):
                try:
                    row = conn.execute(
                        sql.SQL("select count(*) from {}").format(_q(rel.schema, rel.table))
                    ).fetchone()
                    counts[node_id] = row[0] if row else None
                except psycopg.Error as e:
                    counts[node_id] = {"error": _first_line(e)}
            for r in (run_results or {}).get("results", []):
                if not r["unique_id"].startswith("test.") or r["status"] not in (
                    "fail",
                    "warn",
                    "error",
                ):
                    continue
                code = (r.get("compiled_code") or "").strip().rstrip(";")
                if not code:
                    continue
                try:
                    cur = conn.execute(f"select * from ({code}) as t limit {SAMPLE_ROWS}")
                    samples[r["unique_id"]] = {
                        "columns": [d.name for d in cur.description or []],
                        "rows": [[None if v is None else str(v) for v in row] for row in cur],
                    }
                except psycopg.Error as e:
                    samples[r["unique_id"]] = {"error": _first_line(e)}
        return {"principal": SENTINEL, "row_counts": counts, "failing_test_samples": samples}

    # -- clean state -------------------------------------------------------------------------

    def fingerprint(self) -> dict[str, str]:
        """Everything that defines the clean state, as key -> short hash or value."""
        fp: dict[str, str] = {}
        schemas = list(SCHEMAS)
        with self.connect() as conn:
            rels = conn.execute(
                """select n.nspname, c.relname, c.relkind, pg_get_userbyid(c.relowner),
                          case when c.relkind = 'v' then pg_get_viewdef(c.oid) end
                   from pg_class c join pg_namespace n on n.oid = c.relnamespace
                   where n.nspname = any(%s) and c.relkind in ('r', 'v', 'm', 'p')
                   order by 1, 2""",
                (schemas,),
            ).fetchall()
            for schema, name, kind, owner, viewdef in rels:
                key = f"{schema}.{name}"
                fp[f"relation:{key}"] = f"{kind} owner={owner}"
                if viewdef is not None:
                    fp[f"view:{key}"] = _h(viewdef)
                if kind in ("r", "p"):
                    hashed = sql.SQL(
                        "select count(*), md5(coalesce(string_agg(h, '' order by h), '')) from"
                        " (select md5((to_jsonb(t) - '_loaded_at')::text) as h from {} t) x"
                    ).format(_q(schema, name))
                    row = conn.execute(hashed).fetchone()
                    assert row is not None
                    fp[f"rows:{key}"] = f"{row[0]} {row[1][:12]}"
            for schema, table, cols in conn.execute(
                """select table_schema, table_name,
                          string_agg(column_name || ' ' || data_type || ' ' || is_nullable,
                                     ', ' order by ordinal_position)
                   from information_schema.columns where table_schema = any(%s)
                   group by 1, 2""",
                (schemas,),
            ).fetchall():
                fp[f"columns:{schema}.{table}"] = _h(cols)
            grants = conn.execute(
                """select grantee || ' ' || table_schema || '.' || table_name || ' '
                          || privilege_type
                   from information_schema.role_table_grants
                   where table_schema = any(%s) and grantee <> 'warehouse'
                   union all
                   select grantee || ' ' || table_schema || '.' || table_name || '.'
                          || column_name || ' ' || privilege_type
                   from information_schema.column_privileges
                   where table_schema = any(%s) and grantee <> 'warehouse'
                   order by 1""",
                (schemas, schemas),
            ).fetchall()
            fp["grants"] = _h("\n".join(g[0] for g in grants)) + f" ({len(grants)})"
            schema_grants = conn.execute(
                """select n.nspname, coalesce(n.nspacl::text, '') from pg_namespace n
                   where n.nspname = any(%s) order by 1""",
                (schemas,),
            ).fetchall()
            for schema, acl in schema_grants:
                fp[f"schema:{schema}"] = _h(acl)
            for schema, table, name, roles, qual in conn.execute(
                """select schemaname, tablename, policyname, roles::text, qual from pg_policies
                   where schemaname = any(%s) order by 1, 2, 3""",
                (schemas,),
            ).fetchall():
                fp[f"rls:{schema}.{table}.{name}"] = _h(f"{roles} {qual}")
            for schema, table, rls in conn.execute(
                """select n.nspname, c.relname, c.relrowsecurity from pg_class c
                   join pg_namespace n on n.oid = c.relnamespace
                   where n.nspname = any(%s) and c.relkind = 'r' and c.relrowsecurity""",
                (schemas,),
            ).fetchall():
                fp[f"rls-enabled:{schema}.{table}"] = str(rls)
            for name, definition in conn.execute(
                """select p.proname, pg_get_functiondef(p.oid) from pg_proc p
                   join pg_namespace n on n.oid = p.pronamespace
                   where n.nspname = 'policy' order by 1"""
            ).fetchall():
                fp[f"function:policy.{name}"] = _h(definition)
            snaps = conn.execute(
                "select count(*) from pg_tables where schemaname = %s", (SNAPSHOTS,)
            ).fetchone()
            if snaps and snaps[0]:
                fp["snapshots-left"] = str(snaps[0])
        fp["workspace"] = "clean" if self.workspace.is_clean() else "changed"
        return fp

    def verify_clean(self) -> list[str]:
        """Differences from the clean state recorded by `reset()`; empty means clean."""
        baseline: dict[str, str] = self._state()["baseline"]
        now = self.fingerprint()
        problems = [
            f"{k}: {baseline.get(k, '<missing>')} -> {now.get(k, '<missing>')}"
            for k in sorted(set(baseline) | set(now))
            if baseline.get(k) != now.get(k)
        ]
        # Content hashes ignore `_loaded_at`, so check it separately: every raw row carries the
        # last load time (a stale_source fault or freshness noise left behind would show here).
        loaded_at = self.loaded_at
        with self.connect() as conn:
            for t in self._raw():
                lo, hi = conn.execute(
                    sql.SQL("select min(_loaded_at), max(_loaded_at) from {}").format(_q(RAW, t))
                ).fetchone() or (None, None)
                if lo != loaded_at or hi != loaded_at:
                    problems.append(f"loaded_at:raw.{t}: {lo}..{hi}, expected {loaded_at}")
        return problems


def _h(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()[:12]
