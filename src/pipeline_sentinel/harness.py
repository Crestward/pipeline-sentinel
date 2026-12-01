"""The two-pass evaluation harness (PRD §4.7, task 10.6).

**Live pass**, one incident at a time:
    prepare -> noise + inject -> run the nightly job -> save the bundle -> live configs ->
    revert -> verify the lab is clean.
The job is `dbt source freshness`, a full `dbt build` (never a selection: that would point at
the fault), then the policy step. Only configs that query the warehouse run here.

**Offline pass**: every other config reads the saved bundles (B1 via the Batch API, System 1).

**Composition**: full Sentinel is never run end to end in the eval. System 1 is deterministic and
System 2's input doesn't depend on it, so for any τ the result is System 1's where it resolves the
incident and System 2's recorded result otherwise. `Router` is the production path; a test checks
that it gives exactly the composed result.
"""

from __future__ import annotations

import datetime as dt
import gzip
import json
import re
import shutil
import time
import uuid
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Protocol

from pydantic import BaseModel

from pipeline_sentinel.bundle import EVIDENCE, Bundle, Evidence
from pipeline_sentinel.faults import PLAYBOOK, Action, FaultClass, make_fault
from pipeline_sentinel.incidents import Incident
from pipeline_sentinel.lab import Lab
from pipeline_sentinel.noise import NoiseSpec, _ts

JOB = "nightly_build"


class Diagnosis(BaseModel):
    incident_id: str
    config: str
    tier: str = "system1"  # system1 | system2 | baseline
    resolved: bool = True  # False: "needs a human" (counts as wrong)
    fault_class: FaultClass | None = None
    root_node: str | None = None
    root_column: str | None = None
    ranked_nodes: list[str] = []  # best first; top-3 accuracy reads the first three
    blast_radius: list[str] | None = None  # model and exposure ids, if the config predicts it
    actions: list[Action] = []
    confidence: float = 0.0
    llm_calls: int = 0
    tokens: int = 0
    usd: float = 0.0
    seconds: float = 0.0
    extra: dict[str, Any] = {}


class OfflineConfig(Protocol):
    name: str

    def diagnose(self, evidence: Evidence) -> Diagnosis: ...


class LiveConfig(Protocol):
    name: str

    def diagnose(self, evidence: Evidence, lab: Lab) -> Diagnosis: ...


# -- the job ----------------------------------------------------------------------------------


@dataclass
class JobRun:
    run_id: str
    failed: bool
    signature: list[tuple[str, str]]
    run_results: dict[str, Any] | None
    lines: list[str] = field(default_factory=list)


def _line(level: str, run_id: str, text: str, at: dt.datetime | None = None) -> str:
    return f"{_ts(at or dt.datetime.now(dt.UTC))} - dagster - {level} - {JOB} - {run_id} - {text}"


def run_job(lab: Lab, fault_active: Any, noise: NoiseSpec, run_id: str, out: Path) -> JobRun:
    """Freshness, build, policies; writes the evidence files into `out`."""
    out.mkdir(parents=True, exist_ok=True)
    dbt_logs = out / "_dbt_logs"
    started = dt.datetime.now(dt.UTC)
    lines = [_line("INFO", run_id, f'RUN_START - Started execution of run for "{JOB}".')]

    def step(name: str, rc: int, begin: dt.datetime, detail: str = "") -> None:
        end = dt.datetime.now(dt.UTC)
        seconds = (end - begin).total_seconds()
        lines.append(
            _line(
                "DEBUG", run_id, f'{name} - STEP_START - Started execution of step "{name}".', begin
            )
        )
        if rc == 0:
            lines.append(
                _line(
                    "INFO",
                    run_id,
                    f'{name} - STEP_SUCCESS - Finished execution of step "{name}"'
                    f" in {seconds:.2f}s.",
                    end,
                )
            )
        else:
            lines.append(
                _line(
                    "ERROR",
                    run_id,
                    f'{name} - STEP_FAILURE - Execution of step "{name}" failed: {detail}',
                    end,
                )
            )

    ws = lab.workspace
    with fault_active:
        begin = dt.datetime.now(dt.UTC)
        fresh = ws.dbt(["source", "freshness"], dbt_logs, noise.env(), collect=("sources.json",))
        step(
            "dbt_source_freshness",
            fresh.returncode,
            begin,
            f"dbt exited with code {fresh.returncode}",
        )
        begin = dt.datetime.now(dt.UTC)
        build = ws.dbt(["build"], dbt_logs, noise.env(), collect=("run_results.json",))
        step("dbt_build", build.returncode, begin, f"dbt exited with code {build.returncode}")
    begin = dt.datetime.now(dt.UTC)
    policy_failures = lab.govern(strict=False)
    step(
        "apply_policies",
        1 if policy_failures else 0,
        begin,
        f"{len(policy_failures)} statement(s) failed; first: {policy_failures[0]}"
        if policy_failures
        else "",
    )
    failed_steps = [
        n
        for n, rc in (("dbt_source_freshness", fresh.returncode), ("dbt_build", build.returncode))
        if rc != 0
    ]
    finished = dt.datetime.now(dt.UTC)
    if failed_steps:
        lines.append(
            _line(
                "ERROR",
                run_id,
                f'RUN_FAILURE - Execution of run for "{JOB}" failed. Steps failed: {failed_steps}.',
                finished,
            )
        )
    else:
        lines.append(
            _line("INFO", run_id, f'RUN_SUCCESS - Finished execution of run for "{JOB}".', finished)
        )
    # By timestamp only: lines from the same moment keep the order they were written in.
    lines = sorted(lines + noise.chatter_lines(started, finished, run_id), key=lambda s: s[:29])

    rr = (
        json.loads(build.artifacts["run_results.json"])
        if "run_results.json" in build.artifacts
        else None
    )
    sources = (
        json.loads(fresh.artifacts["sources.json"]) if "sources.json" in fresh.artifacts else None
    )
    (out / "orchestrator.log").write_text("\n".join(lines) + "\n", "utf-8")
    (out / "dbt_freshness.log").write_text(fresh.stdout, "utf-8")
    (out / "dbt_build.log").write_text(build.stdout, "utf-8")
    for name, data in (*fresh.artifacts.items(), *build.artifacts.items()):
        (out / name).write_bytes(data)
    debug = dbt_logs / "dbt.log"
    if debug.exists():
        (out / "dbt.log.gz").write_bytes(gzip.compress(debug.read_bytes(), mtime=0))
    shutil.rmtree(dbt_logs, ignore_errors=True)
    (out / "git_diff.patch").write_text(ws.diff_since_baseline(), "utf-8")
    (out / "git_log.txt").write_text(ws.log_since_baseline(), "utf-8")
    run = {
        "run_id": run_id,
        "job": JOB,
        "started_at": started.isoformat(),
        "finished_at": finished.isoformat(),
        "steps": {
            "dbt_source_freshness": {"returncode": fresh.returncode, "seconds": fresh.seconds},
            "dbt_build": {"returncode": build.returncode, "seconds": build.seconds},
            "apply_policies": {"failed_statements": policy_failures},
        },
        "failed_steps": failed_steps,
    }
    (out / "run.json").write_text(json.dumps(run, indent=1), "utf-8")
    (out / "observations.json").write_text(json.dumps(lab.observe(rr), indent=1), "utf-8")
    return JobRun(run_id, bool(failed_steps), signature(rr, sources), rr, lines)


def signature(rr: dict[str, Any] | None, sources: dict[str, Any] | None) -> list[tuple[str, str]]:
    """Everything that didn't pass, by id: the reproducible shape of an incident."""
    sig = [
        (r["unique_id"], r["status"])
        for r in (rr or {}).get("results", [])
        if r["status"] not in ("success", "pass", "no-op")
    ]
    sig += [
        (r["unique_id"], r["status"])
        for r in (sources or {}).get("results", [])
        if r["status"] != "pass"
    ]
    return sorted(sig)


# -- live pass --------------------------------------------------------------------------------


@dataclass
class LiveOutcome:
    incident: Incident
    failed: bool
    dirty: list[str]  # differences from the clean state after the revert (must be empty)
    seconds: float
    diagnoses: list[Diagnosis]


def revert(lab: Lab, select: Iterable[str]) -> None:
    lab.workspace.reset()
    lab.restore_snapshots()
    lab.build(" ".join(sorted(set(select))))
    lab.govern(strict=True)


def run_incident(
    lab: Lab,
    incident: Incident,
    bundle_root: Path,
    live_configs: list[LiveConfig] = (),  # type: ignore[assignment]
    seed: int = 0,
    keep: Callable[[JobRun], bool] = lambda job: job.failed,
) -> LiveOutcome:
    """One live incident. The bundle is kept only if `keep(job)` (by default: the job failed)."""
    start = time.monotonic()
    fault = make_fault(incident.fault)
    noise = incident.noise
    run_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f"pipeline-sentinel:{seed}:{incident.id}"))
    lab.prepare()
    bundle = Bundle(bundle_root / incident.id)
    if bundle.root.exists():
        shutil.rmtree(bundle.root)
    diagnoses: list[Diagnosis] = []
    try:
        noise.apply(lab)
        commit = fault.inject(lab)
        job = run_job(lab, fault.active(lab), noise, run_id, bundle.root / EVIDENCE)
        truth = fault.ground_truth(lab.graph, commit)
        incident = incident.model_copy(update={"ground_truth": truth, "signature": job.signature})
        if keep(job):
            bundle.write_incident(incident)
            for cfg in live_configs:
                t0 = time.monotonic()
                d = cfg.diagnose(bundle.evidence, lab)
                diagnoses.append(d.model_copy(update={"seconds": round(time.monotonic() - t0, 3)}))
        else:
            shutil.rmtree(bundle.root, ignore_errors=True)
    finally:
        revert(lab, [fault.rebuild_select, *noise.rebuild_selects])
        dirty = lab.verify_clean()
    return LiveOutcome(incident, job.failed, dirty, round(time.monotonic() - start, 1), diagnoses)


# -- offline pass, composition, router --------------------------------------------------------


def run_offline(config: OfflineConfig, evidence: Iterable[Evidence]) -> list[Diagnosis]:
    out = []
    for ev in evidence:
        t0 = time.monotonic()
        d = config.diagnose(ev)
        out.append(d.model_copy(update={"seconds": round(time.monotonic() - t0, 3)}))
    return out


def system1_resolves(d: Diagnosis, tau: float) -> bool:
    """The router's rule: confident enough, and the class has a playbook."""
    return d.resolved and d.fault_class in PLAYBOOK and d.confidence >= tau


def compose(
    system1: dict[str, Diagnosis], system2: dict[str, Diagnosis], tau: float
) -> dict[str, Diagnosis]:
    """Full Sentinel at threshold τ, from recorded per-incident results (no new calls)."""
    out = {}
    for iid, d1 in system1.items():
        if system1_resolves(d1, tau):
            out[iid] = d1.model_copy(update={"config": "sentinel", "tier": "system1"})
            continue
        d2 = system2[iid]
        out[iid] = d2.model_copy(
            update={
                "config": "sentinel",
                "tier": "system2",
                "usd": d1.usd + d2.usd,
                "llm_calls": d1.llm_calls + d2.llm_calls,
                "tokens": d1.tokens + d2.tokens,
                "seconds": round(d1.seconds + d2.seconds, 3),
            }
        )
    return out


def system2_input(evidence: Evidence) -> dict[str, Any]:
    """What System 2 is given. It depends on the evidence only, never on System 1's verdict,
    which is what makes the composition exact."""
    return evidence.as_input()


class Router:
    """The production path: System 1 first, System 2 only below τ or without a playbook."""

    def __init__(self, system1: OfflineConfig, system2: OfflineConfig, tau: float) -> None:
        self.system1, self.system2, self.tau = system1, system2, tau

    def diagnose(self, evidence: Evidence) -> Diagnosis:
        d1 = self.system1.diagnose(evidence)
        if system1_resolves(d1, self.tau):
            return d1.model_copy(update={"config": "sentinel", "tier": "system1"})
        d2 = self.system2.diagnose(evidence)
        return compose({evidence.incident_id: d1}, {evidence.incident_id: d2}, self.tau)[
            evidence.incident_id
        ]


# -- the dummy configs (Phase 10 gate: the harness runs end to end) ---------------------------

_RELATION = re.compile(r'"[^"]+"\."(\w+)"\."(\w+)"')


def node_of(result: dict[str, Any]) -> str | None:
    """Graph node id for a dbt result: models directly, tests by the relation they read."""
    uid: str = result["unique_id"]
    kind, _project, *rest = uid.split(".")
    if kind == "model":
        return f"model.{rest[0]}"
    if kind == "source":
        return f"source.{rest[0]}.{rest[1]}"
    if kind == "test":
        m = _RELATION.search(result.get("compiled_code") or "")
        if m:
            schema, name = m.groups()
            return f"source.{name}" if schema == "raw" else f"model.{name}"
    return None


class FirstFailure:
    """Not a real config: names the first thing that failed, guesses `stale_source` only when
    freshness failed, and always proposes `notify`. It exists to exercise the harness."""

    name = "dummy"

    def diagnose(self, evidence: Evidence) -> Diagnosis:
        failures = evidence.failures()
        nodes = [n for f in failures if (n := node_of(f))]
        ranked = list(dict.fromkeys(nodes))[:3]
        stale = any(f["kind"] == "freshness" and f.get("status") == "error" for f in failures)
        return Diagnosis(
            incident_id=evidence.incident_id,
            config=self.name,
            tier="baseline",
            fault_class=FaultClass.STALE_SOURCE if stale else None,
            root_node=ranked[0] if ranked else None,
            ranked_nodes=ranked,
            actions=[Action.NOTIFY],
        )


class FirstFailureLive(FirstFailure):
    """The same, run in the live pass: it also counts the suspect relation's rows as
    `sentinel`, which shows the live window and governed access work."""

    name = "dummy-live"

    def diagnose(self, evidence: Evidence, lab: Lab) -> Diagnosis:  # type: ignore[override]
        d = super().diagnose(evidence)
        rel = lab.spec.access["sentinel"].relations.get(d.root_node or "")
        rows: Any = None
        if rel is not None:
            import psycopg
            from warehouse_graph.adapters.postgres import principal_conninfo

            try:
                with psycopg.connect(principal_conninfo(lab.spec.principal("sentinel"))) as conn:
                    row = conn.execute(
                        f'select count(*) from "{rel.schema}"."{rel.table}"'
                    ).fetchone()
                    rows = row[0] if row else None
            except psycopg.Error as e:
                rows = f"error: {str(e).splitlines()[0]}"
        return d.model_copy(update={"config": self.name, "extra": {"sentinel_rows": rows}})


OFFLINE_CONFIGS: dict[str, Callable[[], OfflineConfig]] = {"dummy": FirstFailure}
LIVE_CONFIGS: dict[str, Callable[[], LiveConfig]] = {"dummy-live": FirstFailureLive}
