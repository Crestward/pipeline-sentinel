"""Incident bundles: what the live pass saves for each incident, so every offline config (and
any later re-scoring) reads exactly what was captured, never a re-run.

    bundles/<split>/<incident id>/
        incident.json            spec, noise, ground truth  (never shown to a config)
        evidence/
            run.json             run id, times, step return codes, policy-step failures
            orchestrator.log     the job's own log, with unrelated chatter mixed in
            dbt_freshness.log    console output of `dbt source freshness`
            dbt_build.log        console output of `dbt build`
            dbt.log.gz           dbt's debug log for both commands (every SQL statement)
            run_results.json     dbt artifacts
            sources.json
            git_diff.patch       the dbt project's changes since the last good run
            git_log.txt          and the commits
            observations.json    row counts and failing-test samples, read as `sentinel`

Configs get an `Evidence`, which can only read `evidence/`.
"""

from __future__ import annotations

import gzip
import json
from dataclasses import dataclass
from functools import cached_property
from pathlib import Path
from typing import Any

from pipeline_sentinel.incidents import Incident

EVIDENCE = "evidence"
TEXT_FILES = (
    "orchestrator.log",
    "dbt_freshness.log",
    "dbt_build.log",
    "git_diff.patch",
    "git_log.txt",
)
JSON_FILES = ("run.json", "run_results.json", "sources.json", "observations.json")


@dataclass(frozen=True)
class Evidence:
    """Read-only view of one incident's captured evidence (no ground truth)."""

    incident_id: str
    root: Path

    def text(self, name: str) -> str:
        path = self.root / name
        if name.endswith(".gz"):
            return gzip.decompress(path.read_bytes()).decode("utf-8") if path.exists() else ""
        return path.read_text(encoding="utf-8") if path.exists() else ""

    def json(self, name: str) -> Any:
        path = self.root / name
        return json.loads(path.read_text(encoding="utf-8")) if path.exists() else None

    @cached_property
    def run(self) -> dict[str, Any]:
        run: dict[str, Any] = self.json("run.json") or {}
        return run

    @cached_property
    def run_results(self) -> dict[str, Any]:
        rr: dict[str, Any] = self.json("run_results.json") or {"results": []}
        return rr

    @cached_property
    def sources(self) -> dict[str, Any]:
        s: dict[str, Any] = self.json("sources.json") or {"results": []}
        return s

    @cached_property
    def observations(self) -> dict[str, Any]:
        o: dict[str, Any] = self.json("observations.json") or {}
        return o

    def failures(self) -> list[dict[str, Any]]:
        """Build results and freshness checks that did not pass, in the order they finished."""
        out = [
            {**r, "kind": "freshness"}
            for r in self.sources["results"]
            if r.get("status") not in ("pass", "warn")
        ]
        built = [
            r for r in self.run_results["results"] if r["status"] in ("error", "fail", "skipped")
        ]
        built.sort(key=lambda r: _finished(r))
        out.extend({**r, "kind": "build"} for r in built)
        return out

    def as_input(self) -> dict[str, Any]:
        """Everything captured, as one deterministic structure (what an LLM config is given;
        Phase 11 replaces the raw logs with the compressed digest)."""
        return {
            "incident_id": self.incident_id,
            **{name: self.text(name) for name in TEXT_FILES},
            "dbt_debug_log": self.text("dbt.log.gz"),
            **{name: self.json(name) for name in JSON_FILES},
        }


def _finished(r: dict[str, Any]) -> str:
    times = [t.get("completed_at") or "" for t in r.get("timing", [])]
    return max(times, default="") or "9999"


@dataclass(frozen=True)
class Bundle:
    root: Path

    @property
    def incident(self) -> Incident:
        return Incident.model_validate_json((self.root / "incident.json").read_text("utf-8"))

    @property
    def evidence(self) -> Evidence:
        return Evidence(self.root.name, self.root / EVIDENCE)

    def write_incident(self, incident: Incident) -> None:
        self.root.mkdir(parents=True, exist_ok=True)
        (self.root / "incident.json").write_text(incident.model_dump_json(indent=1), "utf-8")


def bundles(directory: Path, split: str) -> list[Bundle]:
    base = directory / split
    if not base.exists():
        return []
    return [Bundle(p) for p in sorted(base.iterdir()) if (p / "incident.json").exists()]
