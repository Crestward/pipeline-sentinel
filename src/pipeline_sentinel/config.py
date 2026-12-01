"""Paths to the shared pieces in warehouse-graph (graph, policies, dbt project) and the lab's
settings, from `pipeline-sentinel.toml`."""

from __future__ import annotations

import os
import tomllib
from dataclasses import dataclass
from pathlib import Path

CONFIG_FILE = Path("pipeline-sentinel.toml")


@dataclass(frozen=True)
class Env:
    graph_dir: Path
    graph: Path
    policies: Path
    dbt_project: Path
    ledger: Path
    database: str
    workspace: Path
    bundles: Path
    results: Path
    incidents: Path
    seed: int

    @classmethod
    def load(cls, path: Path = CONFIG_FILE) -> Env:
        raw = tomllib.loads(path.read_text(encoding="utf-8"))
        wg, lab = raw["warehouse_graph"], raw["lab"]
        base = Path(os.environ.get("WAREHOUSE_GRAPH_DIR", path.parent / wg["dir"]))
        here = path.parent
        return cls(
            graph_dir=base,
            graph=base / wg["graph"],
            policies=base / wg["policies"],
            dbt_project=base / wg["dbt_project"],
            ledger=base / wg["ledger"],
            database=os.environ.get("SENTINEL_LAB_DB", lab["database"]),
            workspace=here / lab["workspace"],
            bundles=here / lab["bundles"],
            results=here / lab["results"],
            incidents=here / lab["incidents"],
            seed=int(lab["seed"]),
        )


def load_env(path: Path = CONFIG_FILE) -> Env:
    """The config, plus warehouse-graph's `.env` (database settings, API key) if it exists."""
    from warehouse_graph.cli import load_dotenv

    env = Env.load(path)
    load_dotenv(env.graph_dir / ".env")
    return env
