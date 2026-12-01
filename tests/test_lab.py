"""The live lab (task 10.8): every fault class reproduces from its spec and reverts to a provably
clean warehouse, and the clean check itself can fail. Needs local Postgres and a built lab
(`make reset-warehouse`); in CI, the `lab` job builds both."""

from __future__ import annotations

import datetime as dt
import re
from pathlib import Path

import psycopg
import pytest
from warehouse_graph.demo.datagen import DEFAULT_SEED, generate

from pipeline_sentinel.bundle import TEXT_FILES, bundles
from pipeline_sentinel.config import Env, load_env
from pipeline_sentinel.faults import FaultClass
from pipeline_sentinel.harness import run_incident
from pipeline_sentinel.incidents import Incident, load_split
from pipeline_sentinel.lab import Lab
from pipeline_sentinel.workspace import Commit

pytestmark = pytest.mark.lab


@pytest.fixture(scope="module")
def env() -> Env:
    return load_env()


@pytest.fixture(scope="module")
def lab(env: Env) -> Lab:
    if not env.graph.exists():
        pytest.skip("no graph: build it in warehouse-graph")
    lab = Lab(env)
    try:
        problems = lab.verify_clean()
    except (psycopg.Error, RuntimeError) as e:
        pytest.skip(f"no lab ({e}); run `make reset-warehouse`")
    if problems:
        pytest.fail(f"lab is not clean before the tests: {problems[:3]}")
    return lab


def _first_of_each_class() -> list[Incident]:
    found: dict[FaultClass, Incident] = {}
    for i in load_split(Env.load().incidents, "dev"):
        found.setdefault(i.fault.fault_class, i)
    return [found[fc] for fc in FaultClass if fc in found]


@pytest.mark.parametrize("incident", _first_of_each_class(), ids=lambda i: i.fault.fault_class)
def test_each_class_reproduces_and_reverts_cleanly(
    lab: Lab, env: Env, incident: Incident, tmp_path: Path
) -> None:
    out = run_incident(lab, incident, tmp_path, seed=env.seed)
    assert out.failed
    assert out.incident.signature == incident.signature  # same failure, node for node
    assert out.incident.ground_truth == incident.ground_truth
    assert out.dirty == []


def test_all_six_classes_are_covered() -> None:
    assert len(_first_of_each_class()) == len(FaultClass)


def test_the_clean_check_catches_every_kind_of_leftover(lab: Lab) -> None:
    """Positive control: break the clean state on purpose, one way at a time."""
    with lab.connect() as conn:
        conn.execute("insert into raw.stores select * from raw.stores limit 1")
        assert any(p.startswith("rows:raw.stores") for p in lab.verify_clean())
        conn.execute("delete from raw.stores where ctid = (select max(ctid) from raw.stores)")
        assert lab.verify_clean() == []

        conn.execute("grant select on raw.stores to marketing")
        assert any(p.startswith("grants") for p in lab.verify_clean())
        conn.execute("revoke select on raw.stores from marketing")
        assert lab.verify_clean() == []

        conn.execute("create or replace view staging.stg_shop__stores_tmp as select 1 as x")
        assert any("stg_shop__stores_tmp" in p for p in lab.verify_clean())
        conn.execute("drop view staging.stg_shop__stores_tmp")

    lab.set_loaded_at("stores", lab.loaded_at - dt.timedelta(hours=30))
    assert any(p.startswith("loaded_at:raw.stores") for p in lab.verify_clean())
    lab.set_loaded_at("stores", lab.loaded_at)

    (lab.workspace.root / "models" / "note.sql").write_text("select 1", "utf-8")
    lab.workspace.commit(
        ["models/note.sql"], Commit("wip", "A <a@kiwiretail.example>", "2026-11-30T22:00:00Z")
    )
    assert "workspace: clean -> changed" in lab.verify_clean()
    lab.workspace.reset()
    assert lab.verify_clean() == []


_EMAIL = re.compile(r"[\w.+-]+@[\w-]+(?:\.[\w-]+)+")
_PHONE = re.compile(r"\+\d{2}[\d ]{6,16}\d")


def _pii_values() -> set[str]:
    values: set[str] = set()
    for table in generate(DEFAULT_SEED):
        cols = table.column_names
        for name in ("email", "work_email", "phone"):
            if name in cols:
                i = cols.index(name)
                values |= {str(r[i]) for r in table.rows if r[i]}
    return values


def test_no_personal_data_in_any_captured_bundle(env: Env) -> None:
    """Observations are read as `sentinel`, which may not see PII; nothing else in a bundle
    reads data. Scan every evidence file of every bundle for every synthetic email and phone."""
    found = [b for split in ("train", "dev", "test") for b in bundles(env.bundles, split)]
    if not found:
        pytest.skip("no bundles captured here")
    pii = _pii_values()
    assert len(pii) > 1000
    leaks = []
    for b in found:
        ev = b.evidence
        texts = [ev.text(n) for n in (*TEXT_FILES, "dbt.log.gz")]
        texts += [
            (ev.root / n).read_text("utf-8")
            for n in ("observations.json", "run_results.json")
            if (ev.root / n).exists()
        ]
        blob = "\n".join(texts)
        candidates = set(_EMAIL.findall(blob)) | {m.strip() for m in _PHONE.findall(blob)}
        leaks += [(b.root.name, v) for v in sorted(candidates & pii)]
    assert leaks == []
