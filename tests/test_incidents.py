"""Incident generation from the seed (needs a warehouse-graph checkout with the graph built)."""

from __future__ import annotations

import collections

import pytest
from warehouse_graph.graph import GraphArtifact

from pipeline_sentinel.config import Env
from pipeline_sentinel.faults import INFRA_ROOT, FaultClass, make_fault
from pipeline_sentinel.incidents import (
    BUILDERS,
    PER_CLASS,
    SPLITS,
    STREAM_FACTOR,
    Catalog,
    _typo,
    assign_splits,
    candidate_stream,
    code_mutations,
)

pytestmark = pytest.mark.checkout


@pytest.fixture(scope="module")
def env() -> Env:
    e = Env.load()
    if not e.graph.exists():
        pytest.skip(f"no graph at {e.graph}: build it in warehouse-graph (make graph)")
    return e


@pytest.fixture(scope="module")
def catalog(env: Env) -> Catalog:
    return Catalog(GraphArtifact.load(env.graph), env.dbt_project)


def test_the_stream_is_a_pure_function_of_the_seed(env: Env, catalog: Catalog) -> None:
    for split in SPLITS:
        a = candidate_stream(catalog, env.seed, split)
        b = candidate_stream(catalog, env.seed, split)
        assert a == b
        assert len(a) == PER_CLASS[split] * STREAM_FACTOR * len(FaultClass)
    assert candidate_stream(catalog, env.seed + 1, "dev") != candidate_stream(
        catalog, env.seed, "dev"
    )


def test_every_family_is_in_exactly_one_split(env: Env, catalog: Catalog) -> None:
    splits = assign_splits(catalog, env.seed)
    assert set(splits) == set(catalog.families)
    for split in SPLITS:
        for cand in candidate_stream(catalog, env.seed, split):
            assert splits[catalog.family(cand.fault.target)] == split
    # A source and its staging models are one family: they never straddle splits.
    for source, staging in catalog.staging_of.items():
        assert {catalog.family(m) for m in staging} <= {source}
    fresh = [s for s, n in catalog.sources.items() if n.freshness_error_hours]
    assert sorted(splits[s] for s in fresh) == sorted(SPLITS)


def test_every_split_can_produce_every_class(env: Env, catalog: Catalog) -> None:
    splits = assign_splits(catalog, env.seed)
    for split in SPLITS:
        fams = {f for f, s in splits.items() if s == split}
        for fc, build in BUILDERS.items():
            assert build(catalog, fams), f"no {fc} targets in {split}"


def test_ids_say_nothing_about_the_class(env: Env, catalog: Catalog) -> None:
    stream = candidate_stream(catalog, env.seed, "dev")
    first_round = [c.fault.fault_class for c in stream[: len(FaultClass)]]
    assert sorted(first_round) == sorted(FaultClass)  # classes interleaved, not in blocks
    assert all("cand" in c.id and c.fault.fault_class.value not in c.id for c in stream)


def test_noise_never_touches_the_faults_own_table_or_file(env: Env, catalog: Catalog) -> None:
    for split in SPLITS:
        for c in candidate_stream(catalog, env.seed, split):
            if c.noise.freshness_warn:
                assert c.noise.freshness_warn["table"] != c.fault.params.get("table")
            if c.noise.benign_commit:
                assert c.noise.benign_commit["path"] != c.fault.params.get("path")


def test_ground_truth_for_every_class(env: Env, catalog: Catalog) -> None:
    seen: collections.Counter[FaultClass] = collections.Counter()
    for c in candidate_stream(catalog, env.seed, "dev"):
        truth = make_fault(c.fault).ground_truth(catalog.graph)
        seen[truth.fault_class] += 1
        assert truth.correct_action in truth.allowed_actions
        if truth.fault_class == FaultClass.INFRA_TRANSIENT:
            assert truth.root_node == INFRA_ROOT and truth.impact_node == c.fault.target
        else:
            assert truth.root_node == c.fault.target in catalog.graph.nodes
        if truth.fault_class == FaultClass.SCHEMA_DRIFT:
            assert truth.root_column == c.fault.params["column"]
        # Every fault in this project reaches at least one model.
        assert truth.expected_blast_radius.models or truth.expected_blast_radius.exposures
    assert set(seen) == set(FaultClass)


def test_code_mutations_are_single_unique_edits(catalog: Catalog) -> None:
    kinds: collections.Counter[str] = collections.Counter()
    for model in catalog.models:
        text = catalog.sql(model)
        for m in code_mutations(catalog, model):
            kinds[m["mutation"]] += 1
            assert text.count(m["find"]) == 1 and m["find"] != m["replace"]
            assert "\n" not in m["find"]
    assert set(kinds) == {"typo_column", "missing_comma", "wrong_join_key"}
    assert _typo("order_id") == "orderid" and _typo("amount") == "amountt"
