"""The harness without a warehouse: composition = router, System 2's input, scoring."""

from __future__ import annotations

import json
import random
from pathlib import Path
from typing import Any

import pytest

from pipeline_sentinel.bundle import Evidence
from pipeline_sentinel.faults import ALLOWED, PLAYBOOK, Action, BlastRadius, FaultClass, GroundTruth
from pipeline_sentinel.harness import (
    Diagnosis,
    FirstFailure,
    Router,
    compose,
    node_of,
    signature,
    system1_resolves,
    system2_input,
)
from pipeline_sentinel.score import macro_f1, score_one, summarise


def _evidence(tmp_path: Path, iid: str, failures: list[dict[str, Any]] | None = None) -> Evidence:
    root = tmp_path / iid / "evidence"
    root.mkdir(parents=True)
    (root / "dbt_build.log").write_text(f"build log of {iid}\n", "utf-8")
    (root / "run_results.json").write_text(json.dumps({"results": failures or []}), "utf-8")
    return Evidence(iid, root)


class FakeSystem1:
    """Deterministic: confidence and class drawn from the incident id."""

    name = "s1"

    def diagnose(self, evidence: Evidence) -> Diagnosis:
        rng = random.Random(evidence.incident_id)
        return Diagnosis(
            incident_id=evidence.incident_id,
            config=self.name,
            fault_class=rng.choice([*FaultClass, None]),
            root_node=f"model.m{rng.randrange(5)}",
            confidence=rng.random(),
            seconds=0.01,
        )


class RecordingSystem2:
    name = "s2"

    def __init__(self) -> None:
        self.inputs: dict[str, dict[str, Any]] = {}

    def diagnose(self, evidence: Evidence) -> Diagnosis:
        self.inputs[evidence.incident_id] = system2_input(evidence)
        rng = random.Random("s2" + evidence.incident_id)
        return Diagnosis(
            incident_id=evidence.incident_id,
            config=self.name,
            tier="system2",
            fault_class=rng.choice(list(FaultClass)),
            root_node=f"model.m{rng.randrange(5)}",
            confidence=rng.random(),
            usd=0.02,
            llm_calls=3,
            seconds=4.0,
        )


@pytest.mark.parametrize("tau", [0.0, 0.3, 0.6, 0.9, 1.01])
def test_composition_gives_exactly_what_the_router_gives(tmp_path: Path, tau: float) -> None:
    evidence = [_evidence(tmp_path / str(tau), f"dev-{i:03d}") for i in range(40)]
    s1, s2 = FakeSystem1(), RecordingSystem2()
    recorded1 = {e.incident_id: s1.diagnose(e) for e in evidence}
    recorded2 = {e.incident_id: s2.diagnose(e) for e in evidence}
    composed = compose(recorded1, recorded2, tau)
    router = Router(s1, RecordingSystem2(), tau)
    for e in evidence:
        assert router.diagnose(e) == composed[e.incident_id]


def test_system2_input_is_identical_direct_or_via_the_router(tmp_path: Path) -> None:
    evidence = [_evidence(tmp_path, f"dev-{i:03d}") for i in range(30)]
    direct, routed = RecordingSystem2(), RecordingSystem2()
    for e in evidence:
        direct.diagnose(e)
        Router(FakeSystem1(), routed, tau=1.01).diagnose(e)  # τ > 1: always escalates
    assert routed.inputs == direct.inputs
    assert len(routed.inputs) == 30
    # It is built from the evidence only: System 1's verdict is not in it.
    assert all("s1" not in json.dumps(v) for v in routed.inputs.values())


def test_costs_count_only_escalated_incidents(tmp_path: Path) -> None:
    e = _evidence(tmp_path, "dev-001")
    d1 = Diagnosis(incident_id="dev-001", config="s1", fault_class=FaultClass.STALE_SOURCE)
    d2 = RecordingSystem2().diagnose(e)
    kept = compose({"dev-001": d1.model_copy(update={"confidence": 0.95})}, {"dev-001": d2}, 0.9)
    assert kept["dev-001"].tier == "system1" and kept["dev-001"].usd == 0
    escalated = compose(
        {"dev-001": d1.model_copy(update={"confidence": 0.5})}, {"dev-001": d2}, 0.9
    )
    assert escalated["dev-001"].tier == "system2" and escalated["dev-001"].usd == 0.02


def test_no_playbook_means_escalate() -> None:
    d = Diagnosis(incident_id="x", config="s1", fault_class=None, confidence=1.0)
    assert not system1_resolves(d, 0.0)
    assert not system1_resolves(d.model_copy(update={"resolved": False}), 0.0)


def test_node_of_maps_dbt_results_to_graph_ids() -> None:
    assert node_of({"unique_id": "model.kiwi_retail.fct_orders"}) == "model.fct_orders"
    assert node_of({"unique_id": "source.kiwi_retail.shop.orders"}) == "source.shop.orders"
    test = {
        "unique_id": "test.kiwi_retail.unique_stg_shop__orders_order_id.abc",
        "compiled_code": 'select order_id from "sentinel_lab"."staging"."stg_shop__orders"',
    }
    assert node_of(test) == "model.stg_shop__orders"


def test_signature_lists_only_what_did_not_pass() -> None:
    rr = {
        "results": [
            {"unique_id": "model.kiwi_retail.a", "status": "success"},
            {"unique_id": "test.kiwi_retail.t", "status": "pass"},
            {"unique_id": "exposure.kiwi_retail.e", "status": "no-op"},
            {"unique_id": "model.kiwi_retail.b", "status": "error"},
            {"unique_id": "model.kiwi_retail.c", "status": "skipped"},
        ]
    }
    sources = {"results": [{"unique_id": "source.kiwi_retail.shop.orders", "status": "error"}]}
    assert signature(rr, sources) == [
        ("model.kiwi_retail.b", "error"),
        ("model.kiwi_retail.c", "skipped"),
        ("source.kiwi_retail.shop.orders", "error"),
    ]


def test_dummy_config_names_the_first_failure(tmp_path: Path) -> None:
    failures: list[dict[str, Any]] = [
        {
            "unique_id": "model.kiwi_retail.fct_orders",
            "status": "skipped",
            "timing": [],
        },
        {
            "unique_id": "model.kiwi_retail.stg_shop__orders",
            "status": "error",
            "timing": [{"completed_at": "2026-12-01T09:00:01Z"}],
        },
    ]
    d = FirstFailure().diagnose(_evidence(tmp_path, "dev-001", failures))
    assert d.root_node == "model.stg_shop__orders"
    assert d.ranked_nodes == ["model.stg_shop__orders", "model.fct_orders"]


# -- the action catalogue and scoring ----------------------------------------------------------


def test_playbook_actions_are_allowed_and_retry_is_only_for_infra() -> None:
    for fc in FaultClass:
        assert PLAYBOOK[fc] in ALLOWED[fc]
        assert (Action.RETRY in ALLOWED[fc]) == (fc == FaultClass.INFRA_TRANSIENT)
        assert set(ALLOWED[fc]) <= set(Action)


def _truth(fc: FaultClass = FaultClass.SCHEMA_DRIFT) -> GroundTruth:
    return GroundTruth(
        fault_class=fc,
        root_node="source.shop.payments",
        root_column="amount",
        impact_node="source.shop.payments",
        expected_blast_radius=BlastRadius(
            root="source.shop.payments",
            models=["model.a", "model.b"],
            exposures=["exposure.x"],
            metrics=[],
            max_criticality="high",
        ),
        correct_action=PLAYBOOK[fc],
        allowed_actions=list(ALLOWED[fc]),
    )


def test_scoring() -> None:
    good = Diagnosis(
        incident_id="i",
        config="c",
        fault_class=FaultClass.SCHEMA_DRIFT,
        root_node="source.shop.payments",
        root_column="amount",
        blast_radius=["model.a", "exposure.x", "model.z"],
        actions=[Action.PAUSE_DOWNSTREAM, Action.NOTIFY],
    )
    s = score_one(good, _truth())
    assert s["class_correct"] and s["root_exact"] and s["root_top3"] and s["column_correct"]
    assert s["action_correct"] and s["unsafe_actions"] == []
    assert s["blast_precision"] == pytest.approx(2 / 3) and s["blast_recall"] == pytest.approx(
        2 / 3
    )

    retry = good.model_copy(update={"actions": [Action.RETRY]})
    assert score_one(retry, _truth())["unsafe_actions"] == ["retry"]

    # "Needs a human" is wrong on every accuracy metric, whatever else it says.
    unresolved = score_one(good.model_copy(update={"resolved": False}), _truth())
    assert not unresolved["class_correct"] and not unresolved["root_exact"]

    ranked = good.model_copy(
        update={"root_node": "model.a", "ranked_nodes": ["model.a", "source.shop.payments"]}
    )
    r = score_one(ranked, _truth())
    assert not r["root_exact"] and r["root_top3"]


def test_macro_f1_and_summary() -> None:
    rows: list[dict[str, Any]] = [
        {"pred_class": "schema_drift", "true_class": "schema_drift"},
        {"pred_class": "schema_drift", "true_class": "stale_source"},
        {"pred_class": None, "true_class": "stale_source"},
    ]
    # schema_drift: tp 1, fp 1 -> 2/3; stale_source: tp 0 -> 0
    assert macro_f1(rows) == pytest.approx((2 / 3 + 0) / 2)
    d = Diagnosis(incident_id="i", config="c", fault_class=FaultClass.SCHEMA_DRIFT, seconds=1.0)
    summary = summarise([score_one(d, _truth())])
    assert summary["n"] == 1 and summary["class_accuracy"] == 1.0
