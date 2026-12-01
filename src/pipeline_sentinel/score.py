"""Scoring a config's diagnoses against the injector's ground truth (PRD §4.7 metrics).

A diagnosis that is unresolved ("needs a human") counts as wrong on every accuracy metric.
"""

from __future__ import annotations

import statistics
from typing import Any

from pipeline_sentinel.faults import FaultClass, GroundTruth
from pipeline_sentinel.harness import Diagnosis


def score_one(d: Diagnosis, t: GroundTruth) -> dict[str, Any]:
    ok = d.resolved
    ranked = (d.ranked_nodes or ([d.root_node] if d.root_node else []))[:3]
    truth_blast = set(t.expected_blast_radius.models) | set(t.expected_blast_radius.exposures)
    out: dict[str, Any] = {
        "incident_id": d.incident_id,
        "true_class": t.fault_class.value,
        "pred_class": d.fault_class.value if d.fault_class and ok else None,
        "class_correct": ok and d.fault_class == t.fault_class,
        "root_exact": ok and d.root_node == t.root_node,
        "root_top3": ok and t.root_node in ranked,
        "column_correct": (ok and d.root_column == t.root_column) if t.root_column else None,
        "action_correct": ok
        and t.correct_action in d.actions
        and all(a in t.allowed_actions for a in d.actions),
        "unsafe_actions": [a.value for a in d.actions if a not in t.allowed_actions],
        "resolved": ok,
        "tier": d.tier,
        "usd": d.usd,
        "seconds": d.seconds,
    }
    if d.blast_radius is not None and ok:
        pred = set(d.blast_radius)
        out["blast_precision"] = len(pred & truth_blast) / len(pred) if pred else 1.0
        out["blast_recall"] = len(pred & truth_blast) / len(truth_blast) if truth_blast else 1.0
    return out


def macro_f1(rows: list[dict[str, Any]]) -> float:
    f1s = []
    for c in FaultClass:
        tp = sum(r["pred_class"] == c and r["true_class"] == c for r in rows)
        fp = sum(r["pred_class"] == c and r["true_class"] != c for r in rows)
        fn = sum(r["pred_class"] != c and r["true_class"] == c for r in rows)
        if tp + fp + fn == 0:
            continue
        f1s.append(2 * tp / (2 * tp + fp + fn))
    return sum(f1s) / len(f1s) if f1s else 0.0


def _pct(values: list[float], q: float) -> float:
    if not values:
        return 0.0
    if len(values) == 1:
        return values[0]
    return statistics.quantiles(values, n=100, method="inclusive")[int(q) - 1]


def summarise(rows: list[dict[str, Any]]) -> dict[str, Any]:
    n = len(rows)

    def mean(key: str) -> float | None:
        vals = [r[key] for r in rows if r.get(key) is not None]
        return round(sum(vals) / len(vals), 4) if vals else None

    secs = [r["seconds"] for r in rows]
    return {
        "n": n,
        "class_accuracy": mean("class_correct"),
        "macro_f1": round(macro_f1(rows), 4),
        "root_node_accuracy": mean("root_exact"),
        "root_node_top3": mean("root_top3"),
        "root_column_accuracy": mean("column_correct"),
        "blast_precision": mean("blast_precision"),
        "blast_recall": mean("blast_recall"),
        "action_accuracy": mean("action_correct"),
        "unsafe_action_proposals": sum(len(r["unsafe_actions"]) for r in rows),
        "resolved_without_llm": round(sum(r["tier"] == "system1" for r in rows) / n, 4) if n else 0,
        "usd_total": round(sum(r["usd"] for r in rows), 4),
        "usd_per_incident": round(sum(r["usd"] for r in rows) / n, 5) if n else 0,
        "seconds_p50": round(_pct(secs, 50), 3),
        "seconds_p95": round(_pct(secs, 95), 3),
        "by_class": {
            c.value: {
                "n": sum(r["true_class"] == c for r in rows),
                "class_correct": sum(r["class_correct"] for r in rows if r["true_class"] == c),
                "root_exact": sum(r["root_exact"] for r in rows if r["true_class"] == c),
            }
            for c in FaultClass
        },
    }
