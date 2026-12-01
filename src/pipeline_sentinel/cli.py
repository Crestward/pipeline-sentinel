"""pipeline-sentinel command line.

pipeline-sentinel lab reset | verify
pipeline-sentinel live --split dev [--configs dummy-live] [--limit N] [--replay]
pipeline-sentinel offline --split dev --config dummy
pipeline-sentinel incidents check | manifest
"""

from __future__ import annotations

import argparse
import collections
import datetime as dt
import json
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

from pipeline_sentinel.config import Env, load_env


def _graph(env: Env) -> Any:
    from warehouse_graph.graph import GraphArtifact

    return GraphArtifact.load(env.graph)


def _git_commit() -> str:
    try:
        out = subprocess.run(
            ["git", "rev-parse", "--short", "HEAD"], capture_output=True, text=True, check=True
        )
        dirty = subprocess.run(
            ["git", "status", "--porcelain", "--untracked-files=no"],
            capture_output=True,
            text=True,
            check=True,
        ).stdout.strip()
        return out.stdout.strip() + ("-dirty" if dirty else "")
    except (OSError, subprocess.CalledProcessError):
        return "unknown"


def _pin() -> str:
    import tomllib

    raw = tomllib.loads(Path("pyproject.toml").read_text("utf-8"))
    src = raw["tool"]["uv"]["sources"]["warehouse-graph"]
    return str(src.get("tag") or src.get("rev"))


def _run_dir(env: Env, *parts: str) -> Path:
    stamp = dt.datetime.now(dt.UTC).strftime("%Y%m%dT%H%M%SZ")
    d = env.results / "-".join([stamp, *parts])
    d.mkdir(parents=True, exist_ok=True)
    return d


def _append(path: Path, obj: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8", newline="\n") as f:
        f.write(json.dumps(obj, default=str) + "\n")


# -- lab --------------------------------------------------------------------------------------


def lab_cmd(action: str) -> int:
    from pipeline_sentinel.lab import Lab

    env = load_env()
    lab = Lab(env, _graph(env))
    if action == "reset":
        t0 = time.monotonic()
        fp = lab.reset()
        rels = sum(k.startswith("relation:") for k in fp)
        print(f"lab {env.database} rebuilt in {time.monotonic() - t0:.0f}s: {rels} relations")
        return 0
    problems = lab.verify_clean()
    for p in problems:
        print(p)
    print("clean" if not problems else f"{len(problems)} difference(s) from the clean state")
    return 1 if problems else 0


# -- live pass --------------------------------------------------------------------------------


def live(split: str, configs: list[str], limit: int | None, replay: bool) -> int:
    from pipeline_sentinel.harness import LIVE_CONFIGS, run_incident
    from pipeline_sentinel.incidents import (
        PER_CLASS,
        Incident,
        candidate_stream,
        load_split,
        split_file,
    )
    from pipeline_sentinel.lab import Lab

    env = load_env()
    graph = _graph(env)
    lab = Lab(env, graph)
    live_configs = [LIVE_CONFIGS[c]() for c in configs]
    run_dir = _run_dir(env, split, "live", *(configs or ["capture"]))
    (run_dir / "config.json").write_text(
        json.dumps(
            {
                "split": split,
                "configs": configs,
                "replay": replay,
                "git_commit": _git_commit(),
                "warehouse_graph": _pin(),
                "seed": env.seed,
            },
            indent=1,
        )
        + "\n",
        "utf-8",
        newline="\n",
    )
    problems = lab.verify_clean()
    if problems:
        print(f"lab is not clean ({len(problems)} differences): run `make reset-warehouse`")
        return 1

    accepted = load_split(env.incidents, split)
    rejected_path = env.incidents / "rejected.jsonl"
    rejected = [
        json.loads(line)
        for line in (
            rejected_path.read_text("utf-8").splitlines() if rejected_path.exists() else []
        )
    ]
    if replay:
        todo: list[Incident] = accepted
        bundle_root = run_dir / "bundles"
    else:
        done = {i.candidate for i in accepted} | {
            r["candidate"] for r in rejected if r["split"] == split
        }
        todo = [
            c for c in candidate_stream(_catalog(env, graph), env.seed, split) if c.id not in done
        ]
        bundle_root = env.bundles / split
    counts = collections.Counter(i.fault.fault_class for i in accepted)
    n_done = 0
    for cand in todo:
        if limit is not None and n_done >= limit:
            break
        if not replay and counts[cand.fault.fault_class] >= PER_CLASS[split]:
            continue
        if not replay and sum(counts.values()) >= PER_CLASS[split] * 6:
            break
        incident = (
            cand
            if replay
            else cand.model_copy(
                update={"id": f"{split}-{len(accepted) + 1:03d}", "candidate": cand.id}
            )
        )
        try:
            out = run_incident(lab, incident, bundle_root, live_configs, env.seed)
        except Exception as e:
            _append(
                run_dir / "live.jsonl", {"id": incident.id, "candidate": cand.id, "error": repr(e)}
            )
            print(f"{incident.id} ERROR {e!r}; rebuilding the lab")
            lab.reset()
            n_done += 1
            continue
        n_done += 1
        row: dict[str, Any] = {
            "id": incident.id,
            "candidate": cand.id,
            "class": cand.fault.fault_class.value,
            "failed": out.failed,
            "dirty": out.dirty,
            "seconds": out.seconds,
        }
        if replay:
            row["reproduced"] = out.incident.signature == cand.signature
        _append(run_dir / "live.jsonl", row)
        for d in out.diagnoses:
            _append(run_dir / f"{d.config}.jsonl", d.model_dump(mode="json"))
        status = "ok" if out.failed else "no failure: rejected"
        if replay:
            status = "reproduced" if row["reproduced"] else "DIFFERENT"
        print(
            f"{incident.id} {cand.fault.fault_class.value:<25} {status:<22} "
            f"{'clean' if not out.dirty else 'DIRTY ' + str(out.dirty[:2])} {out.seconds}s",
            flush=True,
        )
        if out.dirty:
            lab.reset()
        if replay:
            continue
        if out.failed:
            accepted.append(out.incident)
            counts[cand.fault.fault_class] += 1
            _append(split_file(env.incidents, split), json.loads(out.incident.model_dump_json()))
        else:
            _append(
                rejected_path,
                {
                    "split": split,
                    "candidate": cand.id,
                    "fault": json.loads(cand.fault.model_dump_json()),
                    "reason": "the job did not fail",
                },
            )
    print(
        f"{split}: {len(accepted)} accepted {dict(sorted((k.value, v) for k, v in counts.items()))}"
    )
    print(f"log: {run_dir / 'live.jsonl'}")
    return 0


def _catalog(env: Env, graph: Any) -> Any:
    from pipeline_sentinel.incidents import Catalog

    return Catalog(graph, env.dbt_project)


# -- offline pass -----------------------------------------------------------------------------


def offline(split: str, config: str) -> int:
    from pipeline_sentinel.bundle import bundles
    from pipeline_sentinel.harness import OFFLINE_CONFIGS, run_offline
    from pipeline_sentinel.score import score_one, summarise

    env = load_env()
    found = bundles(env.bundles, split)
    if not found:
        print(f"no bundles for {split}: run `pipeline-sentinel live --split {split}` first")
        return 1
    cfg = OFFLINE_CONFIGS[config]()
    run_dir = _run_dir(env, split, "offline", config)
    diagnoses = run_offline(cfg, (b.evidence for b in found))
    truths = {b.root.name: b.incident.ground_truth for b in found}
    rows = []
    for d in diagnoses:
        _append(run_dir / f"{config}.jsonl", d.model_dump(mode="json"))
        truth = truths[d.incident_id]
        assert truth is not None
        rows.append(score_one(d, truth))
    summary = summarise(rows)
    (run_dir / "config.json").write_text(
        json.dumps({"split": split, "config": config, "git_commit": _git_commit()}, indent=1)
        + "\n",
        "utf-8",
        newline="\n",
    )
    (run_dir / "summary.json").write_text(
        json.dumps(summary, indent=1) + "\n", "utf-8", newline="\n"
    )
    print(json.dumps({k: v for k, v in summary.items() if k != "by_class"}, indent=1))
    print(f"results: {run_dir}")
    return 0


# -- incident files ---------------------------------------------------------------------------


def incidents_cmd(action: str) -> int:
    from pipeline_sentinel.incidents import (
        PER_CLASS,
        SPLITS,
        assign_splits,
        candidate_stream,
        load_split,
        sha256,
        write_manifest,
    )

    env = load_env()
    if action == "manifest":
        m = write_manifest(env.incidents, env.seed, _pin())
        print(json.dumps(m, indent=1))
        return 0
    graph = _graph(env)
    catalog = _catalog(env, graph)
    errors: list[str] = []
    families = assign_splits(catalog, env.seed)
    seen: dict[str, str] = {}
    for split in SPLITS:
        accepted = load_split(env.incidents, split)
        stream = {c.id: c for c in candidate_stream(catalog, env.seed, split)}
        counts = collections.Counter(i.fault.fault_class.value for i in accepted)
        for i in accepted:
            c = stream.get(i.candidate or "")
            if c is None or c.fault != i.fault or c.noise != i.noise:
                errors.append(f"{i.id}: not reproduced by the seed's candidate stream")
            if i.ground_truth is None:
                errors.append(f"{i.id}: no ground truth")
            fam = catalog.family(i.fault.target)
            if families.get(fam) != split or seen.setdefault(fam, split) != split:
                errors.append(f"{i.id}: target family {fam} is not only in {split}")
        if split == "test" and not accepted:
            # Captured just before the test run (task 15.0, P2-D8); the stream above is still
            # regenerated, so the specs are fixed by the seed already.
            print("test: not captured yet (task 15.0); its candidate stream is fixed by the seed")
            continue
        bad = {k: v for k, v in counts.items() if v != PER_CLASS[split]}
        if len(accepted) != PER_CLASS[split] * 6 or bad:
            errors.append(f"{split}: {len(accepted)} incidents, per class {dict(counts)}")
        print(f"{split}: {len(accepted)} incidents, {dict(sorted(counts.items()))}")
    manifest_path = env.incidents / "MANIFEST.json"
    if manifest_path.exists():
        manifest = json.loads(manifest_path.read_text("utf-8"))
        for name, meta in manifest["files"].items():
            if sha256(env.incidents / name) != meta["sha256"]:
                errors.append(f"{name}: sha256 differs from MANIFEST.json")
    else:
        errors.append("no MANIFEST.json")
    for e in errors:
        print("ERROR", e)
    print("incident sets reproduce from the seed" if not errors else f"{len(errors)} error(s)")
    return 1 if errors else 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="pipeline-sentinel")
    sub = parser.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("lab", help="build or check the fault lab database")
    p.add_argument("action", choices=["reset", "verify"])
    p = sub.add_parser("live", help="live pass: inject, run the job, capture, revert")
    p.add_argument("--split", choices=["train", "dev", "test"], required=True)
    p.add_argument("--configs", nargs="*", default=[])
    p.add_argument("--limit", type=int)
    p.add_argument("--replay", action="store_true", help="rerun accepted incidents, compare")
    p = sub.add_parser("offline", help="offline pass over saved bundles")
    p.add_argument("--split", choices=["train", "dev", "test"], required=True)
    p.add_argument("--config", required=True)
    p = sub.add_parser("incidents", help="check or hash the committed incident sets")
    p.add_argument("action", choices=["check", "manifest"])
    args = parser.parse_args(argv)
    if args.cmd == "lab":
        return lab_cmd(args.action)
    if args.cmd == "live":
        return live(args.split, args.configs, args.limit, args.replay)
    if args.cmd == "offline":
        return offline(args.split, args.config)
    return incidents_cmd(args.action)


if __name__ == "__main__":
    sys.exit(main())
