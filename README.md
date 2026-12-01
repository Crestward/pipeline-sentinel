# pipeline-sentinel

An event-triggered incident agent for data pipelines. It compresses logs, triages most failures with a cheap deterministic tier (System 1), and escalates only hard ones to an LLM agent (System 2) that uses lineage and blast-radius tools. It then proposes gated, audited remediation.

It's one of a pair of linked portfolio projects that share [`warehouse-graph`](https://github.com/Crestward/warehouse-graph), a lineage and metadata graph served over MCP. The sibling project is [`warehouse-qa`](https://github.com/Crestward/warehouse-qa).

> **Status: Phase 10 (the benchmark, built before the agent).** The fault injector and the two-pass eval harness exist. The agent comes in Phases 11–14.

## What exists so far
- **A fault lab:** a separate Postgres database built from the demo warehouse's seed, dbt project and policies. After every incident, it's checked against a fingerprint of its clean state: every row, view, grant and policy.
- **A fault injector** for six classes: schema drift, stale source, duplicate keys, bad code change, upstream failure cascade, and infra transient. Every incident records its ground truth: root node and column, blast radius from the graph, and the correct action.
- **300 incidents from one seed:** 150 for training, 60 for dev, 90 for test. Train and dev are captured; test is captured just before the final test run. They're split by fault target, so nothing learnt about a node in training reappears in eval. Each comes with realistic noise: flaky checks, unrelated freshness warnings, harmless commits, and log chatter.
- **A two-pass harness:**
  - A live pass injects a fault, runs the nightly job (freshness, full build, policies), captures the bundle, runs the live configs, then reverts and verifies.
  - An offline pass reads the bundles.
  - Full Sentinel is composed from recorded results; a test shows that's exactly what the router gives.

The details are in [docs/injector.md](docs/injector.md), and the decisions behind them in [docs/design-decisions.md](docs/design-decisions.md).

## Quick start
```bash
uv sync
make check                      # lint, types, unit tests
```
To work with the lab, first build the graph next door with `cd ../warehouse-graph && make graph`. That needs Docker for Postgres.
```bash
make reset-warehouse            # build the fault lab (~30 s)
make incidents-check            # the committed incident sets reproduce from the seed
make incidents                  # capture train + dev live (~70 min, no LLM calls)
make dev-dummy                  # the dummy config over the dev bundles, scored
```

## Licence
MIT. See [LICENSE](LICENSE).
