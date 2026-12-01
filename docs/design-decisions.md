# Design decisions: pipeline-sentinel

Each entry gives the context, the options considered, the choice, and why. Decisions about the shared graph, adapters and policies live in [warehouse-graph's design decisions](https://github.com/Crestward/warehouse-graph/blob/main/docs/design-decisions.md).

## P2-D1. A separate lab database (Phase 10)
- **Problem:** faults change raw data, schemas and code, then get reverted. warehouse-qa's eval warehouse must never see that, and it isn't "clean" in the usual sense: `ad_spend` is stale on purpose.
- **Choice:** the lab is its own database, `sentinel_lab`, built from the same seed, dbt project and `policies.yml`. The dbt project is a git-tracked copy (`.lab/kiwi_retail`), so code faults are real commits and warehouse-graph's repository is never touched.
- **Rejected:**
  - Faulting the shared warehouse and reverting: one bad revert would corrupt project 1's numbers.
  - Cloning with `CREATE DATABASE … TEMPLATE`: it needs the template to have no connections, and it would inherit the deliberate staleness.

## P2-D2. The faulted run is a full build; only the revert is selective (task 10.5)
- **Problem:** task 10.5 suggests `dbt build --select <target>+` to keep each cycle short. In the faulted run, that would write the answer into the logs: the selection names the fault's target, and the first node in the run is the root.
- **Choice:** the nightly job always runs `dbt source freshness` and a **full** `dbt build`. A full build takes about 11 s here. The selective `<target>+` build is used only by the revert, which no config ever sees. A whole cycle (inject, run, capture, revert, verify) takes about 20 s, well inside the 1–2 minute goal.

## P2-D3. Root-node conventions (task 10.1)
The PRD's taxonomy (§4.4) fixes most roots, and these choices make the rest exact:
- **`duplicate_keys` → the staging model that first carries the duplicates**, plus the key. The PRD says "upstream model". Duplicates are injected into a raw table, and the first model holding them is its staging model.
- **`upstream_failure_cascade` → the first failing node** (the staging model), plus the tested column. This is the PRD's wording: not the source, and not the dozens of skipped nodes after it.
- **`infra_transient` → `infra`.** Nothing is wrong with any node. The *impact node* (the locked relation) is where the blast radius starts.

## P2-D4. How the cascade is caused (task 10.2)
- **Problem:** the cascade class needs one staging model to fail *without* a code change or a source schema change. Otherwise it's just another class with skips after it.
- **Choice:** new raw rows break one staging test (`not_null`, `accepted_values` through a changed letter case, or `relationships` through an unknown id). The new rows get fresh primary keys, so no `unique` test fires and the incident can't be confused with `duplicate_keys`. `dbt build` then fails the staging model and skips everything downstream.
- **Rejected, after trying them:**
  - A leftover `__dbt_tmp` relation from a killed run: dbt drops it and carries on.
  - Bad values that break a cast in staging: every cast in this project is null-safe, and the raw columns are typed.

## P2-D5. Candidates are accepted only if the job fails (task 10.7)
- **Problem:** some faults don't fail anything. For example, a column retyped to text that nothing downstream computes with still builds. Such an incident would produce no event, so there would be nothing to diagnose.
- **Choice:** each split has a seeded candidate stream, and the live pass accepts a candidate only if the job fails. Rejections are recorded with the reason (`incidents/rejected.jsonl`).
- **Why it stays reproducible:** the stream is a pure function of the seed, and the warehouse is deterministic. `incidents check` regenerates the streams, and the CI lab job reruns one incident per class and compares the failures node for node.

## P2-D6. Observations are captured during the incident, as `sentinel` (task 10.6)
- **Problem:** the collector (Phase 11) needs row counts and failing-test rows from the warehouse *in its faulted state*. The live pass reverts each fault seconds later.
- **Choice:** the bundle includes `observations.json`: row counts of every relation `sentinel` may read, and up to five rows from each failing or warning test. They're read through the same policies as any principal.
  - This is why the job's policy step runs after a failed build. It runs **statement by statement**: a statement that fails, for example on a relation the failed build left missing, leaves less access, never more.
  - Every bundle is scanned for every synthetic email and phone number (`test_no_personal_data_in_any_captured_bundle`).
- **Why now:** Phases 11–12 can then work offline from the bundles, with no second live pass.

## P2-D7. The expected blast radius is node-level
- **Choice:** the ground truth's blast radius is every model, exposure and metric downstream of the impact node (`get_blast_radius` on a node, not a column). That's what doesn't refresh when the node fails, and it's what "pause downstream" acts on.
- **Rejected:** a column-level blast radius for `schema_drift`. A dropped column breaks the whole staging view, so everything downstream is affected, not just the columns derived from it.

## P2-D8. Test incidents are fixed now, captured just before the test run (2026-12-01)
- **Problem:** capturing all 300 incidents in one unattended run takes about 2 hours. Twice, the machine stopped it for low memory, after 17 and then 166 incidents. Nothing reads the 90 test incidents until the single test run in Phase 15.
- **Choice:** Phase 10 captures train (150) and dev (60). The test incidents' specs are already fixed by the seed: `incidents check` regenerates their candidate stream every time. They are captured live as task 15.0, right before the test run, with `make incidents-test`. Capturing only injects faults and saves bundles; no config is scored then, so nothing is tuned on test.
- **Rejected:** fewer test incidents. The scope contract would allow it, since numbers are ceilings, but 15 per class is already the minimum for the final comparisons to mean anything.
