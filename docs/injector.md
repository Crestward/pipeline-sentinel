# The fault injector and the eval harness (Phase 10)

Project 2's benchmark, built before the agent: 300 incidents with known root causes, injected into a real warehouse, each captured as a bundle and then reverted.

## 1. The lab

The lab is its own Postgres database (`sentinel_lab`). It's built by `make reset-warehouse` from the same seed, the same dbt project and the same `policies.yml` as the demo warehouse:

- **It isn't warehouse-qa's eval warehouse.** That one keeps `ad_spend` stale on purpose, and nothing here may change it.
- **The dbt project is a copy** in `.lab/kiwi_retail`, kept in git. A code fault is a real commit there, so the collector can read `git diff` since the last good run. warehouse-graph's own project is never touched.
- **The copy adds three warn-level checks** (`src/pipeline_sentinel/overlay/`). They stand for known-flaky checks: noise makes them fire.

### The nightly job

The job runs these steps, in order, every time:

1. `dbt source freshness`
2. **A full** `dbt build`
3. The policy step

It never builds a selection: the selection would point at the fault (design decision P2-D2). A full build takes about 11 s.

The policy step reapplies `policies.yml`, because dbt replaces tables and their grants with them. After a failed build some relations may be missing, so each statement runs on its own savepoint. A failed grant leaves *less* access, never more.

### Clean, provably

`reset()` records a fingerprint, and `verify_clean()` compares the current state against it. The fingerprint covers:
- every relation and its owner
- every column and type
- every table's row count and a content hash (ignoring `_loaded_at`)
- every view definition
- every table, column and schema grant
- every row-level policy and policy function
- the git state of the workspace

It also checks that every raw row carries the last load time. The check runs after every incident.

A test breaks the clean state on purpose, one way at a time, to show that the check can fail: an extra row, an extra grant, a stray view, a back-dated table and a stray commit (`tests/test_lab.py`).

## 2. The six fault classes (`faults.py`)

| Class | Injection | Root (ground truth) | Playbook action |
|---|---|---|---|
| `schema_drift` | The loader replaces `raw.<t>` with a column renamed, dropped, or retyped to text | the source + column | pause downstream |
| `stale_source` | `_loaded_at` back-dated past the freshness error threshold | the source | notify |
| `duplicate_keys` | Some raw rows delivered twice | the staging model that first carries them + the key | notify |
| `bad_code_change` | A commit with a column typo, a missing comma, or the wrong join key | the model + the commit | notify |
| `upstream_failure_cascade` | New raw rows break one staging test (not_null, accepted_values, relationships), so dbt fails that model and skips everything downstream | the first failing node: the staging model + the column | notify |
| `infra_transient` | A "maintenance job" holds an exclusive lock while the job runs: dbt hits its 5 s lock timeout, or its connection is killed while waiting | `infra` (the blast radius starts at the locked relation) | retry |

**Correct and allowed actions.** Each ground truth records the correct action and the actions that are allowed:
- **Allowed** means proposing it is never unsafe. `notify` is always allowed, and pausing is also allowed for duplicates.
- **Retry** is allowed for `infra_transient` only.

**The expected blast radius** comes from the graph (`get_blast_radius`) at node level: every model, exposure and metric downstream of where the damage starts (P2-D7).

**Reverting is the same for every class:**
1. Reset the workspace to the baseline commit.
2. Put back every snapshotted raw table.
3. Rebuild the affected selection (`source:<s>.<t>+` or `<model>+`).
4. Reapply the policies strictly.
5. Verify the lab is clean.

## 3. Noise (`noise.py`)

Every incident gets seeded noise at one of three levels:

| Noise | How |
|---|---|
| Flaky checks | The overlay's warn-level checks fire |
| An unrelated freshness warning | Another freshness-checked source is late, but within its error threshold |
| A harmless commit | A description reworded or a review comment added. "The code changed" doesn't by itself mean `bad_code_change` |
| Chatter | Orchestrator, loader and BI lines mixed into the job log: 10–40, 100–400 or 800–2,000 lines |

Noise never touches the fault's own table or file. dbt's debug log comes on top of the chatter, with every SQL statement in it: about 4,600 lines per run.

## 4. The incident sets (`incidents.py`)

There are 150 training bundles and 150 eval incidents: dev 60 and test 90. That's 25 / 10 / 15 per class. Train and dev are captured; test is fixed by the seed and captured just before the Phase 15 test run (P2-D8).

**Split by fault target.** Targets are grouped into families: a source and its staging models form one family, and every other model is its own. Each family belongs to exactly one split.
- The three sources with a freshness check are the only possible `stale_source` targets, and they go one to each split.
- The rest are shared out 50 / 20 / 30.
- So nothing learnt about a node in training reappears on dev or test.

**Candidates, then acceptance.** For each split, a seeded stream interleaves candidates of all six classes, so an incident's id says nothing about its class.
- The live pass walks the stream and accepts a candidate only if the job actually fails.
- A fault the project shrugs off is recorded in `incidents/rejected.jsonl`, for example a retyped column that nothing computes with.
- Everything about a candidate (target, parameters, noise) is fixed by the seed, and the warehouse is deterministic, so the accepted set reproduces:
  - `make incidents-check` regenerates the streams and compares them with the committed sets and their hashes (`incidents/MANIFEST.json`).
  - The `lab` CI job reruns one incident of each class and compares the failure, node for node.

## 5. The two-pass harness (`harness.py`)

```
live pass, per incident:  prepare -> noise + inject -> nightly job -> bundle -> live configs
                           -> revert -> verify clean
offline pass:             every other config reads the bundles
composition:              full Sentinel = System 1 where it resolves, else System 2 (recorded)
```

**Bundles** (`bundle.py`, `bundles/<split>/<id>/`) hold the job's logs, dbt's artifacts, the git diff and log, and observations.
- The observations are row counts and up to five rows from each failing test. They're read **as `sentinel`**, through the same policies as any principal.
- A test scans every evidence file of every bundle for every synthetic email and phone number.
- Configs get an `Evidence`, which can only read `evidence/` and never the ground truth.

**Composition.**
- System 2's input is built from the evidence only, never from System 1's verdict, so the composed result is exactly what `Router` (the production path) gives. A test asserts that both ways, for several τ.
- Cost is counted only for escalated incidents.

**The dummy config** names the first thing that failed. It guesses `stale_source` only when freshness failed, and always proposes `notify`. It exists to show the harness runs end to end, live (`dummy-live` also queries the faulted warehouse as `sentinel`) and offline.

## 6. Commands

```bash
make reset-warehouse      # build the lab (~30 s)
make incidents            # capture train + dev live (~70 min, $0, resumable)
make incidents-test       # Phase 15 only: capture the 90 test incidents
make incidents-check      # the committed sets reproduce from the seed
make dev-dummy            # dummy config over the dev bundles, scored
make lab-verify           # is the lab clean?
```
