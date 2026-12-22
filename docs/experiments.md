# Engineering experiments

[Architecture](../README.md#architecture) · [Operations](operations.md) · [Pipeline](../src/sdp/pipeline.py)

The first change is a read-time check of SDP update health. The next experiments use that signal to measure one change at a time. Keep the current pipeline as a control until each candidate passes the same correctness checks.

## 1. Observability · implemented locally

**Failure to reproduce.** A successful update is followed by a failed one. The earlier Gold can still answer queries. A report could silently present the previous result as current.

[Monitoring](../src/sdp/monitoring.py) orders updates by start time. It records the state, number of error events and first flow reporting an error. The report requires a completed update and checks its ID again before emitting results. [Tests](../tests/test_monitoring.py) cover missing events, a refresh still starting, failure, cancellation and a concurrent update. [Diagnostic SQL](../validation/diagnose_sdp.sql) returns the event timeline for the latest update.

**Next check on Databricks.** In the isolated test pipeline, inject an invalid passenger count after a successful update. Verify that Gold retains its prior rows, the report stops, and the log identifies the failed flow. A staging failure needs separate job monitoring because no pipeline update starts. Scheduled alerts and a freshness SLA remain open.

## 2. Incremental processing · planned

**Question.** Which parts of the Gold plan force recomputation on a replay with no input changes?

Capture the refresh plan, input versions, rows read and rows written for the current Gold query. In an isolated schema, compare it to a projection of Silver alone to estimate the contribution of the in-query validation branch. Use a second run with one approved correction to check whether the same operators still dominate.

The projection is a diagnostic control only. A replacement must still block a missing file, a failed reconciliation and an empty Silver input. Accept an optimization only if unchanged replays do less measured work and the corrected results match the reference. Retain the existing gate if either condition fails.

## 3. Auto Loader scalability · planned

**Hypothesis.** A stable flow per compatible source schema can replace a flow per file version. Keep the immutable landing layout, derive the filename and hash from the input path, and continue selecting approved versions in Silver.

Split the same synthetic records into 5, 50 and 500 files. Compare flow count, planning time, update duration and Bronze writes. Replay unchanged inputs, replace one file and restore its earlier hash. Require bounded flow count, no duplicate Bronze rows on replay and equal output multisets after each correction. Use fresh checkpoints for the candidate and preserve the current checkpoints for recovery.

## 4. Schema evolution · planned

Use January’s floating-point passenger counts and February’s integer counts as the first compatibility test. Add an optional source column, then remove a required timestamp, rename a field and inject a fractional passenger count. Test each change both on first discovery and after checkpoint creation.

Compare the [current strict schema](../src/batch/bronze.py) with a policy that captures additive fields separately. Record the observed reader schema, Bronze schema, rejected rows and Gold contract. A candidate must preserve valid rows and identify the exact source version of every rejection. No implicit truncation or silent loss of a required field is acceptable.

## 5. External ingestion · planned

Start with a standalone Python process outside Databricks. Reuse the [download and verification logic](../src/landing.py), deliver to a test landing location and publish a completion marker only after verifying the full manifest. Keep Spark responsible for processing.

Interrupt a download, repeat a notification and simulate a worker failure between staging and handoff. Check that no partial file reaches Bronze, repeated delivery leaves one version, and an operator can trace the failed transfer. Compare operational ownership, credentials, transfer volume and retry behavior before selecting a hosted service.

## 6. FinOps · planned

Run the baseline and each candidate on identical approved inputs. Separate an initial load, an unchanged replay and a single-file correction. Record the environment, run and update IDs, input bytes, output rows, duration, retries and attributable compute, storage and transfer charges. Include failed attempts in the cost of a successful publication.

| Workload | Unit of comparison | Correctness condition |
| --- | --- | --- |
| Initial load | Cost per million published trips | Equal record multiplicities and monthly totals |
| Unchanged replay | Cost per verified replay | No new Bronze rows and unchanged Gold |
| Correction | Cost per successfully published correction | Only the expected pickup periods change |

Repeat each workload and report the range alongside the median. If billing attribution is unavailable, report elapsed time and resource usage separately and leave monetary cost unknown. For each trial, record the code fingerprint, input hashes, result, limits and a decision to keep, revise or discard the change.
