# Engineering experiments

[Architecture](../README.md#architecture) · [Operations](operations.md) · [Pipeline](../src/sdp/pipeline.py)

The first change is a read-time check of SDP update health. The next experiments use that signal to measure one change at a time. Keep the current pipeline as a control until each candidate passes the same correctness checks. The [open-source pipeline test](operations.md#local-tests) can run a candidate graph before it reaches Databricks. It says nothing about incremental refreshes, Auto Loader or cost.

## 1. Observability · implemented locally

**Failure to reproduce.** A successful update is followed by a failed one. The earlier Gold can still answer queries. A report could silently present the previous result as current.

[Monitoring](../src/sdp/monitoring.py) orders updates by start time. It records the state, number of error events, first flow reporting an error and completed flows. The report requires an update that completed Gold and its validation, compares the validated versions with the manifest, and checks the update ID again before emitting results. It then names any source version that staging has rejected since that update. [Tests](../tests/test_monitoring.py) cover missing events, a refresh still starting, failure, cancellation, a concurrent update and a selective refresh that follows a failure. [Diagnostic SQL](../validation/diagnose_sdp.sql) returns the event timeline for the latest update.

**Checked on Databricks.** In the [run of December 31, 2026](evidence/README.md), at commit `085234e`, an invalid passenger count followed a successful update in the test pipeline. Both Gold tables kept their rows and the event log named the failed flow. The guard assumes that an unchanged table still logs a `COMPLETED` flow, which the documentation does not state. On the replay at commit `a7cabc4`, Silver was planned as `NO_OP` and logged one.

**Next check on Databricks.** After a failed update, verify that the report stops. Then run a dry run and a selective refresh, and record which events each one writes. A staging failure needs separate job monitoring because no pipeline update starts. Scheduled alerts and a freshness SLA remain open.

## 2. Incremental processing · planned

**Question.** Does Gold need to repeat the validation inside its own query, or is that the reason it recomputes on a replay with no input changes?

On the [replay of December 31, 2026](evidence/README.md#why-gold-recomputes-on-a-replay), at commit `a7cabc4`, Silver was skipped while validation and both Gold tables were recomputed. The event log gives one reason for the three, `INPUT_NOT_IN_DELTA`, and their only input that is not a table is the list of approved versions built in memory. The candidate below removes that input from Gold. Other reasons may still appear. Databricks [refreshes a materialized view incrementally](https://docs.databricks.com/aws/en/ldp/incremental-refresh) only on serverless compute and for supported queries, and some operations also need row tracking on the source.

| | Control | Candidate |
| --- | --- | --- |
| Both Gold queries | Current: Silver plus validation computed inside Gold | Silver plus a gate that reads the `batch_validation` view |
| Everything else | Same inputs, schema layout, channel and compute | Identical |

Run each one through an initial load, two unchanged replays and one approved correction in an isolated schema.

**The candidate must still be correct.** Inject a missing file, a failed reconciliation and an empty Silver input. In every case Gold must keep its previous rows. Also refresh Gold alone after a failed validation, since the view can hold an older passing result. One wrong publication rejects the candidate, whatever it saves.

**Measure separately** the refresh technique in the `planning_information` event, rows and bytes read and written by Gold, flow duration and attributed DBUs. Duration alone is not a cost.

**Decide.** Adopt the candidate only if it passes every failure case and Gold does no rewrite on both unchanged replays. If Gold still recomputes, the validation branch is not the cause, and the control stays.

## 3. Auto Loader scalability · planned

**Hypothesis.** A stable flow per compatible source schema can replace a flow per file version. Keep the immutable landing layout, derive the filename and hash from the input path, and continue selecting approved versions in Silver.

Split the same synthetic records into 5, 50 and 500 files. Compare flow count, planning time, update duration and Bronze writes. Replay unchanged inputs, replace one file and restore its earlier hash. Require bounded flow count, no duplicate Bronze rows on replay and equal output multisets after each correction. Use fresh checkpoints for the candidate and preserve the current checkpoints for recovery.

## 4. Schema evolution · planned

Use January’s floating-point passenger counts and February’s integer counts as the first compatibility test. Add an optional source column, then remove a required timestamp, rename a field and inject a fractional passenger count. Test each change both on first discovery and after checkpoint creation.

Compare the [current strict schema](../src/sdp/bronze.py) with a policy that captures additive fields separately. Record the observed reader schema, Bronze schema, rejected rows and Gold contract. A candidate must preserve valid rows and identify the exact source version of every rejection. No implicit truncation or silent loss of a required field is acceptable.

## 5. External ingestion · planned

Start with a standalone Python process outside Databricks. Reuse the [download and verification logic](../src/sdp/landing.py), deliver to a test landing location and publish a completion marker only after verifying the full manifest. Keep Spark responsible for processing.

Interrupt a download, repeat a notification and simulate a worker failure between staging and handoff. Check that no partial file reaches Bronze, repeated delivery leaves one version, and an operator can trace the failed transfer. Compare operational ownership, credentials, transfer volume and retry behavior before selecting a hosted service.

## 6. FinOps · planned

Run the baseline and each candidate on identical approved inputs. Separate an initial load, an unchanged replay and a single-file correction. Record the environment, run and update IDs, input bytes, output rows, duration, retries and attributable compute, storage and transfer charges. Include failed attempts in the cost of a successful publication:

`cost per million published trips = attributed cost of all attempts, including failures / (rows in the accepted Gold / 1,000,000)`

For a replay or a correction, divide the same numerator by the number of verified replays or accepted corrections.

| Workload | Unit of comparison | Correctness condition |
| --- | --- | --- |
| Initial load | Cost per million published trips | Equal record multiplicities and monthly totals |
| Unchanged replay | Cost per verified replay | No new Bronze rows and unchanged Gold |
| Correction | Cost per successfully published correction | Only the expected pickup periods change |

Repeat each workload and report the range alongside the median. If billing attribution is unavailable, report elapsed time and resource usage separately and leave monetary cost unknown. For each trial, record the code fingerprint, input hashes, result, limits and a decision to keep, revise or discard the change.
