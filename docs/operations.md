# Operating the NYC Taxi Lakehouse

[Overview](../README.md) · [Bundle](../databricks.yml) · [Diagnostic SQL](../validation/diagnose_sdp.sql) · [Experiment plan](experiments.md)

## Environment

The [main workflow](../README.md#run-on-databricks) uses a Databricks CLI profile, serverless jobs and pipelines, the Unity Catalog `workspace` catalog and outbound HTTPS access to NYC TLC. The deployment identity needs access to create and use the project resources. The job identity needs access to the deployed files, Volumes, tables, materialized views and pipeline event log. Least-privilege access has not been verified in a fresh workspace.

The bundle defines two schemas (`nyc_taxi` and `nyc_taxi_tests`), three managed Volumes, two pipelines and seven jobs. Its workspace path is scoped by bundle and target. Review the fixed schema names in [sdp.json](../config/sdp.json) and the [bundle](../databricks.yml) before deployment to avoid colliding with another deployment. Both locations must agree.

The jobs are on demand. Each full staging pass downloads about 264 MB, including on a replay. Pipeline updates, validation, comparisons and storage can consume billable resources. Start with the SDP workflow alone. The optional batch baseline needs its own storage and repeats the download.

## Run and inspect

Run `databricks bundle run <key> --profile <profile>` after deployment. Stop the sequence at the first failure.

| Job key | What to inspect |
| --- | --- |
| `sdp_workflow` | Staging logs for each verified input, then the pipeline update in `workspace.nyc_taxi.pipeline_events`. |
| `sdp_checks` | `/Volumes/workspace/nyc_taxi/results/acceptance_sdp_<run_id>.json`. Check `mismatches`, `details.update_log` and the replay evidence. |
| `analysis` | The `analyze_trips` task log between the `answers.md` markers. Check the source, observed update ID and all five SQL/PySpark comparisons. |
| `scenario_tests` | Synthetic data in the test schema and a JUnit file in the test Volume. The end-to-end cases use a dedicated test pipeline. |

Run `sdp_workflow` a second time with identical inputs, then rerun `sdp_checks` to exercise replay. One successful run is insufficient. Check whether Bronze history was available and whether the same flow set was observed. Those names describe staged versions. Changing which staged hash is approved can still change Silver and Gold.

The [fingerprint](../src/identity.py) identifies Python, SQL, configuration and bundle files. From the repository root, run `python -c "from src.identity import print_code_identity; print_code_identity('.')"`. It excludes the input bytes, dependency environment and live table contents.

## Diagnose a failed refresh

1. **Check staging first.** A download failure prevents the refresh task from starting. The last successful pipeline event can predate the failed job. Read the task log. If a file was rejected for a hash, size or approval mismatch, inspect `workspace.nyc_taxi.rejection_log`. This table is created on the first recorded rejection.
2. **Locate the update.** Run [diagnose_sdp.sql](../validation/diagnose_sdp.sql) in a SQL editor. Compare its update ID with the job, then look for the earliest error and its flow. The [event log](https://docs.databricks.com/aws/en/ldp/monitor-event-logs) can arrive late. A retry may produce an error event and still finish successfully.
3. **Trace the offending version.** Check the file and hash in the [manifest](../config/manifest.json), the staged Parquet footer and Bronze counts. If validation failed, an older `batch_validation` view may still be visible. Check the update failure before relying on that view.
4. **Recover.** Restore source availability or review and approve corrected bytes. Rerun the entire workflow, then the checks and report. Updating the pipeline alone bypasses the remote download. Tasks have automatic retries disabled.

The [report guard](../src/sdp/monitoring.py) requires a completed update and checks the same update ID again after reading Gold. A new, pending, failed or canceled update blocks the report. These checks depend on what the log exposes at read time. They cannot provide snapshot isolation or detect a failed download that never started an update. Avoid overlapping refreshes and reports.

### Corrections and rollback

For an expected source correction, record the reason, compare the Parquet schema and totals, then review the new size and hash together. Keep the old version in landing. Recheck the [independent reference values](../validation/check_acceptance.py) before changing them. A reference mismatch is evidence to investigate.

If the new version is wrong, restore the previous manifest and code together. A full rerun also needs the matching source bytes. If the upstream URL has changed, first verify the retained version independently. A pipeline-only refresh against retained bytes bypasses staging and should be recorded as a recovery operation. Check counts and totals by **pickup month**, including neighboring months. Bronze is append-only and reset is disabled.

## Optional batch comparison

The [batch baseline](../src/batch/pipeline.py) uses its own schema and Volume outside the bundle. Create them only if missing, then run the optional jobs.

```bash
databricks schemas create nyc_taxi_batch workspace --profile <profile>
databricks volumes create workspace nyc_taxi_batch landing MANAGED --profile <profile>
databricks bundle run batch_workflow --profile <profile>
databricks bundle run batch_checks --profile <profile>
databricks bundle run compare_pipelines --profile <profile>
databricks bundle run analysis --params engine=batch --profile <profile>
```

[Comparison](../validation/compare_pipelines.py) requires both pipelines to have completed on the same inputs. It checks column order and types, then applies `EXCEPT ALL` in both directions, preserving duplicates. Bronze and Silver exclude only `ingested_at`. Shared transformations can hide common errors. [DuckDB](../analysis/exploration.md#reproduce-locally) provides a separate calculation on the source files.

Batch acceptance JSON goes to the batch landing Volume under `_checks/`. Comparison JSON goes to the SDP results Volume. Run batch twice before its checks to compare replays. Bronze checks for an existing version before writing, so concurrent external writers can race. The job serializes its own runs only.

### Batch failures and reruns

[Writing Gold](../src/batch/gold.py) and recording its publication are separate Delta commits. The batch report reads the latest `published` version. A direct table read may see an unpublished version. If no published version exists, reporting stops.

[![Batch recovery example. A failed log write leaves the report on v2 until the next successful publication at v4.](recovery.svg)](recovery.svg)

[Editable recovery diagram](recovery.drawio)

After fixing a log failure, rerun `batch_workflow` and verify the new `published` event with `batch_checks`. Historical reads require retained Delta data and history.

## Validation history

| Evidence | Scope and limits |
| --- | --- |
| Reference data | Five files totaling 264,426,470 bytes contain 16,186,386 records. The pickup window excludes 104 records. [Exploration SQL](../analysis/exploration.md) reproduces these counts. |
| Earlier managed runs, December 18, 2026 | A predecessor of this code ran on Databricks with Spark 4.2.0. The recorded comparison found equal row multisets across the three layers. On unchanged inputs, Silver skipped processing while validation and Gold recomputed. The historical analysis used batch Gold version 2. |
| Earlier local check, December 19, 2026 | Spark 4.2.0 ran the five SQL blocks and DataFrame checks on a temporary view of the five Parquets. The values reproduced the original report and added monthly per-trip charges and hourly daily volume. |
| Local Spark 4.2.0 and DuckDB 1.5.5 | [Spark](../tests/test_sdp_snapshot.py) checked seven rules on each of five files, counted 16,186,282 Gold rows and passed all five SQL/PySpark comparisons. Both engines reproduced all three reference tables. File reads and simulated events stand in for the managed services. |
| Deployment | The Databricks CLI validated the bundle with `--strict`. This deployment and its event log integration still need an end-to-end run on Databricks. |

Wall-clock timings from different jobs do not establish a cost advantage. No DBUs or currency amounts have been measured. The [experiment plan](experiments.md) defines comparable workloads.

## Local tests

Run from the project root with Python 3.12.

```bash
python -m pip install -r requirements.txt
python -m pytest -q -m "not spark"
```

For local Spark and Delta tests, use Linux or WSL with Java 21, `JAVA_HOME` set and access to Maven for the first run. Run `python -m pytest -q -rs` from a writable directory. Two end-to-end scenarios need the test pipeline and skip locally. The local tests use temporary files, synthetic records and uniquely named tables. The [snapshot test](../tests/test_sdp_snapshot.py) additionally uses the five real Parquets if the local data directory exists. Cache all five with the local runner before testing that path. Review the test schema after managed runs because pipeline-owned tables can remain there.
