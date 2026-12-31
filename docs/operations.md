# Operating the NYC Taxi Lakehouse

[Overview](../README.md) · [Bundle](../databricks.yml) · [Diagnostic SQL](../validation/diagnose_sdp.sql) · [Decisions](decisions.md) · [Experiment plan](experiments.md)

## Environment

The [main workflow](#run-on-databricks) uses a Databricks CLI profile, serverless jobs and pipelines, one Unity Catalog catalog and outbound HTTPS access to NYC TLC.

The [bundle](../databricks.yml) has two targets. Development mode adds a personal prefix to every name, so `dev` never writes to the tables of `prod`.

| Target | Schemas | What it deploys |
| --- | --- | --- |
| `dev`, the default | Prefixed, such as `dev_ana_nyc_taxi` and `dev_ana_nyc_taxi_tests` | The main pipeline and its three jobs, plus the test pipeline and the scenario tests |
| `prod`, with `-t prod` | `nyc_taxi` | The main pipeline and its three jobs. The bundle refuses to destroy the schema and the landing Volume, because a rollback needs the files there |

`databricks bundle summary` prints the real names. Three variables change a deployment without editing the repository:

| Variable | Default | How to set it |
| --- | --- | --- |
| `catalog` | `workspace` | `--var="catalog=<catalog>"` on every bundle command, or `BUNDLE_VAR_catalog` |
| `schema` | `nyc_taxi` | `--var="schema=<schema>"`, or `BUNDLE_VAR_schema` |
| `failure_emails` | Nobody | `{"failure_emails": ["<address>"]}` in `.databricks/bundle/<target>/variable-overrides.json`, which Git ignores |

`sdp_workflow` has a monthly schedule that notices when TLC replaces an approved file. It is paused in both targets.

| Identity | Needs | Tested |
| --- | --- | --- |
| Deployment | Create and use the schemas, Volumes, pipelines and jobs. | Deployed to `dev` as a workspace admin on December 31, 2026. |
| Workflow job | Read the deployed files, write the landing Volume and the rejection table, start the pipeline. | Ran as the same admin. |
| Checks and analysis jobs | Read the tables, views, landing files, rejection log and event log. Write the results Volume. | Ran as the same admin. |

Least-privilege access has not been verified in a fresh workspace.

The bundle passes the schema of its target to the jobs and the pipeline. The names in [sdp.json](../config/sdp.json) are relative to it. Each full staging pass downloads about 264 MB, including on a replay. Pipeline updates, validation and storage can consume billable resources.

## Run on Databricks

Review the [workspace requirements and cost boundaries](#environment) before deploying. Replace `<profile>` with your Databricks CLI profile. Run each step after the previous one succeeds.

```bash
databricks bundle validate --strict --profile <profile>
databricks bundle deploy --profile <profile>
databricks bundle run sdp_workflow --profile <profile>
databricks bundle run sdp_checks --profile <profile>
databricks bundle run analysis --profile <profile>
```

The [analysis job](../analysis/run_analysis.py) compares SQL with PySpark and prints the report in the `analyze_trips` task log. Before reading Gold, it requires the latest SDP update to have refreshed Gold and its validation, using the versions the manifest approves now. It checks for the same update again after the queries. For a failed run, start with the [diagnostic query](../validation/diagnose_sdp.sql) and [recovery steps](#diagnose-a-failed-refresh).

## Run and inspect

Run `databricks bundle run <key> --profile <profile>` after deployment. Stop the sequence at the first failure.

| Job key | What to inspect |
| --- | --- |
| `sdp_workflow` | Staging logs for each verified input, then the pipeline update in the `pipeline_events` table. |
| `sdp_checks` | `acceptance_sdp_<run_id>.json` in the `results` Volume. Check `mismatches`, `inconclusive`, `details.source_x_gold_rows` and `details.source_x_monthly_gold_rows`. If the job stopped early, the last item in `criteria` gives the reasons. |
| `analysis` | The `analyze_trips` task log between the `answers.md` markers. Check the source, observed update ID, last refresh, any changed source file and all six SQL/PySpark comparisons. A **Low passenger coverage** line names the months below `min_passenger_coverage` in [sdp.json](../config/sdp.json). It is a warning and does not stop the report. |
| `scenario_tests`, only in `dev` | Synthetic data in the test schema and a JUnit file in the test Volume. The end-to-end cases use a dedicated test pipeline. |

Run `sdp_workflow` a second time with identical inputs, then rerun `sdp_checks` to exercise replay. The checks answer two separate questions:

- **Did the replay append to Bronze?** The Bronze history answers this. A row count reported by a Bronze flow must also be zero, but on Databricks a flow without new files reports none. If the history is unavailable, or only one update qualifies, the check is listed under `inconclusive`. The job still succeeds, so read that list before claiming idempotency.
- **Is Gold right for the approved files?** Every row of `gold_trips` is compared with the approved Parquets, including repeated rows and nulls. `gold_monthly_trips` is compared with a recount of the same files. Matching flow names cannot answer this, because approving B and then restoring A leaves both flows in place.

The [fingerprint](../src/sdp/identity.py) identifies Python, SQL, configuration and bundle files. From the repository root, run `python -c "from sdp.identity import print_code_identity; print_code_identity('.')"`. It excludes the input bytes, dependency environment and live table contents.

## Script for the next Databricks run

This script ran from start to end on December 31, 2026. The [evidence page](evidence/README.md) has the results, the logs and the commit of each step. To repeat it, follow the steps in order and stop at the first failure. Add `--profile <profile>` to every command. Never start two steps at once: [Free Edition](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations) allows one active pipeline per pipeline type and five concurrent job tasks, and steps 2, 5 and 6 each update a pipeline.

| Step | Command | What to check | What to capture |
| --- | --- | --- | --- |
| 1. Deploy | `databricks bundle validate --strict`, then `databricks bundle plan`, then `databricks bundle deploy`, then `databricks bundle summary` | No warning. The plan deletes nothing and renames no schema. The summary shows the prefixed schemas. | The summary |
| 2. First load | `databricks bundle run sdp_workflow` | Both tasks succeed. The staging log lists five files with 16,186,386 rows. The pipeline shows five Bronze flows and both Gold tables, and all seven expectations pass. | The job run with both tasks, and the pipeline graph with its row counts |
| 3. Acceptance | `databricks bundle run sdp_checks` | The log ends with `criteria: 24; mismatches: 0; inconclusive: 1`. The inconclusive one is the replay. | The last lines of the log. Download the JSON from the `results` Volume. |
| 4. Report | `databricks bundle run analysis` | Six `[OK]` lines and the tables of [answers.md](../analysis/answers.md). No low-coverage warning. | The header and the third table |
| 5. Replay | `databricks bundle run sdp_workflow`, then `databricks bundle run sdp_checks` | `criteria: 26; mismatches: 0; inconclusive: 0`. Bronze writes no row. Note whether Silver and both Gold tables recompute. | The second pipeline graph |
| 6. Failures and rollback | `databricks bundle run scenario_tests` | No failure in the JUnit file. The two end-to-end tests run instead of skipping. Only tests that need DuckDB or cached TLC files skip. | The pytest summary |
| 7. Lineage | Open `gold_monthly_trips` in Catalog Explorer | Its lineage reaches Bronze. | The lineage graph |

**Keep the evidence.** Save the captures in `docs/evidence/`, without emails, user names, the workspace address or the IDs of runs and updates. A [picture drawn from the event log](evidence/first-load.svg) can replace a screenshot. Add a row to the [validation history](#validation-history) with the date, the commit of each step, the CLI version and the `code identity` line that every job prints. Then update the first limit in the [README](../README.md#limits).

**If the download fails.** Free Edition restricts outbound access to trusted domains. It reached the TLC server on December 31, 2026, but that list can change. Download and verify the files on your computer with `python -m analysis.reproduce`. Copy each one to the landing Volume, at the path that this prints:

```bash
python -c "import json; [print(f\"{f['file_name'][:-8]}/sha256_{f['sha256']}/{f['file_name']}\") for f in json.load(open('config/manifest.json'))['files']]"
```

Create the folders with `databricks fs mkdir` and copy with `databricks fs cp`. Add `"use_retained_copy": true` to the five manifest entries, deploy again and repeat step 2. Staging then verifies those copies instead of downloading.

**If this bundle was already deployed.** Until December 2026, `dev` used the schema `nyc_taxi` without a prefix. With CLI 1.34.0, `databricks bundle plan` then shows that schema changing its name and its pipeline moving to the new one. That is an update and not a deletion, so the deploy may not ask first. The names of the Bronze flows include the landing path, so Bronze would load every file again. That plan was never applied.

To start clean and keep the old tables with the pipeline that owns them, run `databricks bundle deployment unbind <key>` for `test_files`, `sdp_results`, `landing_sdp`, `tests`, `schema_sdp`, `sdp_test_pipeline` and `sdp_pipeline`. Check the plan again and deploy. On December 31, 2026 this created seven resources, updated the four jobs and deleted none. The old schema keeps the name that `prod` uses, so decide what to do with it before deploying there.

## Diagnose a failed refresh

1. **Check staging first.** A download failure prevents the refresh task from starting. The last successful pipeline event can predate the failed job. Read the task log. If a file was rejected for a hash, size or approval mismatch, inspect the `rejection_log` table. It is created on the first recorded rejection.
2. **Locate the update.** Run [diagnose_sdp.sql](../validation/diagnose_sdp.sql) in a SQL editor, with the full name of `pipeline_events` in place of `{event_log}`. Compare its update ID with the job, then look for the earliest error and its flow. The [event log](https://docs.databricks.com/aws/en/ldp/monitor-event-logs) can arrive late. A retry may produce an error event and still finish successfully.
3. **Trace the offending version.** Check the file and hash in the [manifest](../config/manifest.json), the staged Parquet footer and Bronze counts. If validation failed, an older `batch_validation` view may still be visible. Check the update failure before relying on that view.
4. **Recover.** Restore source availability or review and approve corrected bytes. Rerun the entire workflow, then the checks and report. Updating the pipeline alone bypasses the remote download, and the report then stops naming a rejected file. Tasks have automatic retries disabled.

### What each failure leaves behind

| Event | Gold afterwards | Report job | Recovery |
| --- | --- | --- | --- |
| Staging fails, approvals unchanged | The previous result, which is still the approved one. | Runs. Names a changed source file if staging recorded one. | Fix the source access or review the changed file, then rerun the workflow. |
| Staging fails after a new approval, or the manifest changes without a run | The previously approved version. | Blocks and names both hashes, even if the Gold rows would be identical. | Rerun the workflow, or restore the manifest. |
| Refresh fails | The previous result. Silver may already be new. | Blocks and names the first failing flow. | Fix the cause and rerun the workflow. |
| Selective refresh or dry run completes | Whatever the last full refresh left. | Blocks, because the update does not show both Gold flows as completed. | Run a full pipeline update. |
| Event log is late or incomplete | Possibly current. | Blocks. | Wait, or rerun the update. |
| Refresh starts during the report | May change between queries. | Fails at the end if the new update is visible. | Rerun the report. |
| The configured window is not January to May 2023 | The configured months, after a refresh. | Blocks before reading any table. | Restore the window. A new period needs other dates in the [SQL](../analysis/answers.sql) and [PySpark](../analysis/answers.py), and a decision about the May metric. |

In every case above that stops the report, `sdp_checks` also fails and saves the reasons in its JSON. An invalid manifest, such as two approved files with the same hash, is the exception: both jobs stop with an error in the task log and no JSON. **Direct queries to Gold and Silver are never blocked.** Silver is published before validation finishes, so it is not a consumer interface.

Databricks documents that a failed expectation in a triggered pipeline [rolls back only its own flow](https://docs.databricks.com/aws/en/ldp/expectations), while other flows continue. There is no transaction across the tables. The event log is delivered on a [best-effort basis](https://docs.databricks.com/aws/en/ldp/monitor-event-logs), so the guard treats a missing event as a reason to stop. It does not provide snapshot isolation. Avoid overlapping refreshes and reports.

The table above assumes that Gold keeps its previous rows after a failed refresh. An [end-to-end test](../tests/test_sdp.py) [confirmed it on Databricks](evidence/README.md) on December 31, 2026, at commit `085234e`, after a missing file and after an invalid passenger count.

### Corrections and rollback

For an expected source correction, record the reason, compare the Parquet schema and totals, then review the new size and hash together. Keep the old version in landing. Two approved files with the same hash are refused, because a copied entry would double one month and still pass every count.

The fixed [reference values](../validation/reference.py) belong to the five original files. On those files, a mismatch is evidence to investigate. After a correction, `sdp_checks` lists the values under `inconclusive` next to the observed ones, and the comparison of every Gold row with the approved files decides. To use fixed values again, recompute them with the [exploration SQL](../analysis/exploration.md) and replace them together with their file versions.

If the new version is wrong, restore the previous size and hash in the manifest. The source probably still serves the new bytes, so also add `"use_retained_copy": true` to that entry:

```json
{
  "file_name": "yellow_tripdata_2023-04.parquet",
  "sha256": "<previous hash>",
  "status": "approved",
  "use_retained_copy": true
}
```

Keep the other fields. Staging then verifies the hash, size and schema of the copy in landing and skips the download for that file only. Deploy the manifest and run the whole workflow. Bronze should receive no new rows, because the restored version keeps its flow. Until that run finishes, the checks and the report both refuse the published version.

Remove the flag once the source serves an approved version again. While it is set, changes to that file at the source go unnoticed, and the report says so. That notice follows the current manifest and does not record how the last run read the file. Check counts and totals by **pickup month**, including neighboring months. Bronze is append-only and reset is disabled.

### Source schema and replay

Staging reads the Parquet footer before storing a new version. A missing column and a column full of nulls have different meanings. The first changes the schema. The second passes this check if its type is compatible.

| File version | Required columns | Result |
| --- | --- | --- |
| First load or a correction with a new hash | All 19 [source columns](../src/sdp/bronze.py) | A missing column stops staging before that version is stored. |
| Exact name and hash already in landing, including a rollback | The five [Gold columns](architecture.md#what-a-consumer-can-rely-on) | Bronze fills missing historical fields outside Gold with typed nulls. The retained file must still match its approved hash. |

Both paths reject unknown columns, incompatible types, ambiguous names and unsupported timestamps such as nanoseconds. The [synthetic test](../tests/test_landing.py) and [two real files](#reproduce-the-schema-change) exercise the same change at the start of 2025.

For a schema failure, inspect the staging task log for the file and column names. Other verified files in that batch can remain in landing, but the workflow stops before refresh. Restore the previous approval and use its retained copy if necessary, then rerun the workflow and checks. Keep that copy available. If a legacy file disappears from landing, downloading it again subjects it to the full 19-column check.

Two cases still need an operator because the pipeline keeps a flow for every staged version:

- An integer too large for an exact DOUBLE is only found when Bronze reads the rows.
- An incompatible file may have been staged before this check existed.

In both cases, restore the manifest and move that version's `sha256_<hash>` directory out of the landing Volume, keeping a copy for the investigation. This procedure has not been exercised on Databricks.

### Reproduce the schema change

**Which month decides the schema?** The January 2025 file contains 21 December pickups. The December file contains two January pickups. Checking the schema by pickup date would apply different rules to rows from the same file. Use the delivery month to review the schema and the local pickup time to assign each trip to a reporting month.

| Yellow Taxi file | Rows | December pickups | January pickups | Outside both months | Local staging |
| --- | ---: | ---: | ---: | ---: | --- |
| December 2024 | 3,668,371 | 3,668,337 | 2 | 32 | Accepted and replayed |
| January 2025 | 3,475,226 | 21 | 3,475,204 | 1 | Blocked before storage |

[NYC TLC](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) added `cbd_congestion_fee` in 2025. The [data dictionary](https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf) distinguishes this charge from `congestion_surcharge`. The January file adds a DOUBLE field. The 19-column contract rejects it. Requiring 20 columns for every new file would also reject December.

The [local test](../tests/test_schema_pilot.py) pins both files by size and SHA-256, simulates their approval in a temporary directory and checks the pickup counts directly in DuckDB. It leaves the five-file manifest and Gold unchanged. The 7,143,564 pickups inside this two-month window cover only these two files. Other deliveries may contain additional trips.

After installing the [local test dependencies](#local-tests), run from the repository root in Bash. The two downloads total about 121 MB. Without the cache, pytest skips this test. A partial cache or a changed file fails the test.

```bash
mkdir -p artifacts/schema-pilot
for month in 2024-12 2025-01; do
  file="yellow_tripdata_${month}.parquet"
  if [ ! -f "artifacts/schema-pilot/$file" ]; then
    curl -fsS "https://d37ci6vzurychx.cloudfront.net/trip-data/$file" -o "artifacts/schema-pilot/$file.part" &&
      mv "artifacts/schema-pilot/$file.part" "artifacts/schema-pilot/$file"
  fi
done
python -m pytest -q -rs tests/test_schema_pilot.py
```

## Validation history

| Evidence | Scope and limits |
| --- | --- |
| Reference data | Five files totaling 264,426,470 bytes contain 16,186,386 records. The pickup window excludes 104 records. [Exploration SQL](../analysis/exploration.md) reproduces these counts. |
| Earlier managed runs, December 18, 2026 | A predecessor of this code ran on Databricks with Spark 4.2.0. A comparison with a batch implementation, since removed, found equal row multisets across the three layers. On unchanged inputs, Silver skipped processing while validation and Gold recomputed. The historical analysis used batch Gold version 2. |
| Earlier local check, December 19, 2026 | Spark 4.2.0 ran the five SQL blocks and DataFrame checks on a temporary view of the five Parquets. The values reproduced the original report and added monthly per-trip charges and hourly daily volume. |
| Local Spark 4.2.0 and DuckDB 1.5.5 | [Spark](../tests/test_sdp_snapshot.py) checked seven rules on each of five files, counted 16,186,282 Gold rows and passed all five SQL/PySpark comparisons. Both engines reproduced all three reference tables. File reads and simulated events stand in for the managed services. |
| Local review, December 29, 2026 | On the five real files, Gold and the source Parquets had equal row multisets for all 16,186,282 trips. The full acceptance script ran in local Spark on Delta tables with simulated events and passed 22 criteria. After one April trip was replaced with a copy of another US$ 20 trip, only the row comparison failed. That run used a temporary harness that is not in the repository. |
| Local review after the changes to staging, checks and report, December 29, 2026 | With the same harness and files, the acceptance script passed 23 criteria, including the 10 fixed references. After a simulated approved correction of US$ 2 to a March trip in the April file, those 10 became inconclusive and the other 13 passed. When one trip was then replaced with a copy of another, only the row comparison failed. |
| [Schema and replay](#source-schema-and-replay), December 29, 2026 | Removing one column at a time from a synthetic file exposed 14 silent omissions in `30c2058`. Staging now rejects all 19 incomplete versions. The [five original files](../tests/test_sdp_snapshot.py) passed both initial staging and replay locally. Spark found no missing or extra trips in Gold, including duplicates. |
| Second Gold table, December 31, 2026 | On the five real files, local Spark compared `gold_monthly_trips` with a recount of the source files and found no difference in its ten rows. DuckDB gave the same 428,665 Flex Fare trips and 702,146 trips without a usable passenger count. All six SQL/PySpark comparisons passed. |
| Open-source pipeline, December 31, 2026 | The pipeline module ran on Spark 4.2.0 declarative pipelines with Delta 4.5.0 and synthetic files. Two refreshes published both Gold tables, and the second one loaded only the corrected April file. In that refresh the engine once started `batch_validation` before Silver was new. The flow failed and passed on its automatic retry. Auto Loader, serverless compute and the managed event log took no part. |
| Previous version on Databricks, December 31, 2026 | Commit `2745214`, before the second Gold table and the `dev` prefix, ran with CLI 1.34.0. Acceptance passed 20 criteria after the first load and 22 after a replay, and 120 scenario tests passed, with 5 skipped. One replay check stayed inconclusive, which led to a [change in that check](evidence/README.md#what-failed-on-the-way). |
| This version on Databricks, December 31, 2026 | It ran in `dev` on Free Edition with CLI 1.34.0. Commit `a7cabc4`, code identity `a50ac5e4`, loaded 16,186,386 rows and published 16,186,282 trips and ten monthly rows. Acceptance passed 24 criteria after the first load and 26 after a replay, with no mismatch. The report equals the published answers. The scenario suite first failed one test of 163. After the fix, in commit `085234e`, all 164 passed. [Logs and what failed](evidence/README.md). |
| Target `prod`, December 31, 2026 | CLI 1.34.0 validated it with `--strict`, and [local tests](../tests/test_bundle.py) check its settings. It has not been deployed. |

Wall-clock timings from different jobs do not establish a cost advantage. No DBUs or currency amounts have been measured. The [experiment plan](experiments.md) defines comparable workloads.

## Local tests

Run from the project root with Python 3.12.

```bash
python -m pip install -r requirements.txt
python -m pytest -q -m "not spark"
```

The [checks workflow](../.github/workflows/checks.yml) runs these tests and the local Spark scenarios. It uses no secrets, workspace or TLC download.

These synthetic cases cover missing columns, a rejected correction and a new field. They run without starting a JVM or downloading TLC files.

```bash
python -m pytest -q tests/test_landing.py -k "lost_a_known_column or incomplete_replacement or january_2025"
```

The [demonstration](demo.md) is the shortest way to see the pipeline logic run. For local Spark and Delta tests, use Linux or WSL with Java 21, `JAVA_HOME` set and access to Maven for the first run. Run `python -m pytest -q -rs` from a writable directory. Two end-to-end scenarios need the test pipeline and skip locally. The local tests use temporary files, synthetic records and uniquely named tables. The [snapshot tests](../tests/test_sdp_snapshot.py) additionally use the five real Parquets if the local data directory exists. Cache all five with the [local runner](../analysis/answers.md#reproduce-these-results) before testing that path:

```bash
python -m pytest -q tests/test_sdp_snapshot.py tests/test_monitoring.py
```

These two files read Parquet directly and use a synthetic event log. Auto Loader and managed refreshes require Databricks. Review the test schema after managed runs because pipeline-owned tables can remain there.

One test runs the [pipeline module](../src/sdp/pipeline.py) itself, on the [declarative pipelines of open-source Spark](https://spark.apache.org/docs/latest/declarative-pipelines-programming-guide.html). It refreshes Delta tables, corrects the April file and refreshes again. The streaming checkpoints must skip the files loaded before. A [small adapter](../tests/open_source_pipeline.py) supplies expectations and a file stream in place of Auto Loader. The test skips without this extra:

```bash
python -m pip install -e ".[dev,pipelines]"
python -m pytest -q tests/test_open_source_pipeline.py
```
