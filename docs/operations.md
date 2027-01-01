# Operations

[Overview](../README.md) · [Architecture](architecture.md) · [Databricks run](evidence/README.md) · [Diagnostic SQL](../validation/diagnose_sdp.sql) · [Decisions](decisions.md)

## Run on Databricks

You need the [Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/install) with a profile, a Unity Catalog catalog, serverless compute and outbound access to TLC's file server. Free Edition is enough.

```bash
databricks bundle validate --strict --profile <profile>
databricks bundle plan --profile <profile>
databricks bundle deploy --profile <profile>
databricks bundle run sdp_workflow --profile <profile>
```

Read the plan before you deploy. It must not delete or rename a schema. Free Edition allows one active pipeline of each type, so never start two runs at once.

The [bundle](../databricks.yml) has two targets. Development mode adds a personal prefix to every name, so `dev` never writes to the tables of `prod`.

| Target | Schemas | What it deploys |
| --- | --- | --- |
| `dev`, the default | Prefixed, such as `dev_ana_nyc_yellow_taxi` | The pipeline and its job, plus a test pipeline and the scenario tests |
| `prod`, with `-t prod` | `nyc_yellow_taxi` | The pipeline and its job. The bundle refuses to destroy the schema and the landing Volume, because a rollback needs the files there |

| Variable | Default | How to set it |
| --- | --- | --- |
| `catalog` | `workspace` | `--var="catalog=<catalog>"` on every bundle command, or `BUNDLE_VAR_catalog` |
| `schema` | `nyc_yellow_taxi` | `--var="schema=<schema>"`, or `BUNDLE_VAR_schema` |
| `failure_emails` | Nobody | `{"failure_emails": ["<address>"]}` in `.databricks/bundle/<target>/variable-overrides.json`, which Git ignores |

The job has two parameters, both empty by default. `until=2026-03` publishes only until that month. `manifest=/Volumes/...` uses another manifest, for a [drill](#correct-a-file-and-go-back).

Its monthly schedule is paused in both targets. Every deployment and run so far used the account of a workspace admin. Least-privilege access has not been verified.

## Run and inspect

| Task | What to look at |
| --- | --- |
| `verify_files` | One line per file with its hash and rows, then how many approved versions changed. |
| `refresh_tables` | The pipeline update. `planning_information` events in `pipeline_events` say how each view was refreshed, such as `NO_OP` or `APPEND_ONLY`. |
| `compare_with_files` | The last line counts criteria, mismatches and inconclusive checks. With the approved manifest and every month, expect `criteria: 20; mismatches: 0; inconclusive: 0`. The first update of a new schema has 19 and one inconclusive check, because there is no earlier load to compare. The JSON in the `results` Volume has the details. |
| `write_report` | The page between the `answers.md` markers. |

To repeat one step, run `databricks bundle run sdp_workflow --only <task>`. Every Python task prints a code identity, computed from the [files that Databricks received](../src/sdp/identity.py). To compute it from a checkout, run `PYTHONPATH=src python -c "from sdp.identity import print_code_identity; print_code_identity('.')"`.

## Add a month

TLC publishes each file about two months later.

1. `python -m sdp.propose 2026-07` downloads the file, compares it with the [schema contract](architecture.md#schemas-that-changed) and adds its hash, size, rows and ETag to the [manifest](../config/manifest.json) as `pending`.
2. Review the line. Change `pending` to `approved`, and move the end of the window in [sdp.json](../config/sdp.json) one month forward.
3. Deploy and run the job. Only the new file is downloaded and loaded.
4. Compute the new fixed totals with `python -m analysis.reproduce --references` and copy them to [reference.py](../validation/reference.py).

**If the schema changed,** step 1 stops and names the column. Decide what it means, add a contract to [contracts.py](../src/sdp/contracts.py) and the column to [bronze.py](../src/sdp/bronze.py), and describe the delivered file in the [test fixtures](../tests/conftest.py). Silver and Gold then have a new definition, and their next refresh is a full one.

## Correct a file and go back

When TLC replaces a file, its ETag changes. The next run downloads it, finds another hash, records the rejection in `rejection_log` and stops. Gold keeps the approved version.

- **To accept the correction,** compare the rows and totals, then change the size, hash, rows and ETag in the manifest. Bronze keeps both versions, and Silver drops the replaced one.
- **To go back,** restore the earlier line and add `"use_retained_copy": true`, because the source no longer serves those bytes. Staging then verifies its own copy. Remove the flag when the source serves an approved version again. While it is set, changes to that file go unnoticed, and the report says so.

A file can change a neighboring month, so look at the totals by pickup month.

**Drill.** This copies the April 2023 file with one charge changed by US$ 2, and approves the copy in a separate manifest:

```bash
python -m validation.drill drill --seen-as /Volumes/<catalog>/<schema>/results/drill
databricks fs cp -r drill dbfs:/Volumes/<catalog>/<schema>/results/drill --profile <profile>
databricks bundle run sdp_workflow --params manifest=/Volumes/<catalog>/<schema>/results/drill/manifest.json --profile <profile>
```

The changed trip began on March 31, so March must move and April must not. The fixed totals become inconclusive, and the comparison with the files still decides. A run without the parameter goes back.

## Diagnose a failed run

1. **Find the task.** The ones after it did not run.
2. **For `verify_files`,** read its last lines. They name every file, column or hash that did not match.
3. **For `refresh_tables`,** run [diagnose_sdp.sql](../validation/diagnose_sdp.sql) with the full name of `pipeline_events` in place of `{event_log}`, and look for the first error and its flow.
4. **For `compare_with_files`,** open the JSON. `source_x_gold_trips` names the months that differ.
5. Fix the cause and run the whole job again.

### What each failure leaves behind

| Event | Gold afterwards | Report |
| --- | --- | --- |
| A file is missing, changed or has another schema | The previous result, which is still the approved one | Does not run |
| An invalid value reaches Silver, or the validation fails | The previous result. Bronze and Silver may already be new | Does not run |
| Someone refreshes only Gold after a failed validation | The previous result. Gold compares its Silver with the earlier verdict and refuses | Blocks |
| One Gold table refreshes and the other does not | One new and one previous table | Blocks, and the comparison fails |
| The comparison with the files finds a difference | The new result, which is wrong. Direct queries can read it until the next run | Does not run, and the job sends the email |
| The event log is late or incomplete | Possibly current | Blocks |

**Nothing blocks a direct query.** Silver is published before the validation, and Gold before the comparison with the files. Consumers who need the comparison should read the report, or wait for the job to finish. There is no transaction across tables in a pipeline update, and the event log is delivered on a [best-effort basis](https://docs.databricks.com/aws/en/ldp/monitor-event-logs).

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

Use Python 3.12. Most tests need no Spark:

```bash
python -m pip install -r requirements.txt
python -m pytest -q -m "not spark"
```

The Spark tests need Linux or WSL, Java 21 with `JAVA_HOME`, and access to Maven on the first run. `python -m pytest -q -rs` runs everything and says what it skips. Two end-to-end tests need the test pipeline on Databricks.

Some tests read the real files when they are in `data/`. `python -m analysis.reproduce` downloads them, 2.6 GB. One of these tests takes a real file of each schema through every layer in local Spark.

One test runs the [pipeline module](../src/sdp/pipeline.py) itself on the [declarative pipelines of open-source Spark](https://spark.apache.org/docs/latest/declarative-pipelines-programming-guide.html), with Delta tables and streaming checkpoints. A [small adapter](../tests/open_source_pipeline.py) supplies expectations and a file stream in place of Auto Loader. It needs an extra:

```bash
python -m pip install -e ".[dev,pipelines]"
python -m pytest -q tests/test_open_source_pipeline.py
```

The [checks workflow](../.github/workflows/checks.yml) runs all of them without secrets, a workspace or TLC downloads.
