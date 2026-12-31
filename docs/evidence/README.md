# Databricks run of December 31, 2026

[Overview](../../README.md) · [Script followed](../operations.md#script-for-the-next-databricks-run) · [Validation history](../operations.md#validation-history) · [Bundle](../../databricks.yml)

The pipeline ran on Databricks Free Edition, on serverless compute, in the `dev` target, with CLI 1.34.0 and Spark 4.2.0. Each step started only after the previous one gave the expected result. Step 6 found [a defect in the report job](#what-failed-on-the-way). After the fix, steps 4 and 6 ran again on a new commit.

![First load on Databricks, December 31, 2026. The job verified the TLC files and refreshed the tables. Five Auto Loader flows wrote 16,186,386 rows to Bronze. Silver and Gold have 16,186,282 trips, the monthly Gold table has ten rows, and the seven validation rules passed.](first-load.svg)

The picture was drawn from the job run and the pipeline event log. It is not a screenshot. The rows are the ones in [step 2](2-first-load.txt).

| Step | Commit | Time | Result |
| --- | --- | ---: | --- |
| [1. Deploy](1-deploy.txt) | `a7cabc4` | | Seven resources created, four updated, none deleted. |
| [2. First load](2-first-load.txt) | `a7cabc4` | 160 s | Five files with 16,186,386 rows in Bronze and 16,186,282 trips in Gold. Seven expectations, no failed record. |
| [3. Acceptance](3-acceptance.txt) | `a7cabc4` | 64 s | 24 criteria, no mismatch. Both Gold tables match the source files row by row. The replay had not happened yet, so it was inconclusive. |
| [4. Report](4-report.txt) | `a7cabc4`, then `085234e` | 26 s, then 34 s | Six SQL and PySpark comparisons passed. All 52 table rows equal the [published answers](../../analysis/answers.md) at both commits. The file holds the second run. |
| [5. Replay](5-replay.txt) | `a7cabc4` | 114 s, then 56 s for the checks | The same five files again. Bronze wrote no row. 26 criteria, no mismatch, none inconclusive. |
| [6. Failures](6-scenario-tests.txt) | `085234e` | 778 s | All 164 tests that can run there passed. Seven entries were skipped because they need DuckDB, cached TLC files or open-source Spark. Both end-to-end tests ran. After a missing file and after an invalid passenger count, the update failed and both Gold tables kept their rows. |
| [7. Lineage](7-lineage.txt) | `a7cabc4` | | `gold_monthly_trips` reads Silver and Bronze. |

**Between the two commits**, the report job began to read its settings before it opens Spark, the Python tasks stopped repeating after a failure, and three test files changed. `pyproject.toml` also began to ask for pandas before version 3, in an optional extra that only the open-source Spark test uses. The pipeline, its settings and the acceptance checks are the same.

## Check the code yourself

Every job prints a code identity, computed from the files that Databricks received. Check out the commit and run [this command](../operations.md#run-and-inspect) to get the same value from Git.

| Commit | Code identity, 50 files |
| --- | --- |
| `a7cabc4` | `a50ac5e431e10e6f3731a2665c5d89284d5fb45d53894dc8c0cb08126e652eb8` |
| `085234e` | `1f449b2f419ca31d1401c9083b021e9b7ec93f021fea6b9cfd3ce61dcf764f2e` |

The files here hold the job logs and the pipeline event log, read through the Databricks API. `<user>`, `<email>` and `<id>` replace what identifies the account. `<run>` and `<update 1>` replace the IDs of runs and pipeline updates. Within a file, the same number is the same update. Web addresses were left out.

## What failed on the way

- **Strict validation refused the bundle.** CLI 1.34.0 calls the `development` property of a pipeline deprecated. The bundle no longer sets it, and the mode of the target decides.
- **An older version was already deployed**, without the `dev` prefix. The plan would have renamed its schemas. They were [unbound from the bundle](../operations.md#script-for-the-next-databricks-run) before the deploy, and the old tables are still in place.
- **One replay check could never pass.** The logs of that older version showed that a Bronze flow without new files reports no row count. The Bronze history now decides.
- **One of 163 scenario tests failed** at commit `a7cabc4`. The report job opened Spark before it read its settings, and a child process on Databricks cannot open Spark. The report now reads its settings first, like the other jobs.
- **Databricks repeated that failed suite on its own**, although the task had `max_retries: 0`. The second attempt was cancelled. The Python tasks now set `disable_auto_optimization`. At commit `085234e`, a run that failed on purpose was not repeated.

## Why Gold recomputes on a replay

Silver was planned as `NO_OP`. Validation and both Gold tables were recomputed, and the event log gives the same reason for all three: `INPUT_NOT_IN_DELTA`. Their only input that is not a table is the list of approved versions, which the pipeline builds in memory. [Experiment 2](../experiments.md#2-incremental-processing--planned) starts from there.

## What this run does not show

- **The `prod` target in use**, or an account without admin rights. The CLI validates `prod` with `--strict`, and nothing was deployed there.
- **Cost.** The times are wall-clock times of single runs.
- **A correction of the real files.** Corrections and failures ran on synthetic files in the test pipeline. The rollback scenarios ran on Databricks compute, but not as a pipeline update.
