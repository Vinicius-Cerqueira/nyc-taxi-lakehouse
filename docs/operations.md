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

The job has two parameters, both empty by default. `until=2026-03` publishes only until that month. `manifest=/Volumes/...` uses another manifest, for a [drill](#correct-a-file-and-go-back). The `prod` target refuses it, because nobody reviewed that file.

Its monthly schedule is paused in both targets. Nobody gets an email until `failure_emails` has an address. Every deployment and run so far used the account of a workspace admin. Least-privilege access has not been verified.

## Run and inspect

| Task | What to look at |
| --- | --- |
| `verify_files` | One line per file with its hash and rows, then how many approved versions changed. |
| `refresh_tables` | The pipeline update. `planning_information` events in `pipeline_events` say how each view was refreshed, such as `NO_OP` or `APPEND_ONLY`. |
| `compare_with_files` | The last line counts criteria, mismatches and inconclusive checks. With the approved manifest and every month, expect `criteria: 23; mismatches: 0; inconclusive: 0`. With another manifest or fewer months, the eleven checks against fixed totals become inconclusive, and the comparison with the files still decides. The JSON in the `results` Volume has the details. |
| `write_report` | The page between the `answers.md` markers. Its first lines warn about low passenger coverage, a jump in the average charge, rides recorded twice, files that changed at the source, a manifest that is not the reviewed one, and a new month that TLC has published. The limits are in [sdp.json](../config/sdp.json). |

To repeat one step, run `databricks bundle run sdp_workflow --only <task>`. Every Python task prints a code identity, computed from the [files that Databricks received](../src/sdp/identity.py). To compute it from a checkout, run `PYTHONPATH=src python -c "from sdp.identity import print_code_identity; print_code_identity('.')"`.

## Add a month

TLC publishes each file [about two months later](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).

1. `python -m sdp.propose 2026-11` downloads the file, compares it with the [schema contract](architecture.md#schemas-that-changed) and adds its hash, size, rows and ETag to the [manifest](../config/manifest.json) as `pending`.
2. Review the content, and not only the line. Run the [checks of the study](../analysis/app_trips.md) on the new month. The files of July to October 2026 had the right schema and [rides recorded twice](../analysis/app_trips.md#is-any-ride-counted-twice). Then change `pending` to `approved`, and move the end of the window in [sdp.json](../config/sdp.json) one month forward.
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
| The validation fails, for example on a passenger count that is not a whole number | The previous result. Bronze and Silver may already be new | Does not run |
| Someone refreshes only Gold after a failed validation | The previous result. Gold compares its Silver with the earlier verdict and refuses | Blocks |
| One Gold table refreshes and the other does not | One new and one previous table | Blocks, and the comparison fails |
| The comparison with the files finds a difference | The new result, which is wrong. Direct queries can read it until the next run | Does not run. If `failure_emails` has an address, the job writes to it |
| The event log is late or incomplete | Possibly current | Blocks |

**Nothing blocks a direct query.** Silver is published before the validation, and Gold before the comparison with the files. Consumers who need the comparison should read the report, or wait for the job to finish. There is no transaction across tables in a pipeline update, and the event log is delivered on a [best-effort basis](https://docs.databricks.com/aws/en/ldp/monitor-event-logs).

## Local tests

Use Python 3.12. Most tests need no Spark:

```bash
python -m pip install -r requirements.txt
python -m pytest -q -m "not spark"
```

The Spark tests need Linux or WSL, Java 21 with `JAVA_HOME`, and access to Maven on the first run. `python -m pytest -q -rs` runs everything and says what it skips. Two end-to-end tests need the test pipeline on Databricks. Each update of that pipeline drops the tables of earlier tests, because Free Edition allows 100 in a schema.

Some tests read the real files when they are in `data/`. `python -m analysis.reproduce` downloads them, 2.9 GB. One of these tests takes a real file of each schema through every layer in local Spark.

One test runs the [pipeline module](../src/sdp/pipeline.py) itself on the [declarative pipelines of open-source Spark](https://spark.apache.org/docs/latest/declarative-pipelines-programming-guide.html), with Delta tables and streaming checkpoints. A [small adapter](../tests/open_source_pipeline.py) supplies expectations and a file stream in place of Auto Loader. It needs an extra:

```bash
python -m pip install -e ".[dev,pipelines]"
python -m pytest -q tests/test_open_source_pipeline.py
```

The [checks workflow](../.github/workflows/checks.yml) runs all of them without secrets, a workspace or TLC downloads.
