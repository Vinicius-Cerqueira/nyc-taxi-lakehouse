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

Read the plan before you deploy. It must not delete or rename a schema. Free Edition allows one active pipeline of each type, so never start two runs at once. It also [limits how much compute an account can use](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations). If a run is refused with `Triggering new runs ... is currently disabled temporarily`, nothing of the lakehouse changed. Start it again later.

The [bundle](../databricks.yml) has two targets. Development mode adds a personal prefix to every name, so `dev` never writes to the tables of `prod`.

| Target | Schemas | What it deploys |
| --- | --- | --- |
| `dev`, the default | Prefixed, such as `dev_ana_nyc_yellow_taxi` | The pipeline and its job, plus the [publication of Gold](#read-gold-and-go-back), the [green candidate](#green-taxis-a-candidate-in-dev), a test pipeline and the scenario tests |
| `prod`, with `-t prod` | `nyc_yellow_taxi` | The pipeline and its job. The bundle refuses to destroy the schema and the landing Volume, because a rollback needs the files there |

| Variable | Default | How to set it |
| --- | --- | --- |
| `catalog` | `workspace` | `--var="catalog=<catalog>"` on every bundle command, or `BUNDLE_VAR_catalog` |
| `schema` | `nyc_yellow_taxi` | `--var="schema=<schema>"`, or `BUNDLE_VAR_schema` |
| `failure_emails` | Nobody | `{"failure_emails": ["<address>"]}` in `.databricks/bundle/<target>/variable-overrides.json`, which Git ignores |

The job has two parameters, both empty by default. `until=2026-03` publishes only until that month. `manifest=/Volumes/...` uses another manifest, for a [drill](#correct-a-file-and-go-back). The `prod` target refuses it, because nobody reviewed that file. In `dev` there is a third one, `publication`, to [go back](#read-gold-and-go-back).

Its monthly schedule is paused in both targets. Nobody gets an email until `failure_emails` has an address. Every deployment and run so far used the account of a workspace admin. Least-privilege access has not been verified.

## Run and inspect

| Task | What to look at |
| --- | --- |
| `verify_files` | One line per file with its hash and rows, then how many approved versions changed. |
| `refresh_tables` | The pipeline update. `planning_information` events in `pipeline_events` say how each view was refreshed, such as `NO_OP` or `APPEND_ONLY`. |
| `compare_with_files` | The last line counts criteria, mismatches and inconclusive checks. With the approved manifest and every month, expect `criteria: 24; mismatches: 0; inconclusive: 0`. With another manifest or fewer months, the eleven checks against fixed totals become inconclusive, and the comparison with the files still decides. The JSON in the `results` Volume has the details. |
| `write_report` | The page between the `answers.md` markers. Its first lines warn about low passenger coverage, a jump in the average charge, probable duplicate records, declared days that the files miss, a month whose records per day move away from TLC's trips per day, files that changed at the source, a manifest that is not the reviewed one, and a new month that TLC has published. The limits are in [sdp.json](../config/sdp.json). |
| `publish_gold`, only in `dev` | `publication` has the number, the trips and the months, and says whether the run copied Gold or found the same rows. The last lines list the publications that can be approved again. When a copy differs from the files, the check names the month and both values. |

To repeat one step, run `databricks bundle run sdp_workflow --only <task>`.

Every Python task prints a code identity, computed from the files that Databricks received. It covers [what the jobs run](../src/sdp/identity.py): `databricks.yml`, `config/`, `src/`, `validation/` and the files of the report in `analysis/`. A new study or a new test does not change it. The job of the tests prints a second identity, over `tests/` alone. To compute the first one from a checkout, run `PYTHONPATH=src python -c "from sdp.identity import print_code_identity; print_code_identity('.')"`.

## Add a month

TLC publishes each file [about two months later](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).

1. `python -m sdp.propose 2026-11` downloads the file, compares it with the [schema contract](architecture.md#schemas-that-changed) and adds its hash, size, rows and ETag to the [manifest](../config/manifest.json) as `pending`.
2. Review the content, and not only the line. Run the [checks of the study](../analysis/app_trips.md) on the new month. The files of July to October 2026 had the right schema and [probable duplicates](../analysis/app_trips.md#is-any-ride-counted-twice). Then change `pending` to `approved`, and move the end of the window in [sdp.json](../config/sdp.json) one month forward.
3. Copy TLC's trips per day of that month, for both services, from its [monthly report](https://www.nyc.gov/assets/tlc/downloads/csv/data_reports_monthly.csv) to [tlc_indicators.csv](../config/tlc_indicators.csv). Without them, the report of the job says that nothing outside the files counts the month.
4. Deploy and run the job. Only the new file is downloaded and loaded.
5. Compute the new fixed totals with `python -m analysis.reproduce --references` and copy them to [reference.py](../validation/reference.py).

**If the schema changed,** step 1 stops and names the column. Decide what it means, add a contract to [contracts.py](../src/sdp/contracts.py) and the column to [bronze.py](../src/sdp/bronze.py), and describe the delivered file in the [test fixtures](../tests/conftest.py). Silver and Gold then have a new definition, and their next refresh is a full one.

## Read Gold and go back

In `dev`, the last task of the yellow job publishes Gold. [The first time](evidence/README.md#gold-published-after-the-comparison) took 63 seconds. Consumers read `public_trips` and `public_monthly_trips`. Both show the last approved publication, and each row has its number, the start of the run that copied it, in milliseconds.

- **Several queries on the same rows:** read the number once, and filter `public_trips_by_publication` and `public_monthly_trips_by_publication` by it. They hold the last three publications, so never read them without that filter.
- **Go back:** take the number from the log of `publish_gold`, which lists the publications that are still there, and make it public again. No trip is copied. [In a drill](evidence/README.md#gold-published-after-the-comparison) it took 32 seconds.

```bash
databricks bundle run sdp_workflow --only publish_gold --params publication=<number> --profile <profile>
```

The next full run publishes Gold again. To stay with an earlier file, [restore its manifest entry](#correct-a-file-and-go-back) too.

## Green taxis, a candidate in dev

The green job is apart from everything above. It has its own schema, landing folder, manifest, pipeline and checkpoints, and only the `dev` target deploys it. [What its runs did](evidence/README.md#green-taxis-and-the-comparison-of-both-services).

1. **Run the yellow job first,** and wait for it to end. The comparison needs its tables, and Free Edition runs one pipeline at a time.
2. `databricks bundle run green_workflow --profile <profile>` verifies the files, refreshes the green tables and publishes [`service_months`](architecture.md#the-comparison-of-both-services).

| Event | `service_months` afterwards | Yellow tables |
| --- | --- | --- |
| A green file is pending, missing or changed | The last one that passed. Before the first success there is no table | Not touched |
| The green validation fails | The same | Not touched |
| The yellow tables hold another version than the manifest, as in a [drill](#correct-a-file-and-go-back) | The same. The message names the file | Not touched |
| Spark and DuckDB count a file differently | The same. The message names the file and the month, and the JSON in the green `results` Volume has the counts | Not touched |
| `daily_volume` is older than Silver in one of the services | The same. The message names the month and both counts. Run the job of that service again | Not touched |
| A provider went quiet on a day that nobody declared | The same. The message names [the day, the provider and both levels](#when-the-comparison-names-a-quiet-day) | Not touched |
| A file with a declared gap was corrected, and nobody [measured the gap again](#correct-a-file-and-go-back) | The same. The message names the file | Not touched |
| An older run ends after a newer one | The newer one. The older run fails and says so | Not touched |

Most of the time goes to the last task, which reads the yellow files again, 2.9 GB. To repeat it alone, add `--only publish_comparison`. Its log also names the months whose trips per day moved more than 1.5 points away from TLC's [monthly report](https://www.nyc.gov/assets/tlc/downloads/csv/data_reports_monthly.csv). Somebody has to look at them, and nothing stops.

A new month needs the same steps as for yellow taxis, with `python -m sdp.propose 2026-11 --service green` and the window in [green.json](../config/green.json). To go back, restore the earlier manifest entry with `"use_retained_copy": true` and run the job.

### When the comparison names a quiet day

The message looks like this: `yellow provider 1 on 2023-09-22: 0% of its usual trips, and the other service had 97% of its own`. The tables are equal to the files, so loading them again changes nothing.

1. **Look at both services.** Query `daily_volume` in both schemas, a week before and a week after the day. It shows which types of fare stopped, and whether the other providers went on.
2. **Compare with a count that does not come from the files.** TLC's [monthly report](https://www.nyc.gov/assets/tlc/downloads/csv/data_reports_monthly.csv) has the trips per day of each service. Divide the records of the month by its days, and see whether the two are further apart than in the months around it.
3. **Declare it or refuse the file.** If the trips are missing, add the gap to [known_gaps.json](../config/known_gaps.json), with its hours, its providers, an estimate of what is missing and the page that shows it. After a review and a deployment, the next run publishes the month and counts the day in `days_with_gap`. To wait for another file, undo the change that approved this one, as in [going back](#correct-a-file-and-go-back), and run both jobs.

**If no trip is missing, neither one is right.** A provider can close, start with many taxis at once, or pass its taxis to another one. The rule names a week of such days, and names it again in every later run. Then [the rule](../src/sdp/completeness.py) needs an exception with its evidence, reviewed like any other change. Until then readers keep the last comparison.

Never declare a gap only to make the run pass. Consumers read the list as what is known to be missing.

## Correct a file and go back

When TLC replaces a file, its ETag changes. The next run downloads it, finds another hash, records the rejection in `rejection_log` and stops. Gold keeps the approved version.

- **To accept the correction,** compare the rows and totals, then change the size, hash, rows and ETag in the manifest. If [known_gaps.json](../config/known_gaps.json) has a gap in that file, measure it again in the same change. A test fails until then. Bronze keeps both versions, and Silver drops the replaced one.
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
| A provider went quiet on a day that nobody declared | The new result, which is equal to the files. This job does not see it. The green one [stops at that day](#when-the-comparison-names-a-quiet-day) and keeps the last comparison | Runs |
| A file with a declared gap was corrected, and nobody [measured the gap again](#correct-a-file-and-go-back) | The new result. In `dev` the public views keep the last approved one, and the message names the file | Runs, without the old estimate |
| The publication of Gold fails, in `dev` | The new result, which passed the comparison. The public views keep the last approved one | Runs |
| The event log is late or incomplete | Possibly current | Blocks |

**Nothing blocks a direct query of Gold.** Silver is published before the validation, and Gold before the comparison with the files. In `dev`, the [public views](#read-gold-and-go-back) keep the last approved publication in every case above. In `prod`, consumers who need the comparison should read the report, or wait for the job to finish. There is no transaction across tables in a pipeline update, and the event log is delivered on a [best-effort basis](https://docs.databricks.com/aws/en/ldp/monitor-event-logs).

## Local tests

Use Python 3.12. Most tests need no Spark:

```bash
python -m pip install -r requirements.txt
python -m pytest -q -m "not spark"
```

The Spark tests need Linux or WSL, Java 21 with `JAVA_HOME`, and access to Maven on the first run. `python -m pytest -q -rs` runs everything and says what it skips. Two end-to-end tests need the test pipeline on Databricks. Each update of that pipeline drops the tables of earlier tests, because Free Edition allows 100 in a schema.

Some tests read the real files when they are in `data/`. `python -m analysis.reproduce` downloads the yellow ones, 2.9 GB, and `python -m analysis.green` the green ones, 61 MB. One of these tests takes a real yellow file of each schema through every layer in local Spark, and another one does it with all the green files.

One test runs the [pipeline module](../src/sdp/pipeline.py) itself on the [declarative pipelines of open-source Spark](https://spark.apache.org/docs/latest/declarative-pipelines-programming-guide.html), with Delta tables and streaming checkpoints. A [small adapter](../tests/open_source_pipeline.py) supplies expectations and a file stream in place of Auto Loader. It needs an extra:

```bash
python -m pip install -e ".[dev,pipelines]"
python -m pytest -q tests/test_open_source_pipeline.py
```

The [checks workflow](../.github/workflows/checks.yml) runs all of them without secrets, a workspace or TLC downloads.
