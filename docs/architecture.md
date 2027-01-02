# Architecture

[Overview](../README.md) · [Decisions](decisions.md) · [Operations](operations.md) · [Databricks run](evidence/README.md) · [Databricks bundle](../databricks.yml)

```mermaid
flowchart LR
    tlc[("TLC files")] -- "verify_files" --> landing["<b>Landing</b><br/>one folder per schema"]
    landing -- "4 Auto Loader streams" --> bronze["<b>bronze_trips</b><br/>every file version"]
    bronze --> silver["<b>silver_trips</b><br/>current versions"]
    replaced["replaced_files"] --> silver
    bronze & silver & approved["approved_files"] --> validation["<b>batch_validation</b><br/>10 rules per file"]
    silver --> daily["<b>daily_volume</b><br/>trips by day and provider"]
    silver & validation --> gold["<b>gold_trips</b><br/>one row per record"]
    silver & validation --> monthly["<b>gold_monthly_trips</b><br/>by month and type of fare"]
    gold & monthly -- "compare_with_files" --> tlc
    gold & monthly -. "publish_gold, in dev" .-> public["<b>public_trips</b><br/><b>public_monthly_trips</b><br/>the last approved publication"]
```

One job, `sdp_workflow`, runs four tasks in order, and a fifth one in `dev`. Each one needs the comparison or the task before it to succeed.

| Task | What it does | If it fails |
| --- | --- | --- |
| `verify_files` | [Python](../src/sdp/landing.py) compares each TLC file with the approved size, SHA-256 and schema, stores new versions and [publishes two small tables](../src/sdp/approvals.py), the approved versions and the replaced ones. | Nothing is published. The message names the file and the column or hash. |
| `refresh_tables` | The [declarative pipeline](../src/sdp/pipeline.py) loads the new files and refreshes Silver, the validation, the trips of each day and both Gold tables. | Gold keeps its previous rows. |
| `compare_with_files` | The [acceptance](../validation/check_acceptance.py) reads the source files again, without pipeline code, and compares every published trip. | The report does not run. Anyone in `failure_emails` gets an email. |
| `write_report` | The [report](../analysis/run_analysis.py) answers the questions from Gold and warns when the data changes its meaning. It also says when TLC has published a file that nobody has reviewed. | |
| `publish_gold`, only in `dev` | [Copies both Gold tables](../validation/publish_gold.py) if their rows changed, compares the copies with what the comparison read from the files, and makes them public with one inserted row. | The public views keep the last approved publication. |

## Layers

| Layer | Responsibility | How a replay, a new month or a correction reaches it |
| --- | --- | --- |
| Landing | Keep each approved version under its schema, name and content hash. | The server's ETag says whether a file changed. Only a changed or new file is downloaded. |
| Bronze | Append every file version through Auto Loader, in one schema, with its name and hash. | One stream per schema finds the new files. Older versions stay. |
| Silver | Keep the trips of the current file versions, from the first published day on. | It leaves out the versions in `replaced_files`. A new month does not touch that table, so only the new rows are read. |
| Validation | Reconcile Parquet, Bronze and Silver per file version with [ten rules](../src/sdp/quality.py). It is the only step that can reject a file. | One aggregate over the three tables. Only the changed versions are computed again. |
| Daily volume | Count the trips of each provider by day and type of fare, in `daily_volume`. It rejects nothing. The [comparison of both services](#the-comparison-of-both-services) looks there for days that the source lost. | One aggregate over Silver, refreshed like the validation. |
| Gold | One row per trip in `gold_trips`, and monthly totals by type of fare in `gold_monthly_trips`. | Each query first checks that its Silver rows are the ones that were validated. |

The files of one schema share a folder, and each folder has one stream. A new month goes into a folder that already exists. Only a new schema adds a stream:

```text
landing/
  schema_2022-12/   2 files
  schema_2023-02/  23 files
  schema_2025-01/  17 files
  schema_2026-06/   5 files
    yellow_tripdata_2026-10/
      sha256_<hash>/yellow_tripdata_2026-10.parquet
```

Every view reads only Delta tables with row tracking. When none of them changed, Databricks skips them all. [What each refresh cost](evidence/README.md).

## Schemas that changed

TLC changed its files three times in these 47 files. Each schema is a [contract](../src/sdp/contracts.py) that a person approved, in force from the file of one month on. The month in the file name decides, because files also hold trips of the months next to them.

| From the file of | Columns | What changed |
| --- | ---: | --- |
| December 2022 | 19 | Passenger counts and rate codes are `DOUBLE`. |
| February 2023 | 19 | They became integers, some identifiers became narrower, and `airport_fee` became `Airport_fee`. |
| January 2025 | 20 | `cbd_congestion_fee`, the charge for entering Manhattan's congestion zone. |
| June 2026 | 21 | `request_source`, the app or call center that sent the request. |

**Green files changed in the same months and have other columns.** Their times are called `lpep_` instead of `tpep_`. They have `trip_type` and `ehail_fee`, and no airport fee. So the [contract](../src/sdp/contracts.py) depends on the service and the month, and the file name has both. A green file is never read with a yellow schema.

A file with a missing, new or retyped column stops in the first task until someone approves another contract. Bronze holds the union of all columns, and a field that did not exist yet is `NULL`. Auto Loader needs one stream for each contract, because Parquet cannot read a `BIGINT` column as `DOUBLE`.

## What a consumer can rely on

`gold_trips` has one row for each record with a pickup from January 1, 2023 on, in local New York time.

| Column | Type | Meaning |
| --- | --- | --- |
| `VendorID` | `BIGINT` | Technology provider code. |
| `tpep_pickup_datetime`, `tpep_dropoff_datetime` | `TIMESTAMP_NTZ` | Local wall clock. The pickup defines the month. The drop-off can come first in the source. |
| `PULocationID`, `DOLocationID` | `BIGINT` | TLC taxi zones. |
| `passenger_count` | `BIGINT` | As recorded. `NULL` is missing, and zero is as unusable as a missing count. |
| `trip_distance` | `DOUBLE` | Miles, as recorded. |
| `payment_type` | `BIGINT` | TLC code. Zero is Flex Fare. |
| `request_source` | `STRING` | App or call center, only from the June 2026 file on. |
| `total_amount` | `DOUBLE` | Charge in US dollars, including negative records. Cast to `DECIMAL` before summing. |

`gold_monthly_trips` has one row per pickup month and type of fare, for the same trips.

| Column | Type | Meaning |
| --- | --- | --- |
| `pickup_month` | `STRING` | Local pickup month, as `YYYY-MM`. |
| `fare_type` | `STRING` | `flex_fare` for a price agreed before the trip. `other` for everything else, which can include metered trips requested in an app. |
| `trips` | `BIGINT` | Trip records, including repeated rows and negative charges. |
| `rides` | `BIGINT` | Estimated rides. Records with the same provider, times, zones and distance in one file count as one ride, and it is `flex_fare` if any of them is. [What other rules would give](../analysis/ride_key.md). |
| `total_amount` | `DECIMAL(38,6)` | Sum of the charges, each converted to `DECIMAL` before adding. |
| `trips_with_passenger_count` | `BIGINT` | Trips with a count above zero. Divide by `trips` for the coverage. |
| `passengers` | `BIGINT` | Passengers of those trips only. |
| `trips_from_other_files` | `BIGINT` | Trips that TLC delivered in the file of another month. |
| `trips_recorded_twice` | `BIGINT` | Probable duplicate records: the ones after the first one of a ride, without the refunds. They are in the row of the ride's type of fare. |
| `amount_recorded_twice` | `DECIMAL(38,6)` | The charges of those records. The first record is the Flex Fare one, and then the one with the lowest charge. The files do not say which charge is right. |

**A month can still change after it is published.** Late trips came up to two files after their month. A file can also bring a few trips of the next month, which appear at once. The report names the months that can still change and leaves out the ones without a file.

**No record is deleted as a duplicate.** TLC publishes no trip ID. The [probable duplicates](../analysis/app_trips.md#is-any-ride-counted-twice) keep every record. A consumer chooses between `trips` and `rides`, and can take `amount_recorded_twice` from the charges.

**The file version is in Silver.** `silver_trips` has the name and hash of the file of each trip. Gold leaves them out.

**The two tables refresh in separate steps, and before the last comparison.** In `dev`, `publish_gold` adds two views for consumers, `public_trips` and `public_monthly_trips`. They have the same columns and the number of their `publication`, and both change at once, after the comparison. [The first publication](evidence/README.md#gold-published-after-the-comparison) took 63 seconds, and a run without news 42. [Why, and what stays open](decisions.md#gold-is-public-before-the-last-comparison). [How to read them and go back](operations.md#read-gold-and-go-back).

**A month can be short in the source.** `public_monthly_trips` has one more column, `days_with_gap`, a `BIGINT`. It counts the days on which TLC's files miss trips of that month and type of fare, and it is zero where nobody declared a gap. For September 2023 it is 4 in the row of `other`. Look at it before you compare two periods. `publish_gold` writes these numbers to a small table, `known_gap_months`, from the [reviewed list](../config/known_gaps.json). [Why the days are not filled in](decisions.md#a-file-can-be-faithful-and-the-source-incomplete).

**A checked table can still be wrong.** [What would still pass](what-would-pass.md) lists the wrong files and steps that no check sees.

## The comparison of both services

`service_months` puts yellow and green taxis side by side, with one row per service and pickup month. It is a candidate and exists only in `dev`. [What its runs did](evidence/README.md#green-taxis-and-the-comparison-of-both-services).

```mermaid
flowchart LR
    files[("Approved files<br/>of both services")] -- "two pipelines" --> silver["<b>silver_trips</b><br/>one table per service"]
    silver --> spark["Counts by file<br/>in Spark"]
    files --> duckdb["Counts by file<br/>in DuckDB"]
    spark & duckdb --> same{"Equal?"}
    silver --> daily["<b>daily_volume</b><br/>one view per service"]
    same -- "yes" --> quiet{"Every quiet day<br/>declared?"}
    daily --> quiet
    quiet -- "yes, in one commit" --> table["<b>service_months</b>"]
    same & quiet -- "no" --> keep["The last one stays"]
```

| Columns | Meaning |
| --- | --- |
| `service`, `pickup_month` | `yellow` or `green`, and the local pickup month as `YYYY-MM`. |
| `records` | Trip records. Divide every count below by this one, except where the table says otherwise. |
| `passenger_count_above_zero`, `_zero`, `_invalid`, `_missing` | What the passenger count says. `invalid` is below zero. The four add up to `records`. |
| `payment_type_flex_fare`, `_other_fare`, `_unknown`, `_missing` | Code 0, codes 1 to 6, any other code, and no code. The four add up to `records`. |
| `request_source_delivered`, `_known` | Records from files that have the field, and records with a known sender. Divide the second by the first. |
| `from_other_files` | Records that TLC delivered in the file of another month. |
| `can_still_change` | True while a file that may bring trips of this month has not been delivered. |
| `days_with_gap` | Days on which TLC's files miss trips of this service, from the [reviewed list](../config/known_gaps.json). The counts of that month are short. |

**A reader always gets the last comparison that passed, whole.** The [job](../validation/publish_service_months.py) counts the records of each file in Spark and again [in DuckDB](../validation/recount.py), with a fingerprint of the rows. It names every file and month that differs. The rows it checked are the rows it writes, in one commit of one Delta table. When a check fails it writes nothing, and before the first success there is no table. `python -m pytest -q tests/test_service_months.py -k reader` shows it on synthetic files: it corrects a file, loses a trip on the way and reads the table after every step.

**A day without trips is not a day that the source lost.** A storm moves both services. So the job looks for a day on which [one provider went quiet and the other service did not](decisions.md#a-file-can-be-faithful-and-the-source-incomplete). It stops there until somebody [declares the day or refuses the file](operations.md#when-the-comparison-names-a-quiet-day).

**A missing file is not a month without trips.** The job compares only the months that both services have. If one file of them is not approved, it stops and names the file.

**To use one version in several queries,** read `service_months VERSION AS OF <n>`. In the history of the table, which goes back one year, each version has a digest of its approved files for each service.

**It has no charges and no shares,** because [those cannot be compared](../analysis/green.md#what-can-be-compared). The rides of both services can, as [an estimate](../analysis/ride_key.md#green-taxis), and are not in the table. The green job only reads the yellow tables. If it fails, they stay as they are.

## Code layout

Each module has one responsibility, and the transformations are functions from DataFrame to DataFrame that can be tested without a managed pipeline.

| Module | Responsibility |
| --- | --- |
| [run_task.py](../src/run_task.py), [staging.py](../src/sdp/staging.py) | Start each job task by file path, then stage the approved files. |
| [contracts.py](../src/sdp/contracts.py), [services.py](../src/sdp/services.py), [config.py](../src/sdp/config.py) | Hold the approved schemas, what differs between yellow and green taxis, the settings and the approved manifests. |
| [propose.py](../src/sdp/propose.py), [landing.py](../src/sdp/landing.py), [approvals.py](../src/sdp/approvals.py) | Describe new files for a review, store verified versions and publish the approved ones. |
| [bronze.py](../src/sdp/bronze.py), [silver.py](../src/sdp/silver.py), [gold.py](../src/sdp/gold.py) | Hold the schema and transformation of one layer each. |
| [quality.py](../src/sdp/quality.py), [guards.py](../src/sdp/guards.py) | Reconcile the layers and stop an invalid result. |
| [completeness.py](../src/sdp/completeness.py), [gaps.py](../src/sdp/gaps.py) | Count the trips of each day, find the days on which one service went quiet alone, and read the reviewed list of known gaps. |
| [pipeline.py](../src/sdp/pipeline.py) | Declare the tables and connect the modules. |
| [monitoring.py](../src/sdp/monitoring.py) | Decide whether Gold can be reported and list source files that await a review. |
| [check_acceptance.py](../validation/check_acceptance.py), [drill.py](../validation/drill.py) | Compare the published tables with the source files, and prepare a recovery drill. |
| [publication.py](../src/sdp/publication.py), [publish_gold.py](../validation/publish_gold.py) | Copy Gold, approve a publication, go back to an earlier one, delete the old copies and publish the known gaps of each month. |
| [hvfhv.py](../src/sdp/hvfhv.py), [compare_uber_lyft.py](../validation/compare_uber_lyft.py) | The PySpark version of the [Uber and Lyft study](../analysis/uber_lyft.md), and its comparison with DuckDB. No pipeline imports them. |
| [service_months.py](../src/sdp/service_months.py), [recount.py](../validation/recount.py), [publish_service_months.py](../validation/publish_service_months.py) | Count both services by month, count the files again in DuckDB, and publish the comparison if both agree and every quiet day is declared. |

`pip install -e .` installs the three packages, `sdp`, `analysis` and `validation`, with DuckDB. The `dev` extra adds Spark, Delta and the test tools at the versions in [pyproject.toml](../pyproject.toml). Databricks installs nothing from the project. Its jobs start [one file](../src/run_task.py) that puts the deployed folder on the import path.
