# Architecture

[Overview](../README.md) · [Decisions](decisions.md) · [Operations](operations.md) · [Editable diagram](architecture.drawio) · [Databricks bundle](../databricks.yml)

[![A Databricks job verifies NYC TLC files in a Unity Catalog volume. Auto Loader appends to Bronze. Silver selects approved versions and filters pickup time. Two Gold tables reconcile the results before publication.](architecture.svg)](architecture.svg)

The `sdp_workflow` job has two tasks. [Python](../src/sdp/landing.py) downloads the [TLC files](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) and verifies their size, SHA-256 and Parquet schema. Only successful staging starts the [declarative pipeline](../src/sdp/pipeline.py).

## Layers

| Layer | Responsibility | Failure or replay behavior |
| --- | --- | --- |
| Landing | Store each approved file under its name and content hash. | New versions must include all 19 source columns. See [why January 2025 is blocked](operations.md#reproduce-the-schema-change) and [how historical replay works](operations.md#source-schema-and-replay). |
| Bronze | Append the normalized records and their source identity through Auto Loader. | Each staged version has a stable flow name and checkpoint. Superseded versions stay available. |
| Silver | Select the [approved versions](../config/manifest.json) and filter by local pickup time. | A corrected April file can change March totals. Fractional passenger counts block conversion to integers. |
| Gold | Expose five consumer columns in `gold_trips` and monthly totals by request channel in `gold_monthly_trips`. | Each query reruns [seven validation rules](../src/sdp/quality.py) before releasing its result. |

## What a consumer can rely on

`gold_trips` has one row for each trip in the five approved files with a pickup from January 1, 2023 inclusive to June 1, 2023 exclusive, in local New York time. Some trips arrive in a neighboring month's file. TLC's June 2023 file has [19 more pickups from May 31](../analysis/exploration.md#3-file-month-and-pickup-month), worth US$ 738.36, that this table does not include. The December 2022 file was not examined.

| Column | Type | Meaning |
| --- | --- | --- |
| `VendorID` | `BIGINT` | Technology provider code. |
| `passenger_count` | `BIGINT` | As recorded. `NULL` is missing, and zero can also mean missing. |
| `total_amount` | `DOUBLE` | Charge in US dollars, including negative records. `NULL` would be a missing charge, and the current files have none. Cast to `DECIMAL` before summing. |
| `tpep_pickup_datetime` | `TIMESTAMP_NTZ` | Local wall clock. Defines the month and hour. |
| `tpep_dropoff_datetime` | `TIMESTAMP_NTZ` | Local wall clock. Can precede the pickup in the source. |

`gold_monthly_trips` counts the same trips, with one row per pickup month and channel. It shows [how many trips were requested in an app](../analysis/app_trips.md) and how many have no usable passenger count.

| Column | Type | Meaning |
| --- | --- | --- |
| `pickup_month` | `STRING` | Local pickup month, as `YYYY-MM`. |
| `channel` | `STRING` | `flex_fare` for `payment_type = 0`, an upfront price requested in an app. `other` for every other trip. |
| `trips` | `BIGINT` | Trip records, including repeated rows and negative charges. |
| `total_amount` | `DECIMAL(38,6)` | Sum of the charges, each converted to `DECIMAL` before adding. |
| `trips_without_passenger_count` | `BIGINT` | Trips whose `passenger_count` is `NULL` or zero. The occupancy metric leaves them out. |

Identical rows are legitimate. After a failed refresh, direct queries still return the last published Gold. The [Databricks run of December 31, 2026](evidence/README.md) confirmed that behavior at commit `085234e`. Only the [acceptance](../validation/check_acceptance.py) and [report](../analysis/run_analysis.py) jobs check the published versions against the manifest. The report shows the last refresh time and flags changed source files recorded in the rejection log. See [what each failure leaves behind](operations.md#what-each-failure-leaves-behind).

## Code layout

Each module has one responsibility, and the transformations are functions from DataFrame to DataFrame that can be tested without a managed pipeline.

| Module | Responsibility |
| --- | --- |
| [run_task.py](../src/run_task.py), [staging.py](../src/sdp/staging.py) | Start each job task by file path, then stage the approved files. |
| [config.py](../src/sdp/config.py) | Load and validate the settings and the approved manifest. |
| [landing.py](../src/sdp/landing.py), [versions.py](../src/sdp/versions.py) | Store verified files, then match them to the approved versions. |
| [bronze.py](../src/sdp/bronze.py), [silver.py](../src/sdp/silver.py), [gold.py](../src/sdp/gold.py) | Hold the schema and transformation of one layer each. |
| [quality.py](../src/sdp/quality.py), [guards.py](../src/sdp/guards.py) | Reconcile the layers and stop an invalid result. |
| [pipeline.py](../src/sdp/pipeline.py) | Declare the tables and connect the modules. |
| [monitoring.py](../src/sdp/monitoring.py) | Decide whether Gold can be reported and list source files that await a review. |
| [check_acceptance.py](../validation/check_acceptance.py), [run_analysis.py](../analysis/run_analysis.py) | Compare the published tables with the source files, then report the answers. |

`pip install -e .` installs the three packages, `sdp`, `analysis` and `validation`, with DuckDB. The `dev` extra adds Spark, Delta and the test tools at the versions in [pyproject.toml](../pyproject.toml). Databricks installs nothing from the project. Its jobs start [one file](../src/run_task.py) that puts the deployed folder on the import path.
