# NYC Taxi Lakehouse

**Which shifts should a fleet operator study before moving taxis into Midtown Center?**

On **107 of 108 weekdays** from January through May 2023, yellow taxi drop-offs outnumbered pickups in Midtown Center in the morning. Pickups outnumbered drop-offs that same evening. The pattern held on **42 of 43 weekdays** in May and June 2026.

**Measure passenger waits and empty miles on weekday evenings first.** Compare weekends separately. Trip records alone cannot tell us whether moving taxis would help.

[![Days when the taxi flow reversed in Midtown Center. January to May 2023: 107 of 108 weekdays and 14 of 43 weekend days. December 2024 and January 2025: 45 of 45 weekdays and 13 of 17 weekend days. May and June 2026: 42 of 43 weekdays and 11 of 18 weekend days. The only weekday exceptions were Memorial Day in 2023 and in 2026.](docs/midtown-reversals.svg)](analysis/midtown.md#the-daily-evidence)

Weekends vary too much for one rule. Each event uses its own New York time in zone 161, 07:00–10:00 and 19:00–22:00, end times excluded. This exploratory DuckDB analysis reads the three samples separately from TLC files. The five-column Gold table omits zone IDs.

[Check the counts and exceptions](analysis/midtown.md#the-daily-evidence) · [Read the SQL](analysis/midtown.sql) · [Reproduce locally](analysis/midtown.md#reproduce-the-counts) · [See why staging blocked January 2025](docs/operations.md#reproduce-the-schema-change)

## Lakehouse design

A **Spark Declarative Pipelines (SDP)** project on Databricks that turns five monthly NYC Yellow Taxi files into a queryable Delta Lake dataset. It covers **16,186,282 trips** with pickups from January through May 2023.

**The problem.** Suppose TLC republishes the April file with a corrected March trip. The right month must change, trips that look identical must survive, and consumers must not read a stale result as current.

**The decision.** The unit of replacement is a reviewed file version, identified by its SHA-256. Trips are never deduplicated, and each one counts in its local pickup month.

**What it is worth.** 333 trips sit in another month's file. A `DISTINCT` on the published columns would discard 137 trips and US$ 2,388.01.

**[See it run in under a minute on synthetic data](docs/demo.md)**, without a Databricks account: load, correction, rollback, replay and a rejected file.

[Pipeline](src/sdp/pipeline.py) · [Data exploration](analysis/exploration.md) · [Results](analysis/answers.md) · [Run locally](#reproduce-the-results-locally) · [Decisions](docs/decisions.md) · [Operations](docs/operations.md) · [Experiments](docs/experiments.md)

## Architecture

[![A Databricks job verifies NYC TLC files in a Unity Catalog volume. Auto Loader appends to Bronze. Silver selects approved versions and filters pickup time. Gold reconciles the results before publication.](docs/architecture.svg)](docs/architecture.svg)

[Full-size diagram](docs/architecture.svg) · [Editable source](docs/architecture.drawio) · [Databricks bundle](databricks.yml)

The `sdp_workflow` job has two tasks. [Python](src/landing.py) downloads the [TLC files](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) and verifies their size, SHA-256 and Parquet schema. Only successful staging starts the [declarative pipeline](src/sdp/pipeline.py).

| Layer | Responsibility | Failure or replay behavior |
| --- | --- | --- |
| Landing | Store each approved file under its name and content hash. | New versions must include all 19 source columns. See [why January 2025 is blocked](docs/operations.md#reproduce-the-schema-change) and [how historical replay works](docs/operations.md#source-schema-and-replay). |
| Bronze | Append the normalized records and their source identity through Auto Loader. | Each staged version has a stable flow name and checkpoint. Superseded versions stay available. |
| Silver | Select the [approved versions](config/manifest.json) and filter by local pickup time. | A corrected April file can change March totals. Fractional passenger counts block conversion to integers. |
| Gold | Expose five consumer columns in `gold_trips` and monthly totals by request channel in `gold_monthly_trips`. | Each query reruns [seven validation rules](src/sdp/quality.py) before releasing its result. |

### Why these decisions?

**File identity and trip identity are different.** The five Gold columns contain 137 pairs of identical rows that differ in other source fields. A `DISTINCT` would discard $2,388.01 in reported charges. The pipeline handles replay at the file-version level and preserves the [original multiplicity](analysis/exploration.md#6-trip-identity-and-duplicates).

**Pickup time determines the business period.** The April file includes 41 March pickups. Across the dataset, 333 in-range trips belong to a different month than the file label. The pipeline keeps the source file for traceability and uses `TIMESTAMP_NTZ` for the New York wall clock.

**Gold checks its own inputs.** A failed refresh can leave an earlier validation result visible. The [publication check](src/sdp/quality.py) also runs inside Gold, including when Silver is empty. This adds work. In an earlier replay, Silver skipped processing while validation and Gold recomputed. [Tests](tests/test_sdp.py) cover missing versions, duplicate loads and mismatched sums.

**Why SDP here?** The static report alone would not justify it. [DuckDB is enough for that](docs/decisions.md#would-duckdb-be-enough). SDP serves a table that is corrected after publication, with managed checkpoints, a declared dependency graph and an event log to trace failures. One flow per version is manageable for this snapshot but grows with the file count. SDP is the only workflow. An earlier batch version was removed because it reused the same transformations, so comparing the two could not reveal a shared error, while it doubled the jobs and code to maintain. The [acceptance job](validation/check_acceptance.py) now compares every Gold row with the approved source files instead. The [DuckDB report](analysis/reproduce.py) calculates the metrics from the source files without Spark.

### Code layout

Each module has one responsibility, and the transformations are functions from DataFrame to DataFrame that can be tested without a managed pipeline.

| Module | Responsibility |
| --- | --- |
| [config.py](src/sdp/config.py) | Load and validate the settings and the approved manifest. |
| [landing.py](src/landing.py), [versions.py](src/sdp/versions.py) | Store verified files, then match them to the approved versions. |
| [bronze.py](src/sdp/bronze.py), [silver.py](src/sdp/silver.py), [gold.py](src/sdp/gold.py) | Hold the schema and transformation of one layer each. |
| [quality.py](src/sdp/quality.py), [guards.py](src/sdp/guards.py) | Reconcile the layers and stop an invalid result. |
| [pipeline.py](src/sdp/pipeline.py) | Declare the tables and connect the modules. |
| [monitoring.py](src/sdp/monitoring.py) | Decide whether Gold can be reported and list source files that await a review. |

### What a consumer can rely on

`gold_trips` has one row for each trip in the five approved files with a pickup from January 1, 2023 inclusive to June 1, 2023 exclusive, in local New York time. Some trips arrive in a neighboring month's file. TLC's June 2023 file has [19 more pickups from May 31](analysis/exploration.md#3-file-month-and-pickup-month), worth US$ 738.36, that this table does not include. The December 2022 file was not examined.

| Column | Type | Meaning |
| --- | --- | --- |
| `VendorID` | `BIGINT` | Technology provider code. |
| `passenger_count` | `BIGINT` | As recorded. `NULL` is missing, and zero can also mean missing. |
| `total_amount` | `DOUBLE` | Charge in US dollars, including negative records. `NULL` would be a missing charge, and the current files have none. Cast to `DECIMAL` before summing. |
| `tpep_pickup_datetime` | `TIMESTAMP_NTZ` | Local wall clock. Defines the month and hour. |
| `tpep_dropoff_datetime` | `TIMESTAMP_NTZ` | Local wall clock. Can precede the pickup in the source. |

`gold_monthly_trips` counts the same trips, with one row per pickup month and channel. It shows [how many trips were requested in an app](analysis/app_trips.md) and how many have no usable passenger count.

| Column | Type | Meaning |
| --- | --- | --- |
| `pickup_month` | `STRING` | Local pickup month, as `YYYY-MM`. |
| `channel` | `STRING` | `flex_fare` for `payment_type = 0`, an upfront price requested in an app. `other` for every other trip. |
| `trips` | `BIGINT` | Trip records, including repeated rows and negative charges. |
| `total_amount` | `DECIMAL(38,6)` | Sum of the charges, each converted to `DECIMAL` before adding. |
| `trips_without_passenger_count` | `BIGINT` | Trips whose `passenger_count` is `NULL` or zero. The occupancy metric leaves them out. |

Identical rows are legitimate. After a failed refresh, we expect direct queries to return the last published Gold. This version still needs a Databricks run to confirm that behavior. Only the [acceptance](validation/check_acceptance.py) and [report](analysis/run_analysis.py) jobs check the published versions against the manifest. The report shows the last refresh time and flags changed source files recorded in the rejection log. See [what each failure leaves behind](docs/operations.md#what-each-failure-leaves-behind).

## What the data shows

[![Average monthly charges and passengers per eligible trip by pickup hour. Open the reference report for all values.](docs/trip-metrics.svg)](analysis/answers.md)

- **Charges** averaged **$90,120,269.65 per month**, weighting the five monthly totals equally. The [TLC dictionary](https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf) defines `total_amount` as the amount charged to passengers. Cash tips are excluded.
- **Passenger volume** peaked at **18:00** in May, with **10,722.35 recorded passengers per day** in that hour. The denominator is all 31 calendar days.
- **Occupancy** peaked at **02:00**, with **1.4541 passengers per eligible trip**. Counts were positive on 95.40% of May trips. Dropping trips with zero reported passengers from Gold would remove **$1,534,041.40** in May charges.

[SQL](analysis/answers.sql) · [PySpark](analysis/answers.py) · [All 24 hours and monthly totals](analysis/answers.md)

## Reproduce the results locally

From the project root, use a Python 3.12 virtual environment. The report requires only DuckDB.

```bash
python -m pip install duckdb==1.5.5
python -m analysis.reproduce
python -m analysis.midtown reference
```

The first run downloads about 264 MB into `data/`. Each run verifies the file hashes, runs the report SQL on the Parquets and compares all three tables against the [reference results](analysis/answers.md) at displayed precision. Open `results/local-answers.md`. The local report works offline once the verified files are cached.

## Run on Databricks

Review the [workspace requirements and cost boundaries](docs/operations.md#environment) before deploying. Replace `<profile>` with your Databricks CLI profile. Run each step after the previous one succeeds.

```bash
databricks bundle validate --strict --profile <profile>
databricks bundle deploy --profile <profile>
databricks bundle run sdp_workflow --profile <profile>
databricks bundle run sdp_checks --profile <profile>
databricks bundle run analysis --profile <profile>
```

The [analysis job](analysis/run_analysis.py) compares SQL with PySpark and prints the report in the `analyze_trips` task log. Before reading Gold, it requires the latest SDP update to have refreshed Gold and its validation, using the versions the manifest approves now. It checks for the same update again after the queries. For a failed run, start with the [diagnostic query](validation/diagnose_sdp.sql) and [recovery steps](docs/operations.md#diagnose-a-failed-refresh).

## Verification and next experiments

```bash
python -m pip install -r requirements.txt
python -m pytest -q -m "not spark"
```

The [checks workflow](.github/workflows/checks.yml) runs these tests and the local Spark scenarios on pull requests. It uses no secrets, workspace or TLC download.

To run the [SDP transformations on the five cached files](tests/test_sdp_snapshot.py), use Linux or WSL with Java 21 and the [Spark test setup](docs/operations.md#local-tests).

```bash
python -m pytest -q tests/test_sdp_snapshot.py tests/test_monitoring.py
```

This check uses file reads and a synthetic event log. Auto Loader and managed refreshes require Databricks.

The [test suite](tests/) exercises file integrity, schema compatibility, replay, correction and publication failures. [Validation history](docs/operations.md#validation-history) separates local checks from prior managed runs. The [experiment plan](docs/experiments.md) starts with measuring Gold recomputation and reducing the number of Auto Loader flows. No cost savings have been measured.

### Development notes

AI assistants contributed to implementation, test design, analysis and documentation. The repository includes the input manifest, executable checks and known limitations so reviewers can verify the results.
