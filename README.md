# NYC Taxi Lakehouse

A lakehouse for New York's yellow taxi records, [run and checked on **Databricks**](docs/evidence/README.md) with **Spark Declarative Pipelines**, **Auto Loader**, **Delta Lake** and **Unity Catalog**. It turns five monthly files into tables with **16,186,282 trips**. When a file turns out to be wrong, it can be corrected or rolled back without losing a trip.

[![Checks](https://github.com/Vinicius-Cerqueira/nyc-taxi-lakehouse/actions/workflows/checks.yml/badge.svg?branch=main)](https://github.com/Vinicius-Cerqueira/nyc-taxi-lakehouse/actions/workflows/checks.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-2ea44f)](LICENSE)
![Python 3.12](https://img.shields.io/badge/Python-3.12-3776ab)
![Spark 4.2](https://img.shields.io/badge/Spark-4.2-e25a1c)

## The finding

New York's yellow taxis recorded **17.1% more trips** in the first half of 2026 than in the first half of 2023. Without Flex Fare, the upfront-price trips requested in an app, they recorded **10.3% fewer**.

[![New York yellow taxi trips, first half of 2026 against first half of 2023. All trips rose 17.1%, from 19.5 to 22.8 million. App trips went from 0.5 to 5.8 million. All other trips fell 10.3%, from 19.0 to 17.0 million.](docs/app-trips.svg)](analysis/app_trips.md)

DuckDB counts these trips straight from the public files of the city's Taxi and Limousine Commission (TLC). The lakehouse answers the same question for the five months it holds. In its `gold_monthly_trips` table, app trips go from 2.34% of January 2023 to 2.90% of May.

App trips also arrive without a passenger count. By June 2026 only 73.3% of the trips had a count above zero, down from 95.4% in May 2023, and no schema check would notice. The report job now warns about it. [Sources, limits and the double-counting test](analysis/app_trips.md).

## Architecture

[![A Databricks job verifies NYC TLC files in a Unity Catalog volume. Auto Loader appends to Bronze. Silver selects approved versions and filters pickup time. Two Gold tables reconcile the results before publication.](docs/architecture.svg)](docs/architecture.svg)

[Layers, modules and table contracts](docs/architecture.md) · [Pipeline code](src/sdp/pipeline.py) · [Databricks bundle](databricks.yml)

**The same graph on Databricks**, with the rows that each flow wrote. [Results, logs and limits of the run](docs/evidence/README.md).

[![First load on Databricks, December 31, 2026. The job verified the TLC files and refreshed the tables. Five Auto Loader flows wrote 16,186,386 rows to Bronze. Silver and Gold have 16,186,282 trips, the monthly Gold table has ten rows, and the seven validation rules passed.](docs/evidence/first-load.svg)](docs/evidence/README.md)

## What makes it hard

- **The file version is the unit of correction.** TLC publishes whole files and no trip ID. A reviewed SHA-256 decides which version Silver reads. Bronze keeps the others, so restoring an approval restores the tables. A corrected April file can change March, because 333 trips sit in another month's file.
- **Trips are never deduplicated.** 137 pairs of trips look identical in Gold and differ in other source fields. A `DISTINCT` would drop US$ 2,388.01 in charges.
- **Gold checks its own input.** After a failed refresh, an old validation result can stay visible. Each Gold table reruns [seven rules](src/sdp/quality.py) inside its own query and publishes nothing if one fails.

An [acceptance job](validation/check_acceptance.py) then compares every Gold row with the source files. In the [Databricks run of December 31, 2026](docs/evidence/README.md), at commit `a7cabc4`, it found no difference. [Each decision, its cost and when to revisit it](docs/decisions.md).

## Run it

**The finding**, with Python 3.12 and DuckDB. It took 23 seconds here and saves nothing.

```bash
python -m pip install duckdb==1.5.5 && python -m analysis.app_trips
```

**A correction, a rollback and a rejected file**, in local Spark on synthetic data. It took 75 seconds here, after a first download of about 615 MB. It needs Linux or WSL and Java 21, or [GitHub Codespaces](https://codespaces.new/Vinicius-Cerqueira/nyc-taxi-lakehouse) with nothing to install. No Databricks account.

```bash
python -m pip install -r requirements.txt && python -m pytest -q -s tests/test_scenarios.py -k "replay or correction or incompatible" 2>/dev/null
```

[![Output of the demonstration. The March total goes from US$ 40 to US$ 42 after the correction and back to US$ 40 after the rollback. A file without VendorID is rejected.](docs/demo.svg)](docs/demo.md)

[What the demonstration shows](docs/demo.md) · [Reproduce the published answers](analysis/answers.md#reproduce-these-results) · [Deploy to Databricks](docs/operations.md#run-on-databricks)

## Limits

- **It ran on Databricks only in `dev`, on Free Edition.** On December 31, 2026 the first load, the acceptance checks and a replay passed at commit `a7cabc4`. The failure tests passed at `085234e`, after [one fix](docs/evidence/README.md#what-failed-on-the-way). The `prod` target and an account without admin rights have not been tried. [Results and logs](docs/evidence/README.md) · [What was checked, and when](docs/operations.md#validation-history).
- **The tables stop in May 2023.** Files from 2025 on have a new column, and [staging blocks them](docs/operations.md#reproduce-the-schema-change) until someone reviews the schema.
- **No saving has been measured.** DuckDB would be enough for a static report. [When this pipeline earns its cost](docs/decisions.md#would-duckdb-be-enough).

## Read more

[Answers for January to May 2023](analysis/answers.md) · [Data exploration](analysis/exploration.md) · [When taxi flow reverses in Midtown](analysis/midtown.md) · [Operations](docs/operations.md) · [Planned experiments](docs/experiments.md)

AI assistants contributed to implementation, test design, analysis and documentation. The repository includes the input manifest, executable checks and known limitations so reviewers can verify the results.
