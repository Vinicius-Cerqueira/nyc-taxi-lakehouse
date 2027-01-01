# NYC Taxi Lakehouse

Every New York yellow taxi trip since January 2023, **166 million records** from 47 monthly files, in a lakehouse on **Databricks** with **Spark Declarative Pipelines**, **Auto Loader**, **Delta Lake** and **Unity Catalog**. Silver ties each trip to the exact version of its file, so a wrong file can be corrected or rolled back. Every run compares Gold with the source.

[![Checks](https://github.com/Vinicius-Cerqueira/nyc-taxi-lakehouse/actions/workflows/checks.yml/badge.svg?branch=main)](https://github.com/Vinicius-Cerqueira/nyc-taxi-lakehouse/actions/workflows/checks.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-2ea44f)](LICENSE)
![Python 3.12](https://img.shields.io/badge/Python-3.12-3776ab)
![Spark 4.2](https://img.shields.io/badge/Spark-4.2-e25a1c)

## The finding

Did New York's yellow taxis grow? The same files say **+20.1%** or **−8.3%**. It depends on one cleaning step.

[![Did New York's yellow taxis grow? January to October, 2026 against 2023. Count every record: +20.1%. Count each ride once, without refunds and double records: +19.3%. Keep only the rows with a passenger count above zero, which Flex Fare trips never have: −8.3%.](docs/growth.svg)](analysis/answers.md)

All the growth is in Flex Fare, a price agreed before the ride, mostly in an app. In October 2026, 28.3% of the trip records came from requests in **Uber or Lyft**.

No column and no type gave this away. What the values mean changed three times, and the pipeline warns about each one:

| Since | What changed | What it breaks |
| --- | --- | --- |
| March 2024 | The records without a passenger count passed 10%. In October 2026 they are three in ten. | A routine filter turns growth into a fall. |
| December 2025 | The average charge of a Flex Fare trip went from US$ 15.03 to US$ 34.16 in one month. | Revenue is not comparable. |
| July 2026 | One provider sends some Flex Fare rides twice, as two different trips. | 387,200 rides and US$ 9.7 million count twice. |

[46 months of results](analysis/answers.md) · [The study, its sources and its limits](analysis/app_trips.md)

## When a file is wrong

TLC, the city's taxi commission, publishes one file per month. Its April 2023 file also holds 41 trips that began in March. **If that file is corrected, March has to change too, and there must be a way back.**

On Databricks, next to the other 46 files, a copy of that file with US$ 2 more on a trip of March 31 was approved, and then the original again:

| Approved file for April | March 2023 | April 2023 |
| --- | ---: | ---: |
| From TLC | US$ 94,634,027.66 | US$ 92,956,843.11 |
| Copy with one charge changed | **US$ 94,634,029.66** | US$ 92,956,843.11 |
| From TLC again | US$ 94,634,027.66 | US$ 92,956,843.11 |

A reviewed manifest decides which version counts. Bronze keeps all of them, and nobody edits a table by hand. [Run a small version on your computer](docs/demo.md), without a Databricks account.

## On Databricks

[![A new month on Databricks. July 2026 arrives. One of four Auto Loader streams wrote 3,530,109 rows to Bronze. Silver read only those rows, in 10 seconds. Gold changed only what it had to. The job also verified the files before and compared every trip with them afterwards.](docs/evidence/new-month.svg)](docs/evidence/README.md)

| What arrived | Bronze wrote | Silver | `gold_trips` | Pipeline |
| --- | ---: | --- | --- | ---: |
| The first 40 files | 142,679,303 rows | everything, 52 s | everything, 40 s | 235 s |
| July 2026 | 3,530,109 rows | new rows, 10 s | changed rows, 18 s | 123 s |
| The same files again | nothing | skipped | skipped | 55 s |
| April 2023, corrected | 3,288,250 rows | changed rows, 25 s | changed rows, 45 s | 166 s |

[Every run, its logs and what went wrong on the way](docs/evidence/README.md) · [Pipeline code](src/sdp/pipeline.py) · [Databricks bundle](databricks.yml) · [Layers and table contracts](docs/architecture.md)

## What makes it hard

- **Read only what changed.** The first incremental design took 184 seconds to add a month to Silver. Computing all of Silver again took 52. After [one join was inverted](docs/decisions.md#1-the-incremental-refresh-was-slower-than-a-full-one), a new month takes 10. In Gold, the same kind of refresh is [no faster at this size](docs/evidence/README.md#what-each-run-did).
- **Where a check runs matters.** In an incremental refresh, a validation rejected a month that was right, and another check blocked the way back from a wrong file. [Both now run once, on the final numbers](docs/decisions.md#2-checks-that-ran-in-the-middle-of-a-change).
- **Nothing is deleted as a duplicate.** TLC publishes no trip ID, and `DISTINCT` does not find the 387,200 rides recorded twice, because the two records differ. Gold keeps both and counts the second ones apart.
- **A failed validation publishes nothing.** Gold also checks that its rows are the ones that were validated, because a failed update leaves the previous result of the validation in place.

[Each decision, its cost and what would reopen it](docs/decisions.md).

## Run it

**See the rides recorded twice**, with Python 3.12. It installs only DuckDB, reads six of the public files over HTTP, took 25 seconds here and saves nothing.

```bash
python -m pip install -e . && python -m analysis.app_trips
```

**A correction, a rollback and a rejected file**, in local Spark on synthetic data. It took 85 seconds here, after a first download of about 615 MB. It needs Linux or WSL and Java 21, or [GitHub Codespaces](https://codespaces.new/Vinicius-Cerqueira/nyc-taxi-lakehouse) with nothing to install.

```bash
python -m pip install -r requirements.txt && python -m pytest -q -s tests/test_scenarios.py -k "replay or correction or incompatible" 2>/dev/null
```

[Rebuild all the results from the 47 files](analysis/answers.md#reproduce-these-results) · [Deploy to Databricks and add a month](docs/operations.md)

## Limits

- **It ran only in `dev`, on Databricks Free Edition, as a workspace admin.** The `prod` target is validated and was never deployed.
- **Gold is published before the last comparison with the source.** If that comparison failed, the job would stop, but a direct query could read the wrong rows until someone acts.
- **No cost was measured.** The times come from single runs on shared serverless compute. For one static report, [DuckDB would be enough](docs/decisions.md#would-duckdb-be-enough).

## More

[What the 47 files look like](analysis/exploration.md) · [When taxi flow reverses in Midtown](analysis/midtown.md) · [Operations](docs/operations.md)

AI assistants contributed to implementation, test design, analysis and documentation. The repository includes the input manifest, executable checks and known limitations so reviewers can verify the results.
