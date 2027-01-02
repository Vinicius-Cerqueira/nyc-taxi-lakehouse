# NYC Taxi Lakehouse

**Did New York's yellow taxi trips grow or decline?** From January to October 2026, there were 20.1% more trip records than in the same months of 2023. One cleaning rule, keeping only the rows with a passenger count above zero, turns that growth into an 8.3% fall. It drops every Flex Fare trip, a price agreed before the ride. [Microsoft's tutorial](https://github.com/MicrosoftDocs/azure-docs/blob/main/articles/synapse-analytics/get-started-analyze-spark.md) and the [Data Engineering Zoomcamp](https://github.com/DataTalksClub/data-engineering-zoomcamp/blob/main/cohorts/2024/02-workflow-orchestration/homework.md) teach that filter on the New York taxi files, next to a distance above zero.

The files of 2023 miss three days and a half of yellow trips. The comparable growth is about 18.6%, [as the study of the missing days shows](analysis/missing_days.md).

This lakehouse on **Databricks** keeps the **166 million source records** and ties each one to the exact version of its file, so a wrong file can be corrected or rolled back. The rides behind them, an estimate, rose 19.3% since 2023 and fell 5.6% in the last year.

[![Did New York's yellow taxis grow? January to October, 2026 against 2023. Count every record: +20.1%. Count estimated rides, without refunds and probable duplicates: +19.3%. Keep only the rows with a passenger count above zero, which Flex Fare trips never have: −8.3%.](docs/growth.svg)](analysis/answers.md)

[The results and what they do not show](analysis/answers.md) · [A correction and the way back](#when-a-file-is-wrong) · [The logs of every run](docs/evidence/README.md) · [Uber or Lyft?](#uber-or-lyft-who-picks-you-up-sooner)

[![Checks](https://github.com/Vinicius-Cerqueira/nyc-taxi-lakehouse/actions/workflows/checks.yml/badge.svg?branch=main)](https://github.com/Vinicius-Cerqueira/nyc-taxi-lakehouse/actions/workflows/checks.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-2ea44f)](LICENSE)
![Python 3.12](https://img.shields.io/badge/Python-3.12-3776ab)
![Spark 4.2](https://img.shields.io/badge/Spark-4.2-e25a1c)

## What changed in the data

All the growth is in Flex Fare. In October 2026, 28.3% of the trip records came from **Uber or Lyft**. The columns stayed the same and their meaning did not, and one month came short. The pipeline warns about each one:

| Since | What changed | What it breaks |
| --- | --- | --- |
| September 2023 | TLC's files miss about three and a half days of yellow trips outside Flex Fare. | Growth since 2023 looks too high. |
| March 2024 | The records without a passenger count passed 10%. In October 2026 they are three in ten. | The same filter turns growth into a fall. |
| December 2025 | The average charge of a Flex Fare trip went from US$ 15.03 to US$ 34.16 in one month. | Revenue is not comparable. |
| July 2026 | One provider seems to send some Flex Fare rides twice, as two different trips. | 387,200 probable duplicates hold US$ 9.7 million. |

[The Flex Fare study](analysis/app_trips.md) · [Five ways to count rides, and none changes the direction](analysis/ride_key.md)

**And green taxis?** In October 2026 they had 0.3% more trip records than a year before, or 13.5% fewer with the same filter. The yellow rule for Flex Fare finds nothing there. [Green taxi study](analysis/green.md)

## When a file is wrong

The city's taxi commission, TLC, publishes one file per month. Its April 2023 file also holds 41 trips of March. **If that file is corrected, March has to change too, and there must be a way back.** On Databricks, a copy with US$ 2 more on a trip of March 31 was approved, and then the original again:

| Approved file for April | March 2023 | April 2023 |
| --- | ---: | ---: |
| From TLC | US$ 94,634,027.66 | US$ 92,956,843.11 |
| Copy with one charge changed | **US$ 94,634,029.66** | US$ 92,956,843.11 |
| From TLC again | US$ 94,634,027.66 | US$ 92,956,843.11 |

A reviewed manifest decides which version counts, and Bronze keeps all of them. [Run a small version on your computer](docs/demo.md).

## On Databricks

[![A new month on Databricks. July 2026 arrives. One of four Auto Loader streams wrote 3,530,109 rows to Bronze. Silver read only those rows, in 10 seconds. Gold changed only what it had to. The job also verified the files before and compared every trip with them afterwards.](docs/evidence/new-month.svg)](docs/evidence/README.md)

| What arrived | Bronze wrote | Silver | `gold_trips` | Pipeline |
| --- | ---: | --- | --- | ---: |
| The first 40 files | 142,679,303 rows | everything, 52 s | everything, 40 s | 235 s |
| July 2026 | 3,530,109 rows | new rows, 10 s | changed rows, 18 s | 123 s |
| The same files again | nothing | skipped | skipped | 55 s |
| April 2023, corrected | 3,288,250 rows | changed rows, 25 s | changed rows, 45 s | 166 s |

[Every run, its logs and what went wrong](docs/evidence/README.md) · [Pipeline code](src/sdp/pipeline.py) · [Databricks bundle](databricks.yml) · [Layers and table contracts](docs/architecture.md)

## What makes it hard

- **Read only what changed.** Adding a month to Silver once took longer than computing all of it. [One join was inverted](docs/decisions.md#1-the-incremental-refresh-was-slower-than-a-full-one), and a new month took 10 seconds.
- **Where a check runs matters.** In an incremental refresh, a validation rejected a month that was right. [It now runs once, on the final numbers](docs/decisions.md#2-checks-that-ran-in-the-middle-of-a-change).
- **Nothing is deleted as a duplicate.** TLC publishes no trip ID, and `DISTINCT` misses the probable duplicates. Gold keeps them and counts them apart.
- **A second service shares the code and none of the tables.** [One object](src/sdp/services.py) holds what differs. The [comparison of both](docs/architecture.md#the-comparison-of-both-services) changes only when Spark and DuckDB count the same records in all 94 files.

[Each decision, its cost and what would reopen it](docs/decisions.md).

## Uber or Lyft: who picks you up sooner?

**Uber, by 24 seconds, for the typical trip. For the slowest ones, it depends on where you are.** In October 2026, one Uber trip in ten took longer than 10:38 from request to pickup, and one Lyft trip in ten longer than 9:29. In central Manhattan Uber was sooner in both cases. September gives the same order, with a smaller lead for Uber and a larger one for Lyft. [What it had to show](docs/hvfhv-pilot.md#rules-fixed-before-september-was-read) was written down before its file was read.

[![Time from request to pickup on completed trips, October 2026. New York City: half the trips took up to 4:30 with Uber and 4:54 with Lyft, and nine in ten up to 10:38 and 9:29. Central Manhattan: 4:01 and 4:52, then 9:00 and 9:49. Everywhere else: 4:45 and 4:54, too close to call, then 11:21 and 9:22.](docs/uber-lyft.svg)](analysis/uber_lyft.md)

[The study, its limits and where to look into long pickups first](analysis/uber_lyft.md) · [Repeat it with one command](analysis/uber_lyft.md#reproduce-these-results)

## Run it

**See the probable duplicates**, with Python 3.12 and DuckDB. It reads six public files over HTTP in 25 seconds and saves nothing.

```bash
python -m pip install -e . && python -m analysis.app_trips
```

**A correction, a rollback and a rejected file**, in local Spark on synthetic data, in 85 seconds after a download of about 615 MB. It needs Linux or WSL and Java 21, or [GitHub Codespaces](https://codespaces.new/Vinicius-Cerqueira/nyc-taxi-lakehouse).

```bash
python -m pip install -r requirements.txt && python -m pytest -q -s tests/test_scenarios.py -k "replay or correction or incompatible" 2>/dev/null
```

[Rebuild all the results from the 47 files](analysis/answers.md#reproduce-these-results) · [Deploy to Databricks and add a month](docs/operations.md)

## Limits

- **It ran only in `dev`, on Databricks Free Edition, as a workspace admin.** The `prod` target is validated and was never deployed.
- **Green taxis stop at Silver.** Their [comparison with yellow taxis](docs/evidence/README.md#green-taxis-and-the-comparison-of-both-services) is a candidate in `dev`.
- **Uber and Lyft are a study of two months.** No table of the lakehouse has them, and the files have no request that got no car.
- **A short file can still pass unseen.** [The rule for missing days](analysis/missing_days.md#what-stays-open) cannot see a few lost hours, a small provider, or a day that all services lose.
- **Gold changes before the last comparison with the source.** [Public views behind an approval](docs/decisions.md#gold-is-public-before-the-last-comparison) close this gap in `dev`.
- **One run is not a price.** The same job on the same 47 files [used from 0.52 to 2.14 DBU](docs/evidence/README.md#what-the-runs-used), and Free Edition has no bill. For one static report, [DuckDB would be enough](docs/decisions.md#would-duckdb-be-enough).

**More:** [what the 47 files look like](analysis/exploration.md) · [when taxi flow reverses in Midtown](analysis/midtown.md) · [what is still open about Uber and Lyft](docs/hvfhv-pilot.md)

AI assistants contributed to implementation, test design, analysis and documentation. Reviewers can verify the results with the manifest and the executable checks.
