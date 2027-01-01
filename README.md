# NYC Taxi Lakehouse

Every New York yellow taxi trip since January 2023, **166 million records** from 47 monthly files, in a lakehouse on **Databricks** with **Spark Declarative Pipelines**, **Auto Loader**, **Delta Lake** and **Unity Catalog**. Each trip is traced to the exact version of its file, so a wrong file can be corrected or rolled back, and every run compares Gold with the source.

[![Checks](https://github.com/Vinicius-Cerqueira/nyc-taxi-lakehouse/actions/workflows/checks.yml/badge.svg?branch=main)](https://github.com/Vinicius-Cerqueira/nyc-taxi-lakehouse/actions/workflows/checks.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-2ea44f)](LICENSE)
![Python 3.12](https://img.shields.io/badge/Python-3.12-3776ab)
![Spark 4.2](https://img.shields.io/badge/Spark-4.2-e25a1c)

## The finding

Did New York's yellow taxis grow? The same files say **+20.1%** or **−8.3%**. It depends on one cleaning step.

[![Did New York's yellow taxis grow? January to October, 2026 against 2023. Count every record: +20.1%. Count each ride once, because 387,200 have two records: +18.9%. Drop the rows without a passenger count, which app trips never have: −8.3%.](docs/growth.svg)](analysis/answers.md)

The columns and types of the files never said that anything was wrong. The values changed their meaning three times, and the pipeline warns about each one:

| Since | What changed | What it breaks |
| --- | --- | --- |
| March 2024 | More than 10% of the records have no passenger count. In October 2026, three in ten. | A routine filter turns growth into a fall. |
| December 2025 | The average charge of an app trip went from US$ 15.03 to US$ 34.16 in one month. | Revenue is not comparable. |
| July 2026 | One provider sends some app rides twice, as two different trips. | 387,200 rides count twice. |

All the growth is in trips with a price agreed before the ride, which the city calls Flex Fare. In October 2026, **28.3% of the taxi trips were requested in Uber or Lyft**. [46 months of results](analysis/answers.md) · [The study, its sources and its limits](analysis/app_trips.md)
