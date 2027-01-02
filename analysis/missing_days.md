# The files miss three days of September 2023

[Overview](../README.md) · [Results](answers.md) · [Flex Fare study](app_trips.md) · [SQL](missing_days.sql) · [Reproduce these results](#reproduce-these-results) · [Tests](../tests/test_missing_days.py)

**Every row was compared with the source, and the source was short.** From September 21, 2023 at 13:07 to the end of September 24, TLC's files have 200 yellow trips outside Flex Fare. About 392,000 are missing. Every check of this project passed, because each one takes the file as the truth.

![Yellow and green taxi trips per day as a share of the usual level. In September 2023 only yellow falls to zero. In the blizzard of February 2026 both fall together.](../docs/missing-days.svg)

Two terms come back on this page:

- **Outside Flex Fare** is every yellow trip without the payment type of [Flex Fare](app_trips.md#what-flex-fare-is), a price agreed before the trip. A missing payment type is outside too. Providers 1 and 2 have 99% of these trips.
- **The usual level** of a day is the median of the same weekday in the four weeks before and the four weeks after, as far as they are between January 1, 2023 and October 31, 2026.

## Is it the city or the data?

**The data.** Both providers lose their trips outside Flex Fare. Everything else that they send goes on.

| Trips per day | Yellow, provider 1 | Yellow, provider 2 | Flex Fare | Green taxis |
| --- | ---: | ---: | ---: | ---: |
| September 20, 2023 | 25,023 | 79,180 | 4,191 | 2,450 |
| September 21, 2023 | 9,596 | 27,686 | 4,610 | 2,459 |
| September 22, 2023 | 20 | 0 | 4,595 | 2,283 |
| September 23, 2023 | 18 | 0 | 5,713 | 1,689 |
| September 24, 2023 | 113 | 12 | 4,685 | 1,535 |
| September 25, 2023 | 22,689 | 64,955 | 3,689 | 1,870 |

The first two columns are outside Flex Fare, and the third one has the Flex Fare trips of the same two providers. All 47 files of each service were counted, so trips that came late would be here.

- **Both providers stop in the same minute, and both come back at midnight.** At 13:06 they have 34 and 65 pickups, and at 13:07 none. In the last hour of September 24 they have 8 and 12, and in the next one 315 and 1,171.
- **Their Flex Fare trips go on, and so do their green taxis.**
- **The cut follows the pickup clock.** 1,821 trips that began before 13:07 ended after it, and they are in the file. On the eight Thursdays around, 1,512 to 2,405 did.

**A storm looks different.** Green taxis stop too. New York had a [travel ban](https://www.nyc.gov/mayors-office/news/2026/02/mayor-mamdani-announces-lift-of-travel-ban--nyc-public-schools-t) in the blizzard of February 2026.

| Share of the usual level | Yellow, provider 1 | Yellow, provider 2 | Flex Fare | Green taxis |
| --- | ---: | ---: | ---: | ---: |
| September 22, 2023, missing data | 0.1% | 0.0% | 82.2% | 97.1% |
| September 23, 2023, missing data | 0.1% | 0.0% | 114.6% | 92.9% |
| September 24, 2023, missing data | 0.5% | 0.0% | 89.1% | 88.6% |
| January 25, 2026, snow | 25.8% | 26.3% | 70.8% | 19.2% |
| February 23, 2026, blizzard | 6.6% | 12.4% | 66.6% | 9.8% |
| December 25, 2023, Christmas | 42.4% | 50.1% | 98.8% | 46.2% |

Flex Fare falls less on those days as well, so it tells little. The green taxis tell a storm from a loss.

## What the city publishes elsewhere

- **[NYC Open Data](https://data.cityofnewyork.us/Transportation/2023-Yellow-Taxi-Trip-Data/4b4i-vvec) has the same gap**, with the same counts: 4,633 trips on September 22 and 5,732 on September 23. These are all the yellow trips of the day, Flex Fare included.
- **TLC's [monthly report](https://www.nyc.gov/assets/tlc/downloads/csv/data_reports_monthly.csv) seems to leave those days out.** It gives 104,100 trips per day. The files have 94,891 over the 30 days of the month and 104,873 over the 27 days that are not September 22, 23 or 24.
- **TLC's [trip record page](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) had no note about it** on January 2, 2027. The files do not say why.

| Yellow trips per day, 2023 | TLC's report | The files | Difference | Without September 22, 23 and 24 | Difference |
| --- | ---: | ---: | ---: | ---: | ---: |
| August | 90,486 | 91,103 | +0.68% | | |
| September | 104,100 | 94,891 | −8.85% | 104,873 | +0.74% |
| October | 112,966 | 113,622 | +0.58% | | |

Without the three empty days, September is as far from the report as the months next to it.

## What it changes

**From January–October 2023 to January–October 2026, the records grew by about 18.6%, and not by 20.1%.** The first year was short. No change turns around.

| January–October, 2023 to 2026 | Missing in 2023 | Lowest and highest | Published | Gap filled | Lowest and highest |
| --- | ---: | ---: | ---: | ---: | ---: |
| Trip records | 391,694 | 291,352 to 424,966 | +20.1% | **+18.6%** | +18.5% to +19.0% |
| Estimated rides | 387,750 | 287,941 to 420,916 | +19.3% | **+17.8%** | +17.7% to +18.2% |
| Estimated rides outside Flex Fare | 387,750 | 287,941 to 420,916 | −10.5% | **−11.6%** | −11.7% to −11.3% |
| Records with a passenger count above zero | 386,129 | 286,880 to 419,097 | −8.3% | **−9.5%** | −9.6% to −9.2% |

**What is missing is an estimate.** Each provider and day is filled from the same weekday of one of the eight weeks around it, in the files of August to October 2023. That gives eight totals. The table has their median, cut to a whole trip, and the lowest and the highest one. They are eight scenarios, and not a statistical confidence interval.

The two lowest totals come from the weeks of August 24 and August 31. The other six are between 385,589 and 424,966 records. On September 19 and 20 the same trips were at 94% and 91% of their usual level. So the true number may be somewhat lower than the median.

**A clue was already published.** The [Flex Fare study](app_trips.md#monthly-counts) has the trips of each month. September fell 0.8%. The other nine months fell 5.2% to 16.2%.

| Outside Flex Fare | January | February | March | April | May | June | July | August | September | October |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 2023 to 2026 | −12.0% | −16.2% | −9.3% | −5.2% | −8.1% | −12.0% | −9.3% | −11.7% | −0.8% | −9.7% |

## Why no check saw it

Each check asks whether the tables are equal to the file: its bytes, schema, rows, charges and a fingerprint of every row. A file that was published short passes all of them. Completeness needs a count that does not come from the file. Two are at hand, and each one sees what the other cannot:

| Reference | What it sees | What it cannot see |
| --- | --- | --- |
| The other service of the same providers, by day | Which provider falls alone, and on which day | A few hours, a small provider, Flex Fare, or a day on which both services are lost |
| TLC's trips per day, by month | A month that moves away from the report, whatever the provider | The day, a loss that is small for a month, or one that the report has too |

The [report job](run_analysis.py) now makes the second comparison every time. It warns when a month differs from TLC's report by more than one and a half points from the usual difference of the three months before.

## A rule for the days

**A provider with a usual level of at least 1,000 trips a day falls under 40% of it, while the other service stays at 75% or more of its own.** It takes yellow taxis against green ones and green against yellow, always outside Flex Fare. In 1,400 days it finds September 21 to 24, 2023, for yellow providers 1 and 2, and nothing else.

The limits were chosen with the gap in sight, so this is what others find:

| The provider falls under | The other service keeps | Days found | Not in September 2023 |
| ---: | ---: | ---: | ---: |
| 30% | 75% | 3 | 0 |
| **40%** | **75%** | **4** | **0** |
| 50% | 75% | 4 | 0 |
| 60% | 75% | 8 | 4 |
| 30% | 60% | 3 | 0 |
| 40% | 60% | 4 | 0 |
| 50% | 60% | 7 | 3 |
| 60% | 60% | 21 | 17 |

At 50% and 60% it also finds July 4, 2023, November 23, 2023 and July 4, 2025. They are holidays, and most of the days that 60% adds are holidays or next to one.

**Flex Fare is too unsteady for it.** Flex Fare is under half of its usual level on 43 days, and the other trips of the same providers on 7, without the days of the gap.

**A small provider did fall silent, and the rule cannot see it.** Provider 6 has some 200 green trips on a weekday. In the last six days of May 2026 it has one:

| Trips of provider 6 | May 19 to 24, 2026 | May 26 to 31, 2026 | June 2 to 7, 2026 |
| --- | ---: | ---: | ---: |
| Green | 1,041 | 1 | 1,051 |
| Yellow | 1,809 | 4 | 1,588 |

TLC's report has more trips than the file. In May 2026 the green files have 1.95% fewer trips per day than TLC's report. In the other 45 months they are never more than 0.03% below it. So these trips seem to be missing too. They are too few to move a yellow result.

## TLC's report also tests the estimate of rides

TLC publishes no trip ID, so the [number of rides](ride_key.md) is an estimate. The report is a count that this project did not make.

| Files against TLC's report | Trip records, lowest | Highest | Estimated rides, lowest | Highest |
| --- | ---: | ---: | ---: | ---: |
| January 2023 to July 2025, without September 2023 | +0.36% | +1.43% | −0.65% | +0.01% |
| August 2025 to May 2026 | +2.01% | +3.93% | +0.02% | +3.57% |
| June to October 2026 | +0.00% | +0.54% | −3.23% | −0.33% |

**Until July 2025 the report is within 0.65% of the estimated rides.** From June to September 2026 it equals the records per day, to the trip. So it seems to count the [probable duplicates](app_trips.md#is-any-ride-counted-twice) too. Between the two, the records go up to 3.93% above the report, and this page has no explanation.

## What stays open

- **Why the days are missing.** Neither the files nor TLC's pages say it.
- **Losses that the rule cannot see:** a few hours, a small provider, Flex Fare, or all services on the same day.
- **Whether provider 6 lost its trips of May 2026** or made none. If it lost them, green taxis fell 12.5% in the last year, and not 12.7%. This gap is not declared.
- **Whether TLC will restore the days.**

## What the project does with it

The tables keep what the files have. The gap is declared in [known_gaps.json](../config/known_gaps.json), next to [TLC's trips per day](../config/tlc_indicators.csv). Nothing is filled in.

**The declaration belongs to the file in which the gap was measured.** TLC can still send the trips. When another version of that file is approved, the report leaves the estimate out and asks for a new measurement, because both together would count the trips twice.

**A month that moves away from TLC's report is named.** The limit is 1.5 points from the usual difference of the three months before. The report of the yellow job does it for its months, and the log of the green job for both services. Neither stops.

## Reproduce these results

Use Python 3.12 at the repository root. No Databricks account is needed.

```bash
python -m pip install -e .
python -m analysis.missing_days
```

It reads the 47 yellow and the 47 green files in `data/`, 2.9 GB, downloads the ones that are not there and checks their SHA-256. With the files there it took half a minute here, and 2.3 GB of memory. It fails if a line is not on this page, or if the files and the declared gap disagree. The estimated rides come from the [results](answers.md#month-by-month), where another command computes them.

`--open-data` also asks NYC Open Data for the trips of September 15, 22, 23 and 26, 2023, and fails if one of them differs from the files.

The command writes two small tables, and the same input gives the same bytes:

| File | One row is | What it has |
| --- | --- | --- |
| [days.csv](../docs/missing-days/days.csv) | One of the 1,400 days | The four columns of the first table, and each one divided by its usual level. `street_level` is for providers 1 and 2 together |
| [months.csv](../docs/missing-days/months.csv) | A service and a month | The records, the records per day, TLC's trips per day and the difference in percent |

A day has the trips of every file. Three trips of the July file claim to be from September 3, 2023, and [their clock can only be wrong](exploration.md#2-a-file-is-not-a-month). The estimate leaves them out, so its lowest total is three less than these days add up to.
