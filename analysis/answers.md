# Yellow taxi trips, January 2023 to October 2026

[Overview](../README.md) · [Flex Fare study](app_trips.md) · [Other ways to count rides](ride_key.md) · [Green taxis](green.md) · [SQL](answers.sql) · [Reproduce these results](#reproduce-these-results)

The report job writes these tables from Gold, which holds 166,147,858 trip records of these 46 months and US$ 4.7 billion in charges. DuckDB computes the same tables from the public files, without any pipeline code.

## Did yellow taxis grow?

**It depends on what you count.** From January–October 2023 to January–October 2026, trip records rose 20.1%. A ride can have more than one record, such as a refund, and TLC publishes no trip ID. The estimated rides rose 19.3%, and outside Flex Fare they fell 10.5%. Keep only the rows with a passenger count above zero, as a cleaning step would, and the same files say that trips fell 8.3%. [Microsoft's tutorial](https://github.com/MicrosoftDocs/azure-docs/blob/main/articles/synapse-analytics/get-started-analyze-spark.md) and the [Data Engineering Zoomcamp](https://github.com/DataTalksClub/data-engineering-zoomcamp/blob/main/cohorts/2024/02-workflow-orchestration/homework.md) teach that filter on the New York taxi files. They taught it before Flex Fare grew.

| January–October | 2023 | 2024 | 2025 | 2026 | 2023 to 2026 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Trip records | 31,593,869 | 33,854,948 | 40,236,149 | 37,945,446 | **+20.1%** |
| Estimated rides | 31,327,577 | 33,419,165 | 39,602,045 | 37,370,212 | **+19.3%** |
| Estimated rides outside Flex Fare | 30,330,899 | 30,043,939 | 30,200,374 | 27,154,467 | **−10.5%** |
| Records with a passenger count above zero | 30,098,079 | 30,121,094 | 30,613,184 | 27,599,563 | **−8.3%** |
| Passenger coverage | 95.27% | 88.97% | 76.08% | 72.73% | |

**Why the filter changes the answer.** It keeps the first row of this table and drops the next two. A Flex Fare trip comes without a passenger count, and a provider sends zero when the driver enters nothing.

| Passenger count, January–October | 2023 | 2026 | Change |
| --- | ---: | ---: | ---: |
| Above zero | 30,098,079 | 27,599,563 | −2,498,516 |
| Zero or less | 499,112 | 114,052 | −385,060 |
| Missing | 996,678 | 10,231,831 | +9,235,153 |
| All trip records | 31,593,869 | 37,945,446 | **+6,351,577** |

**The files of September 2023 are short.** About 392,000 records are missing. With an estimate in their place, the changes above are these ([how it is estimated](missing_days.md)):

| January–October, 2023 to 2026 | Published | Gap filled | Lowest and highest |
| --- | ---: | ---: | ---: |
| Trip records | +20.1% | **+18.6%** | +18.5% to +19.0% |
| Estimated rides | +19.3% | **+17.8%** | +17.7% to +18.2% |
| Records with a passenger count above zero | −8.3% | **−9.5%** | −9.6% to −9.2% |

## What changed in the last year?

**In the last year, estimated rides fell 5.6%.** From January–October 2025 to January–October 2026, Flex Fare rides rose 8.7% and the others fell 10.1%. These counts do not say why, or whether anyone moved from one to the other.

| Estimated rides, January–October | 2025 | 2026 | Change | Change in % |
| --- | ---: | ---: | ---: | ---: |
| Flex Fare | 9,401,671 | 10,215,745 | +814,074 | +8.7% |
| Other fares | 30,200,374 | 27,154,467 | −3,045,907 | −10.1% |
| All | 39,602,045 | 37,370,212 | **−2,231,833** | **−5.6%** |

## Three changes that no schema check can see

The columns and their types stayed the same. What the values mean did not. The [report job](run_analysis.py) warns about all three.

| Since | What changed in the files | What it does to an analysis |
| --- | --- | --- |
| March 2024 | Passenger coverage fell below 90% for the first time. In October 2026 it is 69.4%, because Flex Fare trips never have a passenger count. | Dropping the rows without one turns growth into a fall. |
| December 2025 | The average recorded charge of a Flex Fare trip went from US$ 15.03 to US$ 34.16 in one month. The other trips stayed between US$ 28.14 and US$ 30.22 from then on. | Flex Fare charges before and after are not comparable. The files do not say why. |
| July 2026 | One provider seems to send some Flex Fare rides twice, the second time as an ordinary trip. | 387,200 pairs of records look like one ride each. The second records hold US$ 9.7 million. [How they were found](app_trips.md#is-any-ride-counted-twice). |

Two alarms also rang for something else. In January 2025 the average charge of a Flex Fare trip fell from US$ 27.56 to US$ 20.09. The number of these trips rose by two thirds in that month, so cheaper trips may explain it. And in September 2024, October 2024 and May 2026 some rides have a [repeated record](app_trips.md#is-any-ride-counted-twice) of the same type of fare.

## Month by month

A trip counts in its local pickup month, even when TLC delivered it in the file of another month. Late trips came up to 2 files after their month, so 2026-09 and 2026-10 can still change.

| Pickup month | Trip records | Estimated rides | Flex Fare | Charges (US$ million) | Per Flex Fare trip | Per other trip | Passenger coverage | From other files | Probable duplicates |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 2023-01 | 3,066,731 | 3,044,745 | 2.3% | 82.9 | 29.13 | 26.97 | 96.0% | 13 | 0 |
| 2023-02 | 2,914,003 | 2,892,182 | 2.6% | 78.4 | 28.05 | 26.87 | 95.7% | 103 | 2 |
| 2023-03 | 3,403,660 | 3,377,363 | 2.6% | 94.6 | 29.62 | 27.76 | 95.7% | 83 | 2 |
| 2023-04 | 3,288,248 | 3,261,735 | 2.8% | 93.0 | 30.19 | 28.21 | 95.5% | 93 | 2 |
| 2023-05 | 3,513,664 | 3,485,186 | 2.9% | 101.8 | 32.00 | 28.87 | 95.4% | 65 | 1 |
| 2023-06 | 3,307,259 | 3,279,531 | 3.0% | 96.1 | 32.26 | 28.97 | 95.3% | 66 | 1 |
| 2023-07 | 2,907,093 | 2,879,723 | 2.9% | 83.1 | 30.52 | 28.51 | 95.6% | 44 | 1 |
| 2023-08 | 2,824,201 | 2,796,893 | 3.1% | 80.9 | 29.39 | 28.60 | 95.4% | 26 | 0 |
| 2023-09 | 2,846,741 | 2,820,676 | 4.9% | 84.8 | 30.47 | 29.75 | 93.7% | 51 | 0 |
| 2023-10 | 3,522,269 | 3,489,543 | 4.4% | 102.7 | 28.81 | 29.19 | 94.3% | 37 | 0 |
| 2023-11 | 3,339,731 | 3,307,328 | 4.0% | 95.8 | 28.43 | 28.71 | 94.8% | 47 | 2 |
| 2023-12 | 3,376,537 | 3,341,371 | 5.3% | 96.4 | 28.54 | 28.54 | 93.4% | 13 | 1 |
| 2024-01 | 2,964,623 | 2,933,523 | 4.7% | 79.5 | 25.81 | 26.85 | 94.2% | 17 | 0 |
| 2024-02 | 3,007,533 | 2,975,904 | 6.2% | 80.1 | 24.16 | 26.79 | 92.7% | 22 | 1 |
| 2024-03 | 3,582,611 | 3,543,711 | 11.9% | 97.2 | 23.36 | 27.63 | 87.0% | 6 | 1 |
| 2024-04 | 3,514,295 | 3,475,913 | 11.6% | 96.6 | 23.67 | 28.00 | 87.2% | 15 | 1 |
| 2024-05 | 3,723,843 | 3,680,640 | 10.9% | 105.7 | 25.70 | 28.70 | 88.1% | 43 | 0 |
| 2024-06 | 3,539,170 | 3,496,305 | 11.6% | 98.9 | 25.09 | 28.30 | 87.4% | 28 | 1 |
| 2024-07 | 3,076,876 | 3,032,857 | 9.1% | 86.4 | 23.96 | 28.50 | 90.0% | 20 | 2 |
| 2024-08 | 2,979,192 | 2,932,820 | 8.7% | 84.2 | 24.43 | 28.64 | 90.4% | 60 | 0 |
| 2024-09 | 3,633,025 | 3,574,831 | 13.3% | 103.7 | 23.93 | 29.25 | 85.8% | 44 | 8,885 |
| 2024-10 | 3,833,780 | 3,772,661 | 10.3% | 109.0 | 23.87 | 28.95 | 88.8% | 49 | 7,028 |
| 2024-11 | 3,646,372 | 3,593,137 | 10.2% | 100.8 | 24.81 | 27.98 | 89.0% | 53 | 0 |
| 2024-12 | 3,668,371 | 3,606,776 | 8.9% | 103.9 | 27.56 | 28.39 | 90.3% | 34 | 0 |
| 2025-01 | 3,475,236 | 3,422,703 | 15.5% | 89.0 | 20.09 | 26.63 | 83.7% | 32 | 2 |
| 2025-02 | 3,577,543 | 3,528,561 | 22.6% | 89.5 | 20.61 | 26.32 | 76.8% | 31 | 0 |
| 2025-03 | 4,145,231 | 4,084,083 | 22.1% | 108.9 | 22.39 | 27.37 | 77.3% | 7 | 0 |
| 2025-04 | 3,970,568 | 3,905,767 | 18.8% | 105.6 | 22.23 | 27.60 | 80.6% | 22 | 2 |
| 2025-05 | 4,591,844 | 4,521,999 | 26.1% | 123.4 | 21.29 | 28.85 | 73.4% | 23 | 0 |
| 2025-06 | 4,322,949 | 4,256,622 | 28.1% | 118.4 | 23.91 | 28.74 | 71.4% | 9 | 1 |
| 2025-07 | 3,898,971 | 3,830,300 | 26.6% | 104.6 | 22.87 | 28.26 | 72.8% | 15 | 2 |
| 2025-08 | 3,574,080 | 3,504,492 | 24.8% | 94.3 | 19.91 | 28.53 | 74.7% | 6 | 0 |
| 2025-09 | 4,251,019 | 4,180,299 | 25.1% | 117.8 | 23.26 | 29.21 | 74.4% | 11 | 1 |
| 2025-10 | 4,428,708 | 4,367,219 | 22.4% | 119.5 | 18.78 | 29.34 | 77.1% | 22 | 2 |
| 2025-11 | 4,181,432 | 4,137,819 | 24.3% | 107.1 | 15.03 | 29.01 | 75.3% | 12 | 0 |
| 2025-12 | 4,305,003 | 4,261,040 | 27.8% | 132.9 | 34.16 | 29.61 | 71.8% | 6 | 16 |
| 2026-01 | 3,724,894 | 3,689,182 | 29.2% | 108.7 | 31.68 | 28.14 | 70.4% | 12 | 0 |
| 2026-02 | 3,399,866 | 3,375,478 | 30.1% | 102.4 | 33.68 | 28.58 | 69.5% | 16 | 10 |
| 2026-03 | 3,952,443 | 3,933,489 | 23.9% | 119.0 | 34.08 | 28.85 | 75.7% | 11 | 1 |
| 2026-04 | 3,831,256 | 3,817,991 | 20.9% | 114.9 | 32.52 | 29.34 | 78.8% | 28 | 3 |
| 2026-05 | 4,090,824 | 4,061,436 | 23.4% | 124.7 | 32.74 | 29.80 | 76.3% | 2 | 16,086 |
| 2026-06 | 3,837,241 | 3,824,471 | 26.4% | 117.1 | 32.60 | 29.77 | 73.3% | 10 | 1 |
| 2026-07 | 3,530,077 | 3,458,592 | 27.5% | 106.1 | 31.40 | 29.53 | 72.3% | 14 | 58,380 |
| 2026-08 | 3,336,741 | 3,237,035 | 27.6% | 100.3 | 31.90 | 29.38 | 72.2% | 40 | 86,872 |
| 2026-09 | 3,876,026 | 3,750,935 | 30.7% | 124.6 | 36.46 | 30.22 | 69.0% | 4 | 112,068 |
| 2026-10 | 4,366,078 | 4,221,603 | 30.3% | 139.5 | 36.34 | 30.05 | 69.4% | 19 | 129,895 |

## How to read these numbers

- **A trip record is one row of the files. The rides are an estimate.** TLC publishes no trip ID, so records with the same provider, times, zones and distance in one file count as one ride. Most of the others are refunds. "Probable duplicates" counts the ones that are not. [Four other rules](ride_key.md) leave the direction of every change as it is.
- **Flex Fare is a price agreed before the trip, and not a channel.** Most of these requests come from apps. A metered trip that someone requested in an app is outside Flex Fare.
- **Coverage is the share of records with a passenger count above zero.** Zero is what a provider sends when the driver enters nothing. [Dropping only the missing counts](app_trips.md#what-this-does-to-a-pipeline) gives a slightly larger fall.
- **Charges are `total_amount`,** including negative values and without cash tips, as the [TLC dictionary](https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf) defines it.

## What these numbers do not show

- **Who changed from one fare to the other.** No field identifies a rider. Flex Fare rose while the other fares fell, and the files say nothing more.
- **Why.** The files record trips that happened. They have no request that failed, no price that was refused and no driver who stayed home.
- **What anyone earned.** `total_amount` adds taxes, tolls and surcharges to the fare, subtracts refunds and leaves out cash tips.
- **A passenger who paid twice.** A probable duplicate is two records. The files do not show two payments, and do not say which total is right.

## Reproduce these results

DuckDB rebuilds both Gold tables from the 47 approved files and compares them with this page. The first run downloads 2.9 GB into `data/`. With the files there, it takes a little over three minutes.

```bash
python -m pip install -e .
python -m analysis.reproduce
```

On Databricks, the last task of `sdp_workflow` writes the report. See [Operations](../docs/operations.md#run-and-inspect).
