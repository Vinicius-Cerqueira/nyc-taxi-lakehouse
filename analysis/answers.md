# Yellow taxi trips, January 2023 to October 2026

[Overview](../README.md) · [Flex Fare study](app_trips.md) · [SQL](answers.sql) · [Reproduce these results](#reproduce-these-results)

The report job writes both tables of this page from Gold, which holds 166,147,858 records of these 46 months and US$ 4.7 billion in charges. DuckDB computes the same tables from the public files, without any pipeline code.

## Did yellow taxis grow?

**It depends on what you count.** From January–October 2023 to January–October 2026, records rose 20.1%. With each ride counted once, because 387,200 rides have two, the total rose 18.9%. Outside Flex Fare it fell 10.7%. Drop the rows without a passenger count, as a routine cleaning step would, and the same files say that trips fell 8.3%.

| January–October | 2023 | 2024 | 2025 | 2026 | 2023 to 2026 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Records | 31,593,869 | 33,854,948 | 40,236,149 | 37,945,446 | **+20.1%** |
| Rides, each counted once | 31,593,869 | 33,854,948 | 40,236,149 | 37,558,246 | **+18.9%** |
| Rides outside Flex Fare | 30,597,191 | 30,463,681 | 30,834,477 | 27,326,415 | **−10.7%** |
| Records with a passenger count | 30,098,079 | 30,121,094 | 30,613,184 | 27,599,563 | **−8.3%** |
| Passenger coverage | 95.27% | 88.97% | 76.08% | 72.73% | |

## Three changes that no schema check can see

The columns and their types stayed the same. What the values mean did not. The [report job](run_analysis.py) warns about all three.

| Since | What changed in the files | What it does to an analysis |
| --- | --- | --- |
| March 2024 | Passenger coverage fell below 90% for the first time. In October 2026 it is 69.4%, because Flex Fare trips never have a passenger count. | Dropping the rows without one turns growth into a fall. |
| December 2025 | The average recorded charge of a Flex Fare trip went from US$ 15.03 to US$ 34.16 in one month. The other trips stayed between US$ 28.14 and US$ 30.22 from then on. | Flex Fare charges before and after are not comparable. The files do not say why. |
| July 2026 | One provider sends some Flex Fare rides twice, the second time as an ordinary trip. | 387,200 rides count twice. [How they were found](app_trips.md#is-any-ride-counted-twice). |

## Month by month

A trip counts in its local pickup month, even when TLC delivered it in the file of another month. Late trips came up to 2 files after their month, so 2026-09 and 2026-10 can still change.

| Pickup month | Records | Flex Fare | Charges (US$ million) | Per Flex Fare trip | Per other trip | Passenger coverage | From other files | Recorded twice |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 2023-01 | 3,066,731 | 2.3% | 82.9 | 29.13 | 26.97 | 96.0% | 13 | 0 |
| 2023-02 | 2,914,003 | 2.6% | 78.4 | 28.05 | 26.87 | 95.7% | 103 | 0 |
| 2023-03 | 3,403,660 | 2.6% | 94.6 | 29.62 | 27.76 | 95.7% | 83 | 0 |
| 2023-04 | 3,288,248 | 2.8% | 93.0 | 30.19 | 28.21 | 95.5% | 93 | 0 |
| 2023-05 | 3,513,664 | 2.9% | 101.8 | 32.00 | 28.87 | 95.4% | 65 | 0 |
| 2023-06 | 3,307,259 | 3.0% | 96.1 | 32.26 | 28.97 | 95.3% | 66 | 0 |
| 2023-07 | 2,907,093 | 2.9% | 83.1 | 30.52 | 28.51 | 95.6% | 44 | 0 |
| 2023-08 | 2,824,201 | 3.1% | 80.9 | 29.39 | 28.60 | 95.4% | 26 | 0 |
| 2023-09 | 2,846,741 | 4.9% | 84.8 | 30.47 | 29.75 | 93.7% | 51 | 0 |
| 2023-10 | 3,522,269 | 4.4% | 102.7 | 28.81 | 29.19 | 94.3% | 37 | 0 |
| 2023-11 | 3,339,731 | 4.0% | 95.8 | 28.43 | 28.71 | 94.8% | 47 | 0 |
| 2023-12 | 3,376,537 | 5.3% | 96.4 | 28.54 | 28.54 | 93.4% | 13 | 0 |
| 2024-01 | 2,964,623 | 4.7% | 79.5 | 25.81 | 26.85 | 94.2% | 17 | 0 |
| 2024-02 | 3,007,533 | 6.2% | 80.1 | 24.16 | 26.79 | 92.7% | 22 | 0 |
| 2024-03 | 3,582,611 | 11.9% | 97.2 | 23.36 | 27.63 | 87.0% | 6 | 0 |
| 2024-04 | 3,514,295 | 11.6% | 96.6 | 23.67 | 28.00 | 87.2% | 15 | 0 |
| 2024-05 | 3,723,843 | 10.9% | 105.7 | 25.70 | 28.70 | 88.1% | 43 | 0 |
| 2024-06 | 3,539,170 | 11.6% | 98.9 | 25.09 | 28.30 | 87.4% | 28 | 0 |
| 2024-07 | 3,076,876 | 9.1% | 86.4 | 23.96 | 28.50 | 90.0% | 20 | 0 |
| 2024-08 | 2,979,192 | 8.7% | 84.2 | 24.43 | 28.64 | 90.4% | 60 | 0 |
| 2024-09 | 3,633,025 | 13.3% | 103.7 | 23.93 | 29.25 | 85.8% | 44 | 0 |
| 2024-10 | 3,833,780 | 10.3% | 109.0 | 23.87 | 28.95 | 88.8% | 49 | 0 |
| 2024-11 | 3,646,372 | 10.2% | 100.8 | 24.81 | 27.98 | 89.0% | 53 | 0 |
| 2024-12 | 3,668,371 | 8.9% | 103.9 | 27.56 | 28.39 | 90.3% | 34 | 0 |
| 2025-01 | 3,475,236 | 15.5% | 89.0 | 20.09 | 26.63 | 83.7% | 32 | 0 |
| 2025-02 | 3,577,543 | 22.6% | 89.5 | 20.61 | 26.32 | 76.8% | 31 | 0 |
| 2025-03 | 4,145,231 | 22.1% | 108.9 | 22.39 | 27.37 | 77.3% | 7 | 0 |
| 2025-04 | 3,970,568 | 18.8% | 105.6 | 22.23 | 27.60 | 80.6% | 22 | 0 |
| 2025-05 | 4,591,844 | 26.1% | 123.4 | 21.29 | 28.85 | 73.4% | 23 | 0 |
| 2025-06 | 4,322,949 | 28.1% | 118.4 | 23.91 | 28.74 | 71.4% | 9 | 0 |
| 2025-07 | 3,898,971 | 26.6% | 104.6 | 22.87 | 28.26 | 72.8% | 15 | 0 |
| 2025-08 | 3,574,080 | 24.8% | 94.3 | 19.91 | 28.53 | 74.7% | 6 | 0 |
| 2025-09 | 4,251,019 | 25.1% | 117.8 | 23.26 | 29.21 | 74.4% | 11 | 0 |
| 2025-10 | 4,428,708 | 22.4% | 119.5 | 18.78 | 29.34 | 77.1% | 22 | 0 |
| 2025-11 | 4,181,432 | 24.3% | 107.1 | 15.03 | 29.01 | 75.3% | 12 | 0 |
| 2025-12 | 4,305,003 | 27.8% | 132.9 | 34.16 | 29.61 | 71.8% | 6 | 0 |
| 2026-01 | 3,724,894 | 29.2% | 108.7 | 31.68 | 28.14 | 70.4% | 12 | 0 |
| 2026-02 | 3,399,866 | 30.1% | 102.4 | 33.68 | 28.58 | 69.5% | 16 | 0 |
| 2026-03 | 3,952,443 | 23.9% | 119.0 | 34.08 | 28.85 | 75.7% | 11 | 0 |
| 2026-04 | 3,831,256 | 20.9% | 114.9 | 32.52 | 29.34 | 78.8% | 28 | 0 |
| 2026-05 | 4,090,824 | 23.4% | 124.7 | 32.74 | 29.80 | 76.3% | 2 | 0 |
| 2026-06 | 3,837,241 | 26.4% | 117.1 | 32.60 | 29.77 | 73.3% | 10 | 0 |
| 2026-07 | 3,530,077 | 27.5% | 106.1 | 31.40 | 29.53 | 72.3% | 14 | 58,380 |
| 2026-08 | 3,336,741 | 27.6% | 100.3 | 31.90 | 29.38 | 72.2% | 40 | 86,858 |
| 2026-09 | 3,876,026 | 30.7% | 124.6 | 36.46 | 30.22 | 69.0% | 4 | 112,068 |
| 2026-10 | 4,366,078 | 30.3% | 139.5 | 36.34 | 30.05 | 69.4% | 19 | 129,894 |

## How to read these numbers

- **A record is one row of the files.** TLC publishes no trip ID, so nothing is deleted as a duplicate. Gold counts the second records apart, and the rides are the records minus those.
- **Flex Fare is a price agreed before the trip.** Most of these requests come from apps. "Outside Flex Fare" can still include metered trips that someone requested in an app.
- **Coverage is the share of records with a passenger count above zero.** Zero is what a provider sends when the driver enters nothing.
- **Charges are `total_amount`,** including negative values and without cash tips, as the [TLC dictionary](https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf) defines it.

## Reproduce these results

DuckDB rebuilds both Gold tables from the 47 approved files and compares them with this page. The first run downloads 2.9 GB into `data/`. With the files there, it takes about two minutes.

```bash
python -m pip install -e .
python -m analysis.reproduce
```

On Databricks, the last task of `sdp_workflow` writes the report. See [Operations](../docs/operations.md#run-and-inspect).
