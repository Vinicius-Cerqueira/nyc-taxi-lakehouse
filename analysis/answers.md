# Yellow taxi trips, January 2023 to June 2026

[Overview](../README.md) · [Flex Fare study](app_trips.md) · [SQL](answers.sql) · [Reproduce these results](#reproduce-these-results)

The report job writes this page from the two Gold tables. They hold 151,038,929 trips and US$ 4.23 billion in recorded charges, from 43 files with four different schemas.

## Did yellow taxis grow?

**It depends on which rows you keep.** Between the first halves of 2023 and 2026, recorded trips rose 17.1%. Outside Flex Fare they fell 10.3%. Drop the rows without a passenger count, as a routine cleaning step would, and the same files say that trips fell 9.1%.

| January–June | 2023 | 2024 | 2025 | 2026 | 2023 to 2026 |
| --- | ---: | ---: | ---: | ---: | ---: |
| All trips | 19,493,565 | 20,332,075 | 24,083,371 | 22,836,517 | **+17.1%** |
| Outside Flex Fare | 18,965,013 | 18,356,090 | 18,664,770 | 17,010,737 | **−10.3%** |
| With a passenger count | 18,637,301 | 18,134,981 | 18,525,789 | 16,935,458 | **−9.1%** |
| Passenger coverage | 95.61% | 89.19% | 76.92% | 74.16% | |

## Month by month

A trip counts in its local pickup month, even when TLC delivered it in the file of another month. Late trips came up to 2 files after their month, so 2026-05 and 2026-06 can still change.

| Pickup month | Trips | Flex Fare | Charges (US$) | Passenger coverage | Passengers per covered trip | From other files |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 2023-01 | 3,066,731 | 2.3% | 82,863,705.31 | 96.0% | 1.386 | 13 |
| 2023-02 | 2,914,003 | 2.6% | 78,381,600.43 | 95.7% | 1.376 | 103 |
| 2023-03 | 3,403,660 | 2.6% | 94,634,027.66 | 95.7% | 1.376 | 83 |
| 2023-04 | 3,288,248 | 2.8% | 92,956,843.11 | 95.5% | 1.408 | 93 |
| 2023-05 | 3,513,664 | 2.9% | 101,766,021.28 | 95.4% | 1.383 | 65 |
| 2023-06 | 3,307,259 | 3.0% | 96,137,360.23 | 95.3% | 1.393 | 66 |
| 2023-07 | 2,907,093 | 2.9% | 83,050,030.30 | 95.6% | 1.424 | 44 |
| 2023-08 | 2,824,201 | 3.1% | 80,851,309.60 | 95.4% | 1.409 | 26 |
| 2023-09 | 2,846,741 | 4.9% | 84,781,396.93 | 93.7% | 1.376 | 51 |
| 2023-10 | 3,522,269 | 4.4% | 102,749,077.92 | 94.3% | 1.379 | 37 |
| 2023-11 | 3,339,731 | 4.0% | 95,836,227.29 | 94.8% | 1.376 | 47 |
| 2023-12 | 3,376,537 | 5.3% | 96,371,447.87 | 93.4% | 1.427 | 13 |
| 2024-01 | 2,964,623 | 4.7% | 79,456,638.76 | 94.2% | 1.354 | 17 |
| 2024-02 | 3,007,533 | 6.2% | 80,073,797.21 | 92.7% | 1.342 | 22 |
| 2024-03 | 3,582,611 | 11.9% | 97,162,539.11 | 87.0% | 1.355 | 6 |
| 2024-04 | 3,514,295 | 11.6% | 96,620,076.26 | 87.2% | 1.351 | 15 |
| 2024-05 | 3,723,843 | 10.9% | 105,662,491.74 | 88.1% | 1.339 | 43 |
| 2024-06 | 3,539,170 | 11.6% | 98,854,290.75 | 87.4% | 1.353 | 28 |
| 2024-07 | 3,076,876 | 9.1% | 86,417,596.46 | 90.0% | 1.369 | 20 |
| 2024-08 | 2,979,192 | 8.7% | 84,225,308.56 | 90.4% | 1.373 | 60 |
| 2024-09 | 3,633,025 | 13.3% | 103,683,171.72 | 85.8% | 1.316 | 44 |
| 2024-10 | 3,833,780 | 10.3% | 108,992,892.43 | 88.8% | 1.322 | 49 |
| 2024-11 | 3,646,372 | 10.2% | 100,829,501.83 | 89.0% | 1.340 | 53 |
| 2024-12 | 3,668,371 | 8.9% | 103,889,576.09 | 90.3% | 1.375 | 34 |
| 2025-01 | 3,475,236 | 15.5% | 89,005,350.57 | 83.7% | 1.309 | 32 |
| 2025-02 | 3,577,543 | 22.6% | 89,547,719.11 | 76.8% | 1.286 | 31 |
| 2025-03 | 4,145,231 | 22.1% | 108,878,221.10 | 77.3% | 1.300 | 7 |
| 2025-04 | 3,970,568 | 18.8% | 105,596,876.87 | 80.6% | 1.318 | 22 |
| 2025-05 | 4,591,844 | 26.1% | 123,430,419.10 | 73.4% | 1.304 | 23 |
| 2025-06 | 4,322,949 | 28.1% | 118,393,545.05 | 71.4% | 1.308 | 9 |
| 2025-07 | 3,898,971 | 26.6% | 104,599,459.73 | 72.8% | 1.325 | 15 |
| 2025-08 | 3,574,080 | 24.8% | 94,315,391.11 | 74.7% | 1.339 | 6 |
| 2025-09 | 4,251,019 | 25.1% | 117,809,613.95 | 74.4% | 1.273 | 11 |
| 2025-10 | 4,428,708 | 22.4% | 119,458,159.20 | 77.1% | 1.283 | 22 |
| 2025-11 | 4,181,432 | 24.3% | 107,107,185.24 | 75.3% | 1.295 | 12 |
| 2025-12 | 4,305,003 | 27.8% | 132,924,243.91 | 71.8% | 1.322 | 6 |
| 2026-01 | 3,724,894 | 29.2% | 108,686,740.19 | 70.4% | 1.263 | 12 |
| 2026-02 | 3,399,866 | 30.1% | 102,381,111.95 | 69.5% | 1.237 | 16 |
| 2026-03 | 3,952,443 | 23.9% | 118,958,209.78 | 75.7% | 1.236 | 11 |
| 2026-04 | 3,831,256 | 20.9% | 114,939,056.75 | 78.8% | 1.251 | 28 |
| 2026-05 | 4,090,824 | 23.4% | 124,709,178.77 | 76.3% | 1.248 | 2 |
| 2026-06 | 3,837,234 | 26.4% | 117,093,564.26 | 73.3% | 1.262 | 3 |

## How to read these numbers

- **A trip is a record.** TLC publishes no trip ID, so nothing is deduplicated. [The study](app_trips.md#is-any-ride-counted-twice) measures refunds and repeated rows apart.
- **Flex Fare is a price agreed before the trip.** Most of these requests come from apps, and they arrive without a passenger count. "Outside Flex Fare" can still include metered trips that someone requested in an app.
- **Coverage is the share of trips with a passenger count above zero.** Passengers per trip describe only those trips. In June 2026 they leave out one trip in four.
- **Charges are `total_amount`,** including negative values and without cash tips, as the [TLC dictionary](https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf) defines it.

## Reproduce these results

DuckDB rebuilds both tables from the 43 approved files, without any pipeline code, and compares them with this page. The first run downloads 2.6 GB into `data/`. With the files there, it takes about a minute.

```bash
python -m pip install -e .
python -m analysis.reproduce
```

On Databricks, run `databricks bundle run analysis`. See [Operations](../docs/operations.md#run-and-inspect).
