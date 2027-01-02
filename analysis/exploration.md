# What the 47 files look like

[Overview](../README.md) · [Results](answers.md) · [SQL](exploration.sql) · [Reproduce the tables](#reproduce-the-tables)

Every rule of the pipeline answers something in the files. This page shows what, for the yellow taxi files of New York's [Taxi and Limousine Commission](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) (TLC) from December 2022 to October 2026.

## 1. Four schemas

| First file | Files | Columns | Rows | Bytes |
| --- | ---: | ---: | ---: | ---: |
| 2022-12 | 2 | 19 | 6,466,315 | 101,314,109 |
| 2023-02 | 23 | 19 | 76,413,180 | 1,281,071,961 |
| 2025-01 | 17 | 20 | 67,721,884 | 1,155,230,270 |
| 2026-06 | 5 | 21 | 18,946,211 | 328,607,369 |

Reading the files one by one shows differences that a merged schema hides. In the first two files, passenger counts are decimals and the airport fee is called `airport_fee`. From February 2023 on, they are integers and `Airport_fee`. January 2025 brought the congestion charge, and June 2026 the company that sent the request.

**Decision:** each schema is a [contract](../src/sdp/contracts.py) that a person approves. An unknown column stops the file.

## 2. A file is not a month

| Delivered in | Trips | Charges (US$) |
| --- | ---: | ---: |
| 2 months later | 15 | 442.12 |
| 1 month later | 848 | 24,054.81 |
| The file of the pickup month | 166,146,474 | 4,704,525,100.96 |
| 1 month earlier | 526 | 16,042.75 |
| More than 1 month earlier | 25 | 582.11 |

These are the trips from January 1, 2023 on. Almost all of them are in the file of their month, and 1,414 are not. No trip came more than two files late. The 25 trips dated more than a month after their file can only have a wrong clock.

| File | Pickup month | Trips | Charges (US$) |
| --- | --- | ---: | ---: |
| 2022-12 | 2023-01 | 5 | 111.20 |
| 2023-04 | 2023-03 | 41 | 1,143.21 |
| 2023-04 | 2023-04 | 3,288,155 | 92,954,317.67 |
| 2023-04 | 2023-05 | 46 | 1,363.17 |
| 2026-10 | 2026-09 | 4 | 169.29 |
| 2026-10 | 2026-10 | 4,366,059 | 139,524,850.69 |
| 2026-10 | 2026-11 | 30 | 850.78 |

**The April 2023 file holds 41 trips that began in March.** A corrected April file can therefore change the March total. The first file counts because of five trips from the first minutes of 2023, and the last one already has 30 trips of November.

**Decision:** a trip counts in the month of its pickup, in local time. Gold says how many came from another file.

## 3. Passenger counts

| Pickup year | Trips | No count | Count of zero | Count above zero | Highest count |
| --- | ---: | ---: | ---: | ---: | ---: |
| 2023 | 38,310,137 | 1,309,356 | 583,005 | 36,417,776 | 9 |
| 2024 | 41,169,691 | 4,091,232 | 401,354 | 36,677,105 | 9 |
| 2025 | 48,722,584 | 11,611,894 | 260,062 | 36,850,628 | 9 |
| 2026 | 37,945,476 | 10,231,831 | 114,052 | 27,599,593 | 9 |

The 2023 row is short: [TLC's files miss three days and a half of that September](missing_days.md).

The missing counts are exactly the Flex Fare trips, in every month. [The study](app_trips.md) explains them.

**A zero is not a count either.** TLC's [provider specifications](https://www.nyc.gov/assets/tlc/downloads/excel/tsp_data_reporting_specs.xlsx) tell providers to send zero when the driver enters nothing. An [archived copy from 2022](https://web.archive.org/web/20220808183858id_/https://www.nyc.gov/assets/tlc/downloads/excel/tsp_data_reporting_specs.xlsx) says the same.

**Decision:** keep all of these trips. Only the occupancy columns leave them out, and the coverage is published next to them. A count with a fraction blocks its file, because a cast would hide it. None was found.

## 4. Charges

| Pickup year | Negative | Sum of negatives (US$) | Zero | Above US$ 1,000 | Highest (US$) |
| --- | ---: | ---: | ---: | ---: | ---: |
| 2023 | 376,882 | -9,764,295.18 | 5,997 | 31 | 386,987.63 |
| 2024 | 609,343 | -17,018,899.63 | 5,062 | 43 | 335,550.94 |
| 2025 | 973,722 | -24,809,568.93 | 6,801 | 85 | 863,380.37 |
| 2026 | 192,948 | -5,657,716.65 | 6,214 | 60 | 10,003.70 |

A negative charge usually reverses an earlier one, but no field links the two. The largest values look like errors. One trip of 2025 claims US$ 863,380.37.

| Drop-off before the pickup | Missing time | Missing charge | Missing payment type |
| ---: | ---: | ---: | ---: |
| 6,295 | 0 | 0 | 0 |

**Decision:** keep every charge and every trip, and convert each amount to a decimal before adding. Someone who studies revenue needs a rule for these records, and the pipeline does not hide them.

## 5. Repeated rows

| DISTINCT over | Rows it would delete | Charges (US$) |
| --- | ---: | ---: |
| Five columns | 1,493 | 26,983.14 |
| The Gold columns | 15 | 275.01 |
| Every source column | 14 | 246.13 |

TLC publishes no trip ID, so a table with few columns shows repeated rows that are different trips. With all the columns, 14 rows repeat another one exactly.

**`DISTINCT` misses the real problem.** Since July 2026 one provider seems to send some rides twice, and the two records differ in payment type and passenger count. [387,200 rides](app_trips.md#is-any-ride-counted-twice) have a probable duplicate that no `DISTINCT` finds.

**Decision:** delete nothing. Gold counts the records and also the [estimated rides](ride_key.md), where records of one file with the same provider, times, zones and distance count as one.

## Reproduce the tables

`python -m analysis.reproduce` downloads the files into `data/`, 2.9 GB. Then:

```bash
python -m analysis.exploration --identity
```

It took a little over five minutes here, and about two without `--identity`, which leaves out the last table. It fails if a line is not on this page.
