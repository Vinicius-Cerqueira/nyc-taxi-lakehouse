# NYC Yellow Taxi trips, January to May 2023

All analyses cover **Yellow taxis only**. Months and hours use local New York pickup time.

These are reference results from the [five pinned Parquets](../config/manifest.json). The [local runner](reproduce.py) checks every table with DuckDB. The [local Spark test](../tests/test_sdp_snapshot.py) reproduces the six checks below using the SDP transformations. The [SDP report job](run_analysis.py) computes the same metrics against the live Gold tables.

[SQL](answers.sql) · [PySpark](answers.py) · [Reproduce these results](#reproduce-these-results) · [Data exploration](exploration.md)

## At a glance

![Average monthly charges and passengers per eligible trip by pickup hour.](../docs/trip-metrics.svg)

- **Charges** averaged **$90,120,269.65 per month**, weighting the five monthly totals equally. The [TLC dictionary](https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf) defines `total_amount` as the amount charged to passengers. Cash tips are excluded.
- **Passenger volume** peaked at **18:00** in May, with **10,722.35 recorded passengers per day** in that hour. The denominator is all 31 calendar days.
- **Occupancy** peaked at **02:00**, with **1.4541 passengers per eligible trip**. Counts were positive on 95.40% of May trips. Dropping trips with zero reported passengers from Gold would remove **$1,534,041.40** in May charges.

## 1. Average of the monthly `total_amount` totals

**Answer: US$ 90,120,269.65 per month** (average of the 5 monthly totals, US$ 90,120,269.646 with three decimal places).

Each trip counts in its pickup month. Sums use `DECIMAL(38,6)`, and negative and large amounts are kept to preserve the charges exactly as recorded.

The mean charge per trip divides each month's total by the number of trips in that month.

| Pickup month | Trips | Total (US$) | US$ per trip | Trips below US$0 | Negative sum (US$) | Maximum (US$) |
|---|---:|---:|---:|---:|---:|---:|
| 2023-01 | 3,066,726 | 82,863,594.11 | 27.02 | 25,204 | -604,996.84 | 1,169.40 |
| 2023-02 | 2,914,003 | 78,381,600.43 | 26.90 | 24,903 | -593,324.65 | 2,208.10 |
| 2023-03 | 3,403,660 | 94,634,027.66 | 27.80 | 29,760 | -729,063.73 | 2,100.00 |
| 2023-04 | 3,288,248 | 92,956,843.11 | 28.27 | 29,763 | -752,790.49 | 2,451.00 |
| 2023-05 | 3,513,645 | 101,765,282.92 | 28.96 | 31,777 | -808,129.06 | 6,304.90 |
| **Sum** | 16,186,282 | 450,601,348.23 | | 141,407 | -3,488,304.77 | |
| **Average of 5 months** | | 90,120,269.646 | | | | |

With trips as the denominator, the average amount would be US$ 27.84 per trip (450,601,348.23 / 16,186,282). In the main answer, every month has the same weight.

## 2. Passenger volume and occupancy by pickup hour in May 2023

The table shows the averages per pickup hour. For the whole month, 1.3830 passengers per eligible trip.

The average includes trips from any file with a May pickup and a non-null, non-zero `passenger_count`. Coverage is the share of the hour's trips that enter the average.

The last two columns divide the recorded passengers in each hour by eligible trips and by all 31 calendar days, respectively. The May row combines all hours. These counts measure recorded boardings. They cannot identify unique riders or unmet demand.

| Hour | Trips | Nulls | Zeros | Eligible | Coverage | Passengers | Per eligible trip | Per day |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 00 | 94,074 | 3,275 | 1,017 | 89,782 | 95.44% | 128,112 | 1.4269 | 4,132.65 |
| 01 | 61,343 | 2,306 | 647 | 58,390 | 95.19% | 83,857 | 1.4362 | 2,705.06 |
| 02 | 39,692 | 1,620 | 458 | 37,614 | 94.76% | 54,693 | 1.4541 | 1,764.29 |
| 03 | 26,083 | 1,250 | 262 | 24,571 | 94.20% | 35,650 | 1.4509 | 1,150.00 |
| 04 | 18,024 | 1,717 | 176 | 16,131 | 89.50% | 22,646 | 1.4039 | 730.52 |
| 05 | 20,303 | 1,549 | 273 | 18,481 | 91.03% | 23,719 | 1.2834 | 765.13 |
| 06 | 49,490 | 2,624 | 979 | 45,887 | 92.72% | 57,865 | 1.2610 | 1,866.61 |
| 07 | 99,582 | 5,109 | 2,148 | 92,325 | 92.71% | 118,318 | 1.2815 | 3,816.71 |
| 08 | 135,525 | 6,367 | 2,950 | 126,208 | 93.13% | 163,493 | 1.2954 | 5,273.97 |
| 09 | 150,172 | 5,207 | 3,158 | 141,807 | 94.43% | 186,022 | 1.3118 | 6,000.71 |
| 10 | 162,487 | 4,383 | 3,355 | 154,749 | 95.24% | 208,480 | 1.3472 | 6,725.16 |
| 11 | 176,555 | 4,359 | 3,576 | 168,620 | 95.51% | 229,629 | 1.3618 | 7,407.39 |
| 12 | 190,263 | 4,639 | 3,701 | 181,923 | 95.62% | 250,255 | 1.3756 | 8,072.74 |
| 13 | 194,824 | 4,669 | 3,958 | 186,197 | 95.57% | 257,838 | 1.3848 | 8,317.35 |
| 14 | 211,942 | 5,175 | 4,251 | 202,516 | 95.55% | 281,460 | 1.3898 | 9,079.35 |
| 15 | 216,567 | 5,383 | 4,257 | 206,927 | 95.55% | 290,038 | 1.4016 | 9,356.06 |
| 16 | 216,398 | 5,364 | 3,985 | 207,049 | 95.68% | 289,587 | 1.3986 | 9,341.52 |
| 17 | 236,207 | 5,986 | 4,110 | 226,111 | 95.73% | 314,258 | 1.3898 | 10,137.35 |
| 18 | 250,490 | 6,137 | 4,128 | 240,225 | 95.90% | 332,393 | 1.3837 | 10,722.35 |
| 19 | 224,290 | 5,002 | 3,489 | 215,799 | 96.21% | 300,485 | 1.3924 | 9,693.06 |
| 20 | 198,821 | 4,257 | 2,723 | 191,841 | 96.49% | 268,770 | 1.4010 | 8,670.00 |
| 21 | 203,316 | 4,868 | 2,458 | 195,990 | 96.40% | 278,204 | 1.4195 | 8,974.32 |
| 22 | 189,027 | 5,595 | 2,100 | 181,332 | 95.93% | 258,812 | 1.4273 | 8,348.77 |
| 23 | 148,170 | 4,955 | 1,566 | 141,649 | 95.60% | 201,439 | 1.4221 | 6,498.03 |
| **May** | 3,513,645 | 101,796 | 59,725 | 3,352,124 | 95.40% | 4,636,023 | 1.3830 | 149,549.13 |

Coverage per hour: lowest at 04h (89.50%) and highest at 20h (96.49%). The difference in coverage limits how far the averages generalize. The number of passengers in the excluded trips is unknown.

Counting zeros as zero passengers and keeping nulls out, the May average would be 1.3588 (3,411,849 trips with `passenger_count` filled in), versus 1.3830 under the adopted rule.

### Distribution of `passenger_count` in May

| passenger_count | Trips |
|---:|---:|
| null | 101,796 |
| 0 | 59,725 |
| 1 | 2,568,165 |
| 2 | 521,903 |
| 3 | 125,505 |
| 4 | 63,671 |
| 5 | 44,480 |
| 6 | 28,370 |
| 7 | 10 |
| 8 | 17 |
| 9 | 3 |

The 30 trips with 7 or more passengers were kept. The monthly average was 1.383011. With only 1 to 6 passengers, it would be 1.382953 (difference of 0.000057).

## 3. App trips and passenger coverage by month

**Answer: 2.65% of the trips were Flex Fare**, requested in an app at an upfront price. They arrive without a passenger count, so the averages above leave them out. [Three years later](app_trips.md) they were about a quarter of the trips.

Eligible trips have a non-null, non-zero `passenger_count`. Coverage is their share. The report job adds a warning when a month falls below the limit in the configuration.

| Pickup month | Trips | Flex Fare | Share | Flex Fare charges (US$) | Eligible | Coverage |
|---|---:|---:|---:|---:|---:|---:|
| 2023-01 | 3,066,726 | 71,743 | 2.34% | 2,090,131.14 | 2,943,819 | 95.99% |
| 2023-02 | 2,914,003 | 76,817 | 2.64% | 2,154,932.35 | 2,789,908 | 95.74% |
| 2023-03 | 3,403,660 | 87,619 | 2.57% | 2,595,633.57 | 3,257,677 | 95.71% |
| 2023-04 | 3,288,248 | 90,690 | 2.76% | 2,738,268.57 | 3,140,608 | 95.51% |
| 2023-05 | 3,513,645 | 101,796 | 2.90% | 3,257,262.93 | 3,352,124 | 95.40% |

## Internal cross-check

SQL and PySpark use the same input rows. For passenger averages, daily volume and coverage, differences below 1e-12 or nulls in both calculations are accepted.

- [OK] Trips, total charges and mean charge per trip by month
- [OK] Period sum and average of the monthly totals
- [OK] Trip count and average amount per trip (difference < 0.000001)
- [OK] Counts, passengers per trip, daily volume and coverage per hour in May
- [OK] May daily volume and passenger average counting zeros
- [OK] Trips and total charges by month in both Gold tables

For the original five files, the [acceptance checks](../validation/check_acceptance.py) compare the primary metrics with fixed values. The [DuckDB queries](exploration.md#reproduce-locally) also cover the two additional measures.

## Reproduce these results

From the project root, use a Python 3.12 virtual environment. The first line installs this project and DuckDB, without Spark.

```bash
python -m pip install -e .
python -m analysis.reproduce
python -m analysis.midtown reference
```

The first run downloads about 264 MB into `data/`. Each run verifies the file hashes, runs the report SQL on the Parquets and compares every table with this page at displayed precision. Open `results/local-answers.md`. The local report works offline once the verified files are cached.
