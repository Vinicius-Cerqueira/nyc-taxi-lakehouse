# Flex Fare: where the growth in yellow taxi trips is

[Overview](../README.md) · [DuckDB query](app_trips.sql) · [Run it](#reproduce-the-counts) · [Tests](../tests/test_app_trips.py)

New York's yellow taxis recorded 17.1% more trips in the first half of 2026 than in the first half of 2023. Outside Flex Fare, a price agreed before the trip, they recorded 10.3% fewer. Among the trips with a passenger count, which Flex Fare trips never have, they recorded 9.1% fewer.

This study checks the [lakehouse](answers.md) from outside. DuckDB reads the public files directly, shares no code with the pipeline and counts each trip in the month of its file. The lakehouse counts it in its pickup month. The totals differ by up to 55 trips in a half-year, and the percentages are the same.

![New York yellow taxi trips, first half of 2026 against first half of 2023. All trips rose 17.1%, from 19.5 to 22.8 million. Flex Fare trips went from 0.5 to 5.8 million. Trips outside Flex Fare fell 10.3%, from 19.0 to 17.0 million.](../docs/app-trips.svg)

## The counts

| January–June | All trips | Flex Fare | Share | Outside Flex Fare | With a passenger count |
| --- | ---: | ---: | ---: | ---: | ---: |
| 2023 | 19,493,620 | 528,552 | 2.7% | 18,965,068 | 18,637,356 |
| 2024 | 20,332,093 | 1,975,985 | 9.7% | 18,356,108 | 18,134,999 |
| 2025 | 24,083,384 | 5,418,601 | 22.5% | 18,664,783 | 18,525,802 |
| 2026 | 22,836,530 | 5,825,780 | 25.5% | 17,010,750 | 16,935,471 |
| **2023 to 2026** | **+17.1%** | **11.0x** | | **−10.3%** | **−9.1%** |

Both half-years have 181 days. In each of the six pairs of months, the total rose by at least 16.0% and the trips outside Flex Fare fell by at least 5.2%. The path was not a straight line. The first half of 2025 had more trips than the first half of 2026, and the trips outside Flex Fare recovered a little that year before reaching their lowest point.

Each row in a file is one trip record. It counts in the month named by its file. The city's Taxi and Limousine Commission (TLC) publishes no trip ID, so nothing is deduplicated.

## What Flex Fare is

Flex Fare is `payment_type = 0` in the trip files. TLC's [2024 rules](https://www.nyc.gov/assets/tlc/downloads/pdf/flex_fare_rule_package_08_14_24.pdf) define it as a trip requested in a licensed e-hail app, with a binding upfront price instead of the meter.

**Did code 0 already mean Flex Fare in 2023?** Yes. The current [yellow taxi dictionary](https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf), revised on November 5, 2026, lists `0 = Flex Fare trip`. So does the dictionary attached to the [2023 trips on NYC Open Data](https://data.cityofnewyork.us/Transportation/2023-Yellow-Taxi-Trip-Data/4b4i-vvec), in a file last saved on December 14, 2023. A [2018 revision](https://cdn.muckrock.com/outbound_composer_attachments/tosfeathers/95263/data_dictionary_trip_records_yellow.pdf) lists only codes 1 to 6.

**Who sent the requests?** Only the June 2026 file says. It is the first with a `request_source` column.

| `request_source` | Meaning | Flex Fare trips | Share |
| --- | --- | ---: | ---: |
| HV0003 | Uber | 927,698 | 91.5% |
| A | Company's own app | 76,711 | 7.6% |
| EH0004 | Another e-hail company | 8,107 | 0.8% |
| CC | Call center | 664 | 0.1% |
| empty | Not recorded | 320 | 0.0% |

Uber requests account for 927,698 of the 3,837,248 trips in that file, or 24.2%. TLC's [high-volume dictionary](https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_hvfhs.pdf) gives `HV0003` as Uber. The other codes are in the yellow taxi dictionary. For the 41 earlier months, "requested in an app" rests on the dictionaries and the rules. No field in those files shows it.

## What the counts do not show

- **New riders.** The files cannot tell a rider that an app brought to taxis from one who would have hailed the same taxi on the street.
- **Every app request.** Flex Fare is a kind of fare and not a channel. Everything else is "outside Flex Fare". TLC's rules also allow a metered trip requested in an app, and it stays in that group. In June 2026 `request_source` is empty on all 2,823,748 of them, so they cannot be counted.
- **Who used Flex Fare in 2023.** TLC's [final pilot report](https://www.nyc.gov/assets/tlc/downloads/pdf/flex_fare_pilot_report_09_2023.pdf), from September 2023, says that Access-A-Ride, New York's public paratransit service, made up "just over 50% of Flex Fare trips". The trip files do not mark those trips.

## Is any ride counted twice?

**Once as Flex Fare and once from the meter?** Then the Flex Fare trip would have a twin outside Flex Fare with the same zones, distance and times. In June 2026, 0.92% of Flex Fare trips have such a look-alike. Moving their clock by 10 or 30 minutes breaks every true pair, and still 0.88% to 0.92% have one. That is the level that chance produces in a busy city. Asking for the same drop-off time as well gives 0.25%, against 0.23% to 0.24% by chance. The difference is a few hundred trips in a million, too few to move the counts above.

| Flex Fare clock | Same zones, distance and pickup time | Share | Same drop-off time too | Share |
| --- | ---: | ---: | ---: | ---: |
| As recorded | 9,320 | 0.92% | 2,558 | 0.25% |
| 10 minutes earlier | 9,340 | 0.92% | 2,437 | 0.24% |
| 10 minutes later | 9,188 | 0.91% | 2,429 | 0.24% |
| 30 minutes earlier | 9,090 | 0.90% | 2,294 | 0.23% |
| 30 minutes later | 8,917 | 0.88% | 2,315 | 0.23% |

Two trips match when their distances differ by up to 0.1 mile and their times by up to 60 seconds. A ride recorded with very different values on each side would escape this test.

**Twice from the same side?** A negative total usually reverses an earlier charge. A repeated row has the provider, times, zones and distance of another one. Without both kinds of rows, the total rose 17.4% and the trips outside Flex Fare fell 10.2%.

| First half | Flex Fare refunds | Other refunds | Flex Fare repeats | Other repeats | All trips left | Left outside Flex Fare |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 2023 | 175 | 172,250 | 0 | 8 | 19,321,187 | 18,792,810 |
| 2026 | 49 | 132,594 | 16,086 | 15 | 22,687,786 | 16,878,141 |
| **2023 to 2026** | | | | | **+17.4%** | **−10.2%** |

Nearly every repeat comes from one week. From May 10 to 16, 2026, one provider sent 16,086 Flex Fare trips twice, with the same fare and with the total doubled in one of the copies.

## What this does to a pipeline

The 42 files hold 151,039,078 trip records. In all of them, `passenger_count` is missing on every Flex Fare trip and on no other trip. The column is still there, with the same type, so a schema check passes. But the share of trips with a passenger count above zero fell from 95.4% in May 2023 to 73.3% in June 2026.

**A routine filter then reverses the trend.** Dropping the rows without a passenger count turns 17.1% more trips into 9.1% fewer. Both filters above select different trips, and neither answers how many trips there were. The pipeline therefore keeps every row, and only the occupancy columns leave out the trips without a count.

The lakehouse measures the coverage. Its [`gold_monthly_trips`](../docs/architecture.md#what-a-consumer-can-rely-on) table counts trips by pickup month and type of fare, and the [report job](run_analysis.py) warns about the months below a configured limit, now 90%. In these files that limit was first crossed in March 2024, at 87.0%.

## Reproduce the counts

Use Python 3.12 at the repository root.

```bash
python -m pip install duckdb==1.5.5
python -m analysis.app_trips
```

The command reads the needed columns of the 12 files behind the headline over HTTP and saves nothing. It took 23 seconds here. It fails if a computed line is not on this page. Two options go further:

- `--all` counts the 42 months. It takes 11 minutes because it pauses twice. TLC's server answered HTTP 403 for some minutes after about 250 requests in a row.
- `--rows` looks for negative totals and repeated rows in the 12 files. It reads about 620 MB, which took two and a half minutes here.

Reading part of a file leaves no way to check its SHA-256. The [script](app_trips.py) pins the ETag, the size and the number of rows of each file instead, and names every file that TLC has replaced since. The counts describe the pinned versions only.

The [tests](../tests/test_app_trips.py) download nothing. They run the queries on synthetic files and check every number in this text against the tables. When the files are in the local cache, they also recount nine of the 42 months. TLC's website refuses `curl`, so open its documents in a browser.

## Monthly counts

Passenger coverage is the share of trips with a passenger count above zero.

| File | All trips | Flex Fare | Share | Outside Flex Fare | With a passenger count | Passenger coverage |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 2023-01 | 3,066,766 | 71,743 | 2.3% | 2,995,023 | 2,943,859 | 96.0% |
| 2023-02 | 2,913,955 | 76,817 | 2.6% | 2,837,138 | 2,789,861 | 95.7% |
| 2023-03 | 3,403,766 | 87,619 | 2.6% | 3,316,147 | 3,257,782 | 95.7% |
| 2023-04 | 3,288,250 | 90,690 | 2.8% | 3,197,560 | 3,140,610 | 95.5% |
| 2023-05 | 3,513,649 | 101,796 | 2.9% | 3,411,853 | 3,352,128 | 95.4% |
| 2023-06 | 3,307,234 | 99,887 | 3.0% | 3,207,347 | 3,153,116 | 95.3% |
| 2023-07 | 2,907,108 | 85,086 | 2.9% | 2,822,022 | 2,778,290 | 95.6% |
| 2023-08 | 2,824,209 | 87,886 | 3.1% | 2,736,323 | 2,694,425 | 95.4% |
| 2023-09 | 2,846,722 | 140,225 | 4.9% | 2,706,497 | 2,667,361 | 93.7% |
| 2023-10 | 3,522,285 | 154,929 | 4.4% | 3,367,356 | 3,320,722 | 94.3% |
| 2023-11 | 3,339,715 | 132,675 | 4.0% | 3,207,040 | 3,165,597 | 94.8% |
| 2023-12 | 3,376,567 | 180,003 | 5.3% | 3,196,564 | 3,154,114 | 93.4% |
| 2024-01 | 2,964,624 | 140,162 | 4.7% | 2,824,462 | 2,792,997 | 94.2% |
| 2024-02 | 3,007,526 | 185,610 | 6.2% | 2,821,916 | 2,787,822 | 92.7% |
| 2024-03 | 3,582,628 | 426,190 | 11.9% | 3,156,438 | 3,116,066 | 87.0% |
| 2024-04 | 3,514,289 | 408,576 | 11.6% | 3,105,713 | 3,066,122 | 87.2% |
| 2024-05 | 3,723,833 | 404,666 | 10.9% | 3,319,167 | 3,279,419 | 88.1% |
| 2024-06 | 3,539,193 | 410,781 | 11.6% | 3,128,412 | 3,092,573 | 87.4% |
| 2024-07 | 3,076,903 | 278,989 | 9.1% | 2,797,914 | 2,768,819 | 90.0% |
| 2024-08 | 2,979,183 | 258,667 | 8.7% | 2,720,516 | 2,694,249 | 90.4% |
| 2024-09 | 3,633,030 | 483,731 | 13.3% | 3,149,299 | 3,118,953 | 85.8% |
| 2024-10 | 3,833,771 | 393,895 | 10.3% | 3,439,876 | 3,404,106 | 88.8% |
| 2024-11 | 3,646,369 | 373,674 | 10.2% | 3,272,695 | 3,244,325 | 89.0% |
| 2024-12 | 3,668,371 | 326,291 | 8.9% | 3,342,080 | 3,311,683 | 90.3% |
| 2025-01 | 3,475,226 | 540,149 | 15.5% | 2,935,077 | 2,910,421 | 83.7% |
| 2025-02 | 3,577,543 | 806,937 | 22.6% | 2,770,606 | 2,748,855 | 76.8% |
| 2025-03 | 4,145,257 | 916,663 | 22.1% | 3,228,594 | 3,205,879 | 77.3% |
| 2025-04 | 3,970,553 | 745,730 | 18.8% | 3,224,823 | 3,201,722 | 80.6% |
| 2025-05 | 4,591,845 | 1,196,176 | 26.1% | 3,395,669 | 3,371,702 | 73.4% |
| 2025-06 | 4,322,960 | 1,212,946 | 28.1% | 3,110,014 | 3,087,223 | 71.4% |
| 2025-07 | 3,898,963 | 1,038,755 | 26.6% | 2,860,208 | 2,839,664 | 72.8% |
| 2025-08 | 3,574,091 | 886,234 | 24.8% | 2,687,857 | 2,670,585 | 74.7% |
| 2025-09 | 4,251,015 | 1,067,195 | 25.1% | 3,183,820 | 3,161,634 | 74.4% |
| 2025-10 | 4,428,699 | 990,887 | 22.4% | 3,437,812 | 3,415,502 | 77.1% |
| 2025-11 | 4,181,444 | 1,014,740 | 24.3% | 3,166,704 | 3,146,762 | 75.3% |
| 2025-12 | 4,305,006 | 1,195,482 | 27.8% | 3,109,524 | 3,090,697 | 71.8% |
| 2026-01 | 3,724,889 | 1,088,058 | 29.2% | 2,636,831 | 2,622,044 | 70.4% |
| 2026-02 | 3,399,866 | 1,023,317 | 30.1% | 2,376,549 | 2,363,665 | 69.5% |
| 2026-03 | 3,952,451 | 945,748 | 23.9% | 3,006,703 | 2,993,736 | 75.7% |
| 2026-04 | 3,831,240 | 799,786 | 20.9% | 3,031,454 | 3,019,762 | 78.8% |
| 2026-05 | 4,090,836 | 955,371 | 23.4% | 3,135,465 | 3,122,932 | 76.3% |
| 2026-06 | 3,837,248 | 1,013,500 | 26.4% | 2,823,748 | 2,813,332 | 73.3% |
