# Flex Fare: where the growth in yellow taxi trips is

[Overview](../README.md) · [Results](answers.md) · [DuckDB query](app_trips.sql) · [Run it](#reproduce-the-counts) · [Tests](../tests/test_app_trips.py)

From January to October, New York's yellow taxis had 20.1% more trip records in 2026 than in 2023. All of the growth is in Flex Fare, a price agreed before the trip. Part of it may be no growth at all: since July 13, 2026, one provider seems to send some Flex Fare rides twice. The estimated rides rose 19.3%. The files of 2023 are short, and [the comparable growth of the records is about 18.6%](missing_days.md).

![Estimated New York yellow taxi rides, January to October 2026 against 2023. All rides rose 19.3%, from 31.3 to 37.4 million. Flex Fare rides went from 1.0 to 10.2 million. Rides outside Flex Fare fell 10.5%, from 30.3 to 27.2 million.](../docs/app-trips.svg)

This study checks the [lakehouse](answers.md) from outside. DuckDB reads the public files directly, with its own queries. Only the list of files comes from the pipeline. The study counts each record in the month of its file, and the lakehouse counts it in its pickup month. The totals of a year differ by less than a hundred records, and the percentages are the same.

## The counts

| January–October | All trips | Flex Fare | Share | Outside Flex Fare | Passenger count above zero |
| --- | ---: | ---: | ---: | ---: | ---: |
| 2023 | 31,593,944 | 996,678 | 3.2% | 30,597,266 | 30,098,154 |
| 2024 | 33,854,980 | 3,391,267 | 10.0% | 30,463,713 | 30,121,126 |
| 2025 | 40,236,152 | 9,401,672 | 23.4% | 30,834,480 | 30,613,187 |
| 2026 | 37,945,493 | 10,231,831 | 27.0% | 27,713,662 | 27,599,610 |
| **2023 to 2026** | **+20.1%** | **10.3x** | | **−9.4%** | **−8.3%** |

Both years are compared on the same 304 days of the calendar, but [the files of 2023 miss three days and a half of September](missing_days.md). In each of the ten months, 2026 had at least 16.0% more records than 2023. Outside Flex Fare, September fell only 0.8% against its short base, and each of the other nine months fell at least 5.2%. The path was not a straight line. 2025 had more records than 2026.

These are records, as the city's Taxi and Limousine Commission (TLC) publishes them. [The estimated rides](#is-any-ride-counted-twice) rose 19.3%, and the ones outside Flex Fare fell 10.5%.

## What Flex Fare is

Flex Fare is `payment_type = 0` in the trip files. TLC's [2024 rules](https://www.nyc.gov/assets/tlc/downloads/pdf/flex_fare_rule_package_08_14_24.pdf) define it as a trip requested in a licensed e-hail app, with a binding upfront price instead of the meter.

**Did code 0 already mean Flex Fare in 2023?** Yes. The current [yellow taxi dictionary](https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf), revised on November 5, 2026, lists `0 = Flex Fare trip`. So does the dictionary attached to the [2023 trips on NYC Open Data](https://data.cityofnewyork.us/Transportation/2023-Yellow-Taxi-Trip-Data/4b4i-vvec), in a file last saved on December 14, 2023. A [2018 revision](https://cdn.muckrock.com/outbound_composer_attachments/tosfeathers/95263/data_dictionary_trip_records_yellow.pdf) lists only codes 1 to 6.

**Who sent the requests?** The files say so since June 2026, in a `request_source` column.

| `request_source` | Meaning | 2026-06 | 2026-07 | 2026-08 | 2026-09 | 2026-10 | Share in 2026-10 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| HV0003 | Uber | 927,698 | 739,048 | 628,774 | 709,010 | 751,592 | 56.7% |
| HV0005 | Lyft | 0 | 0 | 181,233 | 408,034 | 485,538 | 36.7% |
| A | Company's own app | 76,711 | 223,309 | 103,753 | 63,426 | 76,191 | 5.8% |
| EH0004 | Another e-hail company | 8,107 | 6,409 | 6,253 | 8,733 | 10,202 | 0.8% |
| CC | Call center | 664 | 642 | 573 | 580 | 573 | 0.0% |
| empty | Not recorded | 320 | 310 | 332 | 321 | 362 | 0.0% |
| EH0010 | Another e-hail company | 0 | 9 | 263 | 309 | 272 | 0.0% |

**In October 2026, Uber and Lyft sent 1,237,130 of the 4,366,094 trips in the file, or 28.3%.** Lyft's code first appears in August. TLC's [high-volume dictionary](https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_hvfhs.pdf) gives `HV0003` as Uber and `HV0005` as Lyft. The other codes are in the yellow taxi dictionary. For the earlier months, "requested in an app" rests on the dictionaries and the rules. No field in those files shows it.

## Is any ride counted twice?

**Very probably, since July 13, 2026.** One provider, `VendorID` 1, sends pairs of a Flex Fare record and an ordinary one. Both have the same provider, pickup and drop-off times to the second, zones, distance and fare. They always differ in payment type and passenger count, and usually in the total, so a search for repeated rows does not find them. TLC publishes no trip ID, so this is a conclusion and not a fact of the files. [Chance does not explain it](ride_key.md#do-different-rides-share-a-key).

| File | Flex Fare rides with a second record | Share of Flex Fare | Share of all records |
| --- | ---: | ---: | ---: |
| 2026-06 | 0 | 0.0% | 0.0% |
| 2026-07 | 58,380 | 6.0% | 1.7% |
| 2026-08 | 86,858 | 9.4% | 2.6% |
| 2026-09 | 112,068 | 9.4% | 2.9% |
| 2026-10 | 129,894 | 9.8% | 3.0% |

The lakehouse looks for the same pairs in [every month](answers.md#month-by-month). Before July 2026 it finds none.

**Could other rides have two records that differ a little?** Then a Flex Fare trip would have a look-alike outside Flex Fare, from any provider, with the same zones, a distance within 0.1 mile and times within 60 seconds. Moving its clock by 10 or 30 minutes breaks every true pair and shows how many look-alikes chance produces. In October 2026, 132,018 Flex Fare trips have a look-alike that also ends at the same time. The pairs above explain 129,894 of them. The other 2,124 are what chance produces.

| Flex Fare clock | Same zones, distance and pickup time | Share | Same drop-off time too | Share |
| --- | ---: | ---: | ---: | ---: |
| As recorded | 138,437 | 10.45% | 132,018 | 9.97% |
| 10 minutes earlier | 10,861 | 0.82% | 2,633 | 0.20% |
| 10 minutes later | 10,832 | 0.82% | 2,701 | 0.20% |
| 30 minutes earlier | 10,867 | 0.82% | 2,609 | 0.20% |
| 30 minutes later | 10,367 | 0.78% | 2,438 | 0.18% |

**How many rides are there?** Records with the same provider, times, zones and distance count as one ride. That is an estimate, and [other rules](ride_key.md) change it little. Most of the others are refunds, with a negative total that reverses a charge. A repeat is on the same side of Flex Fare, and a second record is on the other side.

| Year | Records | Refunds | Repeats | Second records | Rides | Rides outside Flex Fare |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 2023 | 31,593,944 | 266,284 | 9 | 0 | 31,327,651 | 30,330,973 |
| 2024 | 33,854,980 | 419,865 | 15,919 | 0 | 33,419,196 | 30,043,970 |
| 2025 | 40,236,152 | 634,094 | 10 | 0 | 39,602,048 | 30,200,377 |
| 2026 | 37,945,493 | 171,919 | 16,116 | 387,200 | 37,370,258 | 27,154,513 |
| **2023 to 2026** | **+20.1%** | | | | **+19.3%** | **−10.5%** |

Nearly every repeat comes from three weeks. In September and October 2024, 15,913 rides have a second record with little more than the surcharges, nearly all of them from `VendorID` 2 and from two weeks. From May 10 to 16, 2026, `VendorID` 1 sent 16,086 Flex Fare rides twice, with the same fare and with the total doubled in one of the copies.

**Second records also add to the charges.** The ordinary records of those 387,200 pairs hold US$ 9.7 million of the charges of July to October 2026. The files do not say which of the two totals is right, and they do not show that a passenger paid twice.

## What the counts do not show

- **New riders.** The files cannot tell a rider that an app brought to taxis from one who would have hailed the same taxi on the street.
- **Every app request.** Flex Fare is a kind of fare and not a channel. TLC's rules also allow a metered trip requested in an app, and it stays outside Flex Fare. `request_source` is empty on all of those trips, so they cannot be counted.
- **Why a provider would send a ride twice.** The files have no field for it, and TLC's page did not mention it on December 31, 2026.
- **Who used Flex Fare in 2023.** TLC's [final pilot report](https://www.nyc.gov/assets/tlc/downloads/pdf/flex_fare_pilot_report_09_2023.pdf), from September 2023, says that Access-A-Ride, New York's public paratransit service, made up "just over 50% of Flex Fare trips". The trip files do not mark those trips.

## What this does to a pipeline

The 46 files hold 166,148,041 trip records. In all of them, `passenger_count` is missing on every Flex Fare trip and on no other trip. The column is still there, with the same type, so a schema check passes. But the share of records with a passenger count above zero fell from 95.4% in May 2023 to 69.4% in October 2026.

**One filter then reverses the trend.** Keeping only the rows with a passenger count above zero turns 20.1% more trips into 8.3% fewer. Dropping only the missing counts gives 9.4% fewer, because they are exactly the Flex Fare trips. Both filters also drop the Flex Fare record of a ride that was sent twice. [Microsoft's tutorial](https://github.com/MicrosoftDocs/azure-docs/blob/main/articles/synapse-analytics/get-started-analyze-spark.md) and the [Data Engineering Zoomcamp](https://github.com/DataTalksClub/data-engineering-zoomcamp/blob/main/cohorts/2024/02-workflow-orchestration/homework.md) teach that filter on the New York taxi files. They taught it before Flex Fare grew.

The pipeline therefore keeps every row and measures what a consumer has to know. Its [`gold_monthly_trips`](../docs/architecture.md#what-a-consumer-can-rely-on) table has the coverage, the rides and the records that repeat one, by pickup month and type of fare, and the [report job](run_analysis.py) warns about them. The limit for the coverage is 90%. It was first crossed in March 2024, at 87.0%.

## Reproduce the counts

Use Python 3.12 at the repository root.

```bash
python -m pip install -e .
python -m analysis.app_trips
```

The command reads the needed columns of six files over HTTP, October 2023 and June to October 2026, and saves nothing. It took 25 seconds here. It shows who sent the requests, the rides with two records in October and the counts of these months. It fails if a computed line is not on this page.

```bash
python -m analysis.app_trips --all
```

With `--all` it computes every table of this page from the files in `data/`, 2.9 GB. It downloads the ones that [the results](answers.md#reproduce-these-results) did not leave there and checks their SHA-256.

Reading part of a file leaves no way to check its hash. The [script](app_trips.py) compares the ETag, the size and the number of rows with the approved version instead, and names every file that TLC has replaced since. Its server refuses requests for some minutes after about 250 in a row, so the first command stays small.

The [tests](../tests/test_app_trips.py) download nothing. They run the queries on synthetic files and check every number in this text against the tables. When the files are in the local cache, they also recount every table.

## Monthly counts

Passenger coverage is the share of records with a passenger count above zero.

| File | All trips | Flex Fare | Share | Outside Flex Fare | Passenger count above zero | Passenger coverage |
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
| 2026-07 | 3,530,109 | 969,727 | 27.5% | 2,560,382 | 2,551,780 | 72.3% |
| 2026-08 | 3,336,716 | 921,181 | 27.6% | 2,415,535 | 2,408,057 | 72.2% |
| 2026-09 | 3,876,044 | 1,190,413 | 30.7% | 2,685,631 | 2,675,094 | 69.0% |
| 2026-10 | 4,366,094 | 1,324,730 | 30.3% | 3,041,364 | 3,029,208 | 69.4% |
