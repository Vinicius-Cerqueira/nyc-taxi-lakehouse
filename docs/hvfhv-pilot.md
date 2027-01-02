# Uber and Lyft rides: what was measured, and what is still a hypothesis

[Overview](../README.md) · [The study](../analysis/uber_lyft.md) · [Tables](uber-lyft/README.md) · [Green taxis](../analysis/green.md) · [Decisions](decisions.md)

This page began as the design of a pilot. [The study](../analysis/uber_lyft.md) has answered its question for October 2026, and [September repeats most of it](#september-next-to-october). **No pipeline or table of the lakehouse reads these files.** The [list of observed versions](../config/hvfhv_manifest.json) says `pending`, and the lakehouse still refuses a file with this name.

## Measured

**The first look repeats.** It had counted by file, and the same file gives the same counts and percentiles again, to the second. Counting by local pickup month changes nothing: every pickup in the file is in October, the September file ends on September 30 at 23:59:59, and TLC has not published November.

| Service | Records | A time missing | Negative | Zero | Positive | Usable | Coverage | Unknown place |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Uber | 16,273,187 | 0 | 173,470 | 327 | 16,099,390 | 16,099,717 | 98.93% | 844 |
| Lyft | 6,438,383 | 0 | 93,127 | 114 | 6,345,142 | 6,345,256 | 98.55% | 741 |

Usable means that both times are there and that the request is not after the pickup. A zero is usable. A negative interval is never turned into zero.

**What the minimums leave out.** A zone is compared with 1,000 usable trips of each service, and a zone in some hours with 200 in each of four weeks. With 200 trips, the 90th percentile of a week lies between the true 86th and 94th in 95 of 100 samples.

| Compared | Kept | Of | Usable trips kept | Left out |
| --- | ---: | ---: | ---: | ---: |
| Zones | 245 | 261 | 22,421,735 | 0.10% |
| Zones by hours and type of day | 1,714 | 2,588 | 21,061,277 | 6.16% |

### The same mix on both sides

Each combination of zone, hours and type of day gets the same weight for Uber and for Lyft. What is left of the city's gap is not about where and when each one drives:

| The whole city | Trips | Sooner at the median | Sooner at the 90th percentile |
| --- | ---: | ---: | ---: |
| As recorded | 22,444,973 | Uber, 24 s | Lyft, 69 s |
| The mix of all trips | 22,443,386 | Uber, 24 s | Lyft, 68 s |
| Uber's mix | 22,443,386 | Uber, 24 s | Lyft, 65 s |
| Lyft's mix | 22,443,386 | Uber, 22 s | Lyft, 75 s |
| The mix of all trips, hour by hour | 22,441,341 | Uber, 25 s | Lyft, 66 s |

These are percentiles of the weighted trips. An average of the percentiles of each zone would be another number.

### Who was ahead in every week

The same combinations, by who had the lower time in all of the four weeks. By chance, one in eight would have the same service ahead four times at one percentile.

| Zone, hours and type of day | Compared | Uber at both | Lyft at both | Uber at the median, Lyft at P90 | Lyft at the median, Uber at P90 | Not the same every week |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Central Manhattan | 433 | 231 | 4 | 60 | 0 | 138 |
| Everywhere else | 1,281 | 7 | 110 | 651 | 0 | 513 |

### Which conclusions survive another rule

The times of the city, and who was sooner in its two parts, when another rule decides which trips count:

| Which trips count | Trips | City, median of Uber and Lyft | City, P90 of Uber and Lyft | Central Manhattan, median | Central Manhattan, P90 | Everywhere else, median | Everywhere else, P90 | First three places |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Every usable interval | 22,444,973 | 4:30 and 4:54 | 10:38 and 9:29 | Uber, 51 s | Uber, 49 s | too close, 9 s | Lyft, 119 s | the same |
| No request on a full five minutes | 22,269,858 | 4:30 and 4:54 | 10:38 and 9:29 | Uber, 50 s | Uber, 49 s | too close, 8 s | Lyft, 118 s | the same |
| No driver there before the request | 22,302,060 | 4:30 and 4:54 | 10:36 and 9:30 | Uber, 51 s | Uber, 50 s | Uber, 10 s | Lyft, 115 s | the same |
| Neither of them | 22,213,208 | 4:30 and 4:54 | 10:36 and 9:30 | Uber, 51 s | Uber, 50 s | Uber, 10 s | Lyft, 115 s | the same |
| Negative intervals stay in the order | 22,711,570 | 4:27 and 4:51 | 10:36 and 9:27 | Uber, 50 s | Uber, 49 s | too close, 9 s | Lyft, 118 s | the same |
| No shared, wheelchair or MTA request | 22,292,324 | 4:29 and 4:53 | 10:35 and 9:28 | Uber, 51 s | Uber, 51 s | Uber, 10 s | Lyft, 116 s | the same |
| No pickup at JFK or LaGuardia | 21,599,873 | 4:26 and 4:52 | 10:21 and 9:18 | Uber, 51 s | Uber, 49 s | Uber, 12 s | Lyft, 112 s | others |
| Hours and days of the request | 22,444,973 | 4:30 and 4:54 | 10:38 and 9:29 | Uber, 51 s | Uber, 49 s | too close, 9 s | Lyft, 119 s | the same |

The rule without JFK and LaGuardia is about places, and not about intervals. Lyft's slow pickups stay shorter without them. The first three places are others, because these two were the first.

Outside central Manhattan, the gap at the median stays around [the limit of 10 seconds](#rules-fixed-before-september-was-read), between 8 and 12. So it depends on the rule whether the table names Uber there.

### Two engines

DuckDB computed the published tables. A [PySpark transformation](../src/sdp/hvfhv.py) has the same rules in its own code. [The comparison](../validation/compare_uber_lyft.py) ran on both whole files, at five levels from the city to a zone in some hours of one week. All counts were equal in the 31,447 groups of October and in the 28,883 of September, and every percentile was within a thousandth of a second, the limit set beforehand.

It found one mistake. The DuckDB version had called a record without a pickup time a weekend trip. No published number had used it, because neither file has such a record.

On a laptop with 4 threads, DuckDB took 20 seconds for October. PySpark took 222, and read the file again for each level. That says nothing about Databricks.

## September, next to October

[The rules](#rules-fixed-before-september-was-read) came first. For a place, the two shares are the trips over ten minutes, of Uber and of Lyft.

| What the study says | October 2026 | September 2026 | The same |
| --- | --- | --- | --- |
| New York City, half the trips | Uber, 24 s | Uber, 13 s | yes |
| New York City, nine in ten | Lyft, 69 s | Lyft, 94 s | yes |
| Central Manhattan, half the trips | Uber, 51 s | Uber, 39 s | yes |
| Central Manhattan, nine in ten | Uber, 49 s | Uber, 29 s | yes |
| Everywhere else, half the trips | too close, 9 s | too close, 2 s | yes |
| Everywhere else, nine in ten | Lyft, 119 s | Lyft, 144 s | yes |
| The same mix on both sides, half the trips | Uber, 22 to 25 s | Uber, 9 to 12 s, too close in 1 of 4 mixes | no |
| The same mix on both sides, nine in ten | Lyft, 65 to 75 s | Lyft, 92 to 106 s | yes |
| Most common order in all four weeks, outside central Manhattan | Uber at the median, Lyft at P90: 651 of 1,281 | Uber at the median, Lyft at P90: 281 of 1,205 | yes |
| LaGuardia Airport, weekdays 20:00–24:00 | 65.9% and 48.1%, 4 of 4 weeks | 55.3% and 37.5%, 4 of 4 weeks | yes |
| JFK Airport, weekends 20:00–24:00 | 34.7% and 32.5%, 4 of 4 weeks | 35.6% and 38.8%, 4 of 4 weeks | yes |
| Canarsie, weekdays 06:00–10:00 | 29.3% and 24.6%, 4 of 4 weeks | 29.9% and 19.9%, 2 of 4 weeks | no |
| First place in the list | LaGuardia Airport, weekdays 20:00–24:00 | LaGuardia Airport, weekdays 20:00–24:00 | yes |

11 of these 13 answers are the same in September 2026. About the two that are not, and about one that is:

- **The same mix, half the trips.** Uber is ahead in all four mixes, but by less than 10 seconds with Lyft's mix. As recorded, its lead is 13 seconds.
- **Canarsie.** Lyft had long pickups in 9% and 18% of its trips in the first and the third week. Each week had to reach 20%.
- **The most common order is less common.** It holds in half of the combinations in October, and in about a quarter of them in September. The opposite order never held in the four weeks of either month.

## The intervals below zero

In 266,597 records the request comes after the pickup. They are at most 4.1% (Lyft in Starrett City) of the records of a service in a compared zone, and 11.5% (Lyft in Times Sq/Theatre District, weekends 06:00–10:00) in a zone in some hours.

| Interval | Records | Request on a full minute | On a full five minutes | Driver there before the request | To an airport | Miles, mean | No arrival time |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Uber, negative | 173,470 | 90.9% | 85.3% | 99.9% | 31.5% | 10.3 | 0 |
| Uber, zero or positive | 16,099,717 | 2.4% | 1.0% | 0.7% | 4.6% | 4.9 | 0 |
| Lyft, negative | 93,127 | 40.3% | 35.2% | 99.9% | 27.9% | 10.8 | 50 |
| Lyft, zero or positive | 6,345,256 | 1.7% | 0.3% | 0.5% | 4.4% | 4.8 | 4 |

September has the same signs:

| Interval | Records | Request on a full minute | On a full five minutes | Driver there before the request | To an airport | Miles, mean | No arrival time |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Uber, negative | 176,064 | 95.9% | 89.7% | 100.0% | 31.0% | 10.3 | 0 |
| Uber, zero or positive | 15,236,491 | 2.5% | 1.0% | 0.7% | 4.7% | 5.0 | 0 |
| Lyft, negative | 73,719 | 44.3% | 39.2% | 100.0% | 21.4% | 9.8 | 0 |
| Lyft, zero or positive | 5,501,407 | 1.7% | 0.4% | 0.4% | 4.5% | 4.8 | 2 |

- **The driver was there first.** In 99.9% of them, the recorded arrival is before the request. If that arrival is right, the request time is not the moment when somebody asked for that car.
- **The round minute finds Uber's, and misses Lyft's.** The pilot took a request on a full five minutes for a possible booking. Uber's negative records have one in 85.3% of the cases, and Lyft's in 35.2%. In September it is 89.7% and 39.2%. So the rules above use both signs, apart and together.
- **The arrival time is not what the dictionary says.** TLC defines `on_scene_datetime` for accessible vehicles only. All but 54 records have it. Here it is a sign, and never part of an interval.

## Rules fixed before any zone was compared

- The interval is the pickup time minus the request time, in whole seconds.
- Month, hours and type of day come from the local pickup time.
- The hours change at 6, 10, 16 and 20. Three of these are borders of the [taxi fare](https://www.nyc.gov/site/tlc/passengers/taxi-fare.page): overnight from 20 to 6, and rush hour from 16 to 20.
- The four weeks are October 1–7, 8–14, 15–21 and 22–28. Each has five weekdays and a weekend. The last three days count in the month only.
- A long pickup takes more than ten minutes, a round number next to the 90th percentile of both services.
- A place is on the list when at least one in five trips of each service is a long pickup in each of the four weeks.
- The minimums came from the counts alone, before any interval by zone was read.

## Rules fixed before September was read

The study began with one month. To see if its answers repeat, the same method reads September 2026. This list, and [the code that compares both months](../analysis/uber_lyft.py), were [committed](https://github.com/Vinicius-Cerqueira/nyc-taxi-lakehouse/commit/d5c15ff) before any interval of September was read. Only its number of records and its first and last pickup times were known, from the footer of the file.

- **The method does not change.** The interval, the hours, the weeks, the minimums and the parts of the city are the ones above. The line of central Manhattan came after a first look at October. For September it was fixed in advance.
- **An answer is the same when both months name the same service.** A gap under 10 seconds names none, because each company sends its own times. This limit was chosen knowing October's gaps. It is a choice for reading the results, and not a measured error.
- **A place is the same when it is slow again.** One in five trips of each service has to take more than ten minutes in each of the four weeks.
- **Thirteen answers are compared:** the six of the first table of the study, two with the same mix on both sides, the most common order in all four weeks, the three places, and the first one of the list.
- **If LaGuardia is not slow again, the study stops recommending it first.** If one of the first six answers changes, the study says so at the top.

Each month has a holiday on a Monday, and it counts as a weekday: Labor Day on September 7, and Columbus Day on October 12.

## Still a hypothesis

- **The negative intervals are rides booked ahead.** They go to an airport more often, they are twice as long, and Uber's fall on round times. No request came more than 3 hours and 10 minutes before its pickup. A ride booked the day before would show more, if `request_datetime` were the moment of the booking. It could be the time that the ride was booked for. Only Uber, Lyft or TLC can say.
- **Why pickups at LaGuardia take long.** [Three things are missing](../analysis/uber_lyft.md#where-should-an-operations-team-look-first) to tell.
- **That a request means the same in both companies.** TLC has one definition, and each company sends its own times. Their negative intervals already look different.
- **That the rest of the year is like these two months.** September has the same order as October, and it is the month right before.
- **That taxi trips from these companies are not in these files too.** The next section has a first test.

## Two fields with the same codes

`hvfhs_license_num` is the company that dispatched a for-hire car. `request_source` is the company that sent a request to a taxi. Both use `HV0003` and `HV0005`. They keep their own names, and no table adds them.

**Is a taxi trip from Uber also in Uber's file?** From October 5 to 11, 269,428 yellow and green trips have one of the two codes. The test looked for a ride of the same company with the same zones, both times within 60 seconds and a distance within 0.1 mile:

| Clock of the taxi trips | Taxi trips with a match |
| --- | ---: |
| As recorded | 768 |
| 10 minutes earlier | 725 |
| 10 minutes later | 706 |
| 30 minutes earlier | 674 |
| 30 minutes later | 662 |

A moved clock breaks every true pair, so the other rows show what chance produces. The first row is hardly above them. **That does not prove that the files are independent.** A pair with another clock, a neighboring zone or another company would not show.

No conclusion of the study adds taxis and for-hire cars, so this test can wait. Before anybody computes a market share, it has to run for the whole month, with 5, 60 and 120 seconds, with neighboring zones, and with each ride used once.

## Before a pipeline reads these files

| | One month | 46 months |
| --- | ---: | ---: |
| Files | 547 MB, 22,711,570 records | 22.7 GB, eight times the yellow ones |
| The whole study, in DuckDB on a laptop | 47 seconds | Not measured |
| A pipeline run on Databricks | About 40 seconds, estimated from [the first yellow load](evidence/README.md#what-each-run-did) | Not measured |

On Free Edition, one pipeline runs at a time and a limit on compute can stop it. So each run would load one month, check it and stop. All of these have to be true first:

1. Somebody needs the time by zone, and would decide something with it.
2. The schema of every month was read and approved, as for the other services.
3. The negative intervals have an explanation that holds in another month, and they move no zone by much.
4. The overlap with the taxi files is still at the level of chance for a whole month.
5. One month fits in one run on Free Edition, with the comparison in DuckDB included.

If the fourth one fails, the answer is two separate series. If the last one fails, the answer is a study in DuckDB and no pipeline.
