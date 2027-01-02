# Uber or Lyft: who picks you up sooner?

[Overview](../README.md) · [Method and open questions](../docs/hvfhv-pilot.md) · [Tables](../docs/uber-lyft/README.md) · [SQL](uber_lyft.sql) · [Reproduce these results](#reproduce-these-results) · [Tests](../tests/test_uber_lyft.py)

**Uber, for the typical trip. For the slowest ones, it depends on where you are.** In October 2026, half of New York's Uber trips began within 4:30 of the request, 24 seconds sooner than Lyft's. But one Uber trip in ten took longer than 10:38, and one Lyft trip in ten longer than 9:29. There the order is the opposite.

**Central Manhattan is the exception.** Uber was sooner in both cases there. In the rest of the city the typical trips are 9 seconds apart, which is too close to call, and Lyft's slow ones are two minutes shorter.

**September gives the same order.** Lyft's lead for the slow pickups is larger there, and Uber's for the typical trip is smaller. [What repeats and what does not](#does-it-repeat-in-september)

![Time from request to pickup on completed trips, October 2026. New York City: half the trips took up to 4:30 with Uber and 4:54 with Lyft, and nine in ten up to 10:38 and 9:29. Central Manhattan: 4:01 and 4:52, then 9:00 and 9:49. Everywhere else: 4:45 and 4:54, too close to call, then 11:21 and 9:22.](../docs/uber-lyft.svg)

| Completed trips | Half took up to, Uber | Lyft | Sooner | Nine in ten took up to, Uber | Lyft | Sooner |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| New York City | 4:30 | 4:54 | Uber, 24 s | 10:38 | 9:29 | Lyft, 69 s |
| Central Manhattan | 4:01 | 4:52 | Uber, 51 s | 9:00 | 9:49 | Uber, 49 s |
| Everywhere else | 4:45 | 4:54 | too close, 9 s | 11:21 | 9:22 | Lyft, 119 s |

"Nine in ten took up to" is the 90th percentile. Of ten trips, nine began within that time and one took longer. The table stands on 16,099,717 Uber trips and 6,345,256 Lyft trips, 98.9% and 98.6% of their records.

**Less than 10 seconds apart is too close to call.** Each company sends its own times. The limit is a choice for reading the results, and not a measured error.

**These are trips that happened.** A request that was cancelled, or that never got a car, is not in TLC's files. So this is the time from request to pickup, and not the wait of everybody who asked.

## Is it only the mix of places and hours?

**No.** Central Manhattan has 32% of Uber's trips and 25% of Lyft's. A slow zone counts more for the service that drives there more. [With the same mix on both sides](../docs/hvfhv-pilot.md#the-same-mix-on-both-sides), the gap at the median stays between 22 and 25 seconds, and the one at the 90th percentile between 65 and 75.

**The order also repeats.** 1,714 of 2,588 combinations of zone, hours and type of day have at least 200 trips of each service in each of four weeks. They have 93.8% of the trips. Outside central Manhattan, half of them had Uber ahead at the median and Lyft ahead at the 90th percentile [in all four weeks](../docs/hvfhv-pilot.md#who-was-ahead-in-every-week). The opposite never happened.

**Nor is it only the airports.** Without the pickups at JFK and LaGuardia, Lyft is still 63 seconds sooner at the 90th percentile in October 2026, and 95 in September 2026. With them it is 69 and 94.

## Does it repeat in September?

**Who is sooner does. The list of places does in part.** [What September had to show](../docs/hvfhv-pilot.md#rules-fixed-before-september-was-read) was written down before its file was read. [Eleven of thirteen answers](../docs/hvfhv-pilot.md#september-next-to-october) are the same.

| Completed trips | Half took up to, Uber | Lyft | Sooner | Nine in ten took up to, Uber | Lyft | Sooner |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| New York City | 4:34 | 4:47 | Uber, 13 s | 11:00 | 9:26 | Lyft, 94 s |
| Central Manhattan | 4:02 | 4:41 | Uber, 39 s | 9:14 | 9:43 | Uber, 29 s |
| Everywhere else | 4:51 | 4:49 | too close, 2 s | 11:44 | 9:20 | Lyft, 144 s |

The table stands on 15,236,491 Uber trips and 5,501,407 Lyft trips, 98.9% and 98.7% of their records.

- **Lyft's shorter slow pickups are the firmest result.** Outside central Manhattan they are ahead by 119 seconds in October and 144 in September. In the whole city, the same mix of zones and hours leaves the gap as it is.
- **Uber's lead for the typical trip is thin.** It went from 24 seconds to 13. With the same mix on both sides, 9 to 12 are left, and the 9 are too close to call. So are the typical trips outside central Manhattan, in both months.
- **One of October's three places did not come back.** [The list of places](#where-should-an-operations-team-look-first) says which.

## How many trips begin within 5 or 10 minutes?

**Uber has more trips that begin within five minutes, and Lyft more within ten.** It is the same answer in another form, and both months give it:

| Completed trips that began | Within 5 minutes, Uber | Lyft | Within 10 minutes, Uber | Lyft |
| --- | ---: | ---: | ---: | ---: |
| October 2026 | 56.5% | 51.8% | 88.3% | 91.6% |
| September 2026 | 55.4% | 53.6% | 87.2% | 91.7% |

These two limits were chosen after the results were known, and no rule uses them. They do not say what the same person would get by changing the app.

## Where should an operations team look first?

**At LaGuardia, on weekdays from 20:00 to midnight.** In October, two in three Uber trips and half of Lyft's took more than ten minutes, 2,644 a day. On each of the 22 days, between 1,630 and 3,595 trips did. At the median, the recorded arrival of the driver came 11:14 after an Uber request and 8:08 after a Lyft one, and the pickup 0:16 and 0:50 after the arrival. So most of the time seems to pass before the car is there. TLC defines the arrival for accessible vehicles only, which makes this a hint and not a proof.

**JFK on weekend nights comes next.** Both places were slow in all eight weeks. Canarsie on weekday mornings was third in October. It was not slow in two weeks of September, so it is not a place to start.

![Share of trips over ten minutes in four weeks of September and four of October 2026, for three places. LaGuardia Airport on weekdays, 20–24 h: slow in 8 of 8 weeks, Uber 55% and then 66%, Lyft 38% and then 48%. JFK Airport on weekends, 20–24 h: slow in 8 of 8 weeks, Uber 36% and then 35%, Lyft 39% and then 33%. Canarsie on weekdays, 06–10 h: slow in 6 of 8 weeks, Uber 30% and then 29%, Lyft 20% and then 25%.](../docs/uber-lyft-places.svg)

This is October's list:

| Where and when | Borough | Trips a day | Over 10 minutes a day | Uber, over 10 minutes | Lyft | Uber, P90 | Lyft, P90 | Weeks | Coverage |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| LaGuardia Airport, weekdays 20:00–24:00 | Queens | 4,341 | 2,644 | 65.9% | 48.1% | 24:47 | 21:50 | 4 of 4 | 97.2% |
| JFK Airport, weekends 20:00–24:00 | Queens | 3,491 | 1,192 | 34.7% | 32.5% | 15:45 | 14:25 | 4 of 4 | 97.7% |
| Canarsie, weekdays 06:00–10:00 | Brooklyn | 1,325 | 370 | 29.3% | 24.6% | 15:24 | 13:14 | 4 of 4 | 97.3% |

A combination enters the list when at least one in five trips of each service took more than ten minutes in each of the four weeks. 25 combinations pass, in 16 zones, and the two airports have 78% of their long pickups. The list ranks them by such trips per day, with one entry per zone.

**One month finds the airports, and not the neighborhoods.** Of the 25 combinations with long pickups in every week of October 2026, 10 have them in every week of September 2026 too. September 2026 has 12 in all. The zones that come back are LaGuardia Airport, JFK Airport, Far Rockaway and Hammels/Arverne. The last two are neighbors on the Rockaway peninsula, in Queens.

**Look into it, and change nothing yet.** The files say where long pickups repeat, and not why. To decide on a change, three things are missing:

- **Requests without a pickup.** Cancellations could point to other places.
- **When a driver accepted, and how many cars were waiting.** Without them, nobody can tell too few drivers from a slow way through the airport.
- **What riders chose, and when they were ready.** A cheaper ride with a longer wait looks slow here. So does a request from the baggage claim.

**What would change this choice:** cancellations that concentrate somewhere else, or a month with LaGuardia under one in five trips. September could have been that month, and its lowest weeks had 50% of Uber's trips and 35% of Lyft's. At JFK the two lines cross, so the files do not say which service is slower there.

## What these numbers do not show

- **A cause.** Drivers, traffic and riders differ between the services too. Nothing here says that a platform made the difference.
- **Rides booked ahead.** In 266,597 records the request comes after the pickup. They look like bookings, and nothing in the file says so. They are counted and left out. [Six other rules](../docs/hvfhv-pilot.md#which-conclusions-survive-another-rule) turn no order around, and move no gap by more than 4 seconds.
- **That both start the clock at the same moment.** Each company sends its own times. A gap of a few seconds, such as the one outside central Manhattan at the median, could come from how each one records a request. So could a part of Uber's 13 seconds in September. Two minutes are harder to explain that way.
- **Another season.** Only September and October 2026 were read.

The line at East 96th and West 110th Street is TLC's own, from its table of zones. It was chosen after a first look by borough. [Every other cut](../docs/hvfhv-pilot.md#rules-fixed-before-any-zone-was-compared) was fixed before any zone was compared. For September, all of them were.

## Reproduce these results

Use Python 3.12 at the repository root. No Databricks account is needed.

```bash
python -m pip install -e .
python -m analysis.uber_lyft
python -m analysis.uber_lyft --month 2026-09
```

The first command downloads the file of October 2026, 547 MB, and TLC's table of zones into `data/` once, and checks their SHA-256. The second one does the same with September, 510 MB. From then on they need no network. Each one writes the [tables](../docs/uber-lyft/README.md) of its month and both pictures, and fails if a line of these pages is not in the results.

With the files already there, October took 47 seconds on 4 threads: 3 to check the files, 10 to read them, 33 to calculate, and less than one each to check the results and to write them. September took 40. They need up to 2.7 GB of memory. `--data <folder>` uses other copies, and `--trips <file> --output <folder>` reads another month.

With Java 21 and the `dev` extra, `python -m validation.compare_uber_lyft` computes the same tables in PySpark and [compares them](../docs/hvfhv-pilot.md#two-engines). It takes `--month` too.

Read on January 1, 2027: TLC's [trip record page](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page), the [dictionary of the high-volume file](https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_hvfhs.pdf) (March 18, 2025) and the [table of zones](https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv). The [list of observed versions](../config/hvfhv_manifest.json) has the address, size, rows and SHA-256 of the three files.
