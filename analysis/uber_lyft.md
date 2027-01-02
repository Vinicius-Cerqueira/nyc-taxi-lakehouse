# Uber or Lyft: who picks you up sooner?

[Overview](../README.md) · [Method and open questions](../docs/hvfhv-pilot.md) · [Tables](../docs/uber-lyft/README.md) · [SQL](uber_lyft.sql) · [Reproduce these results](#reproduce-these-results) · [Tests](../tests/test_uber_lyft.py)

**Uber, for the typical trip. For the slowest ones, it depends on where you are.** In October 2026, half of New York's Uber trips began within 4:30 of the request, 24 seconds sooner than Lyft's. But one Uber trip in ten took longer than 10:38, and one Lyft trip in ten longer than 9:29. There the order is the opposite.

**Central Manhattan is the exception.** Uber was sooner in both cases there. In the rest of the city the typical trips are 9 seconds apart, and Lyft's slow ones are two minutes shorter.

![Time from request to pickup on completed trips, October 2026. New York City: half the trips took up to 4:30 with Uber and 4:54 with Lyft, and nine in ten up to 10:38 and 9:29. Central Manhattan: 4:01 and 4:52, then 9:00 and 9:49. Everywhere else: 4:45 and 4:54, then 11:21 and 9:22.](../docs/uber-lyft.svg)

| Completed trips | Half took up to, Uber | Lyft | Sooner | Nine in ten took up to, Uber | Lyft | Sooner |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| New York City | 4:30 | 4:54 | Uber, 24 s | 10:38 | 9:29 | Lyft, 69 s |
| Central Manhattan | 4:01 | 4:52 | Uber, 51 s | 9:00 | 9:49 | Uber, 49 s |
| Everywhere else | 4:45 | 4:54 | Uber, 9 s | 11:21 | 9:22 | Lyft, 119 s |

"Nine in ten took up to" is the 90th percentile. Of ten trips, nine began within that time and one took longer. The table stands on 16,099,717 Uber trips and 6,345,256 Lyft trips, 98.9% and 98.6% of their records.

**These are trips that happened.** A request that was cancelled, or that never got a car, is not in TLC's files. So this is the time from request to pickup, and not the wait of everybody who asked.

## Is it only the mix of places and hours?

**No.** Central Manhattan has 32% of Uber's trips and 25% of Lyft's. A slow zone counts more for the service that drives there more. [With the same mix on both sides](../docs/hvfhv-pilot.md#the-same-mix-on-both-sides), the gap at the median stays between 22 and 25 seconds, and the one at the 90th percentile between 65 and 75.

**The order also repeats.** 1,714 of 2,588 combinations of zone, hours and type of day have at least 200 trips of each service in each of four weeks. They have 93.8% of the trips. Outside central Manhattan, half of them had Uber ahead at the median and Lyft ahead at the 90th percentile [in all four weeks](../docs/hvfhv-pilot.md#who-was-ahead-in-every-week). The opposite never happened.

## Where should an operations team look first?

**At LaGuardia, on weekdays from 20:00 to midnight.** Two in three Uber trips and half of Lyft's took more than ten minutes, 2,644 a day. On each of the 22 days, between 1,630 and 3,595 trips did. At the median, the recorded arrival of the driver came 11:14 after an Uber request and 8:08 after a Lyft one, and the pickup 0:16 and 0:50 after the arrival. So most of the time seems to pass before the car is there. TLC defines the arrival for accessible vehicles only, which makes this a hint and not a proof.

JFK on weekend nights and Canarsie on weekday mornings come next.

![Share of trips over ten minutes in each of four weeks, for three places. LaGuardia Airport on weekdays, 20–24 h: 2,644 a day, Uber 66% and Lyft 48%. JFK Airport on weekends, 20–24 h: 1,192 a day, Uber 35% and Lyft 33%. Canarsie on weekdays, 06–10 h: 370 a day, Uber 29% and Lyft 25%.](../docs/uber-lyft-places.svg)

| Where and when | Borough | Trips a day | Over 10 minutes a day | Uber, over 10 minutes | Lyft | Uber, P90 | Lyft, P90 | Weeks | Coverage |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| LaGuardia Airport, weekdays 20:00–24:00 | Queens | 4,341 | 2,644 | 65.9% | 48.1% | 24:47 | 21:50 | 4 of 4 | 97.2% |
| JFK Airport, weekends 20:00–24:00 | Queens | 3,491 | 1,192 | 34.7% | 32.5% | 15:45 | 14:25 | 4 of 4 | 97.7% |
| Canarsie, weekdays 06:00–10:00 | Brooklyn | 1,325 | 370 | 29.3% | 24.6% | 15:24 | 13:14 | 4 of 4 | 97.3% |

A combination enters the list when at least one in five trips of each service took more than ten minutes in each of the four weeks. 25 combinations pass, in 16 zones, and the two airports have 78% of their long pickups. The list ranks them by such trips per day, with one entry per zone.

**Look into it, and change nothing yet.** The file says where long pickups repeat, and not why. To decide on a change, three things are missing:

- **Requests without a pickup.** Cancellations could point to other places.
- **When a driver accepted, and how many cars were waiting.** Without them, nobody can tell too few drivers from a slow way through the airport.
- **What riders chose, and when they were ready.** A cheaper ride with a longer wait looks slow here. So does a request from the baggage claim.

**What would change this choice:** a second month with LaGuardia under one in five trips, or cancellations that concentrate somewhere else. The share there was already falling, from 73% of Uber's trips in the second week to 61% in the fourth. At JFK the two lines cross, so the file does not say which service is slower there.

## What these numbers do not show

- **A cause.** Drivers, traffic and riders differ between the services too. Nothing here says that a platform made the difference.
- **Rides booked ahead.** In 266,597 records the request comes after the pickup. They look like bookings, and nothing in the file says so. They are counted and left out. [Six other rules](../docs/hvfhv-pilot.md#which-conclusions-survive-another-rule) change no order above, and no gap by more than 4 seconds.
- **That both start the clock at the same moment.** Each company sends its own times. A gap of a few seconds, such as the one outside central Manhattan at the median, could come from how each one records a request. Two minutes are harder to explain that way.
- **Another month.** October 2026 is the only one that was read.

The line at East 96th and West 110th Street is TLC's own, from its table of zones. It was chosen after a first look by borough. [Every other cut](../docs/hvfhv-pilot.md#rules-fixed-before-any-zone-was-compared) was fixed before any zone was compared.

## Reproduce these results

Use Python 3.12 at the repository root. No Databricks account is needed.

```bash
python -m pip install -e .
python -m analysis.uber_lyft
```

It downloads the file of October 2026, 547 MB, and TLC's table of zones into `data/` once, and checks their SHA-256. From then on it needs no network. It writes the [tables](../docs/uber-lyft/README.md) and both pictures, and fails if a line of these pages is not in the results. With the files already there, it took 49 seconds on 4 threads: 2 to check the files, 8 to read them, 38 to calculate, less than one to check the results and less than one to write them. It needs 2.4 GB of memory. `--data <folder>` uses other copies, and `--trips <file> --output <folder>` reads another month.

With Java 21 and the `dev` extra, `python -m validation.compare_uber_lyft` computes the same tables in PySpark and [compares them](../docs/hvfhv-pilot.md#two-engines).

Read on January 1, 2027: TLC's [trip record page](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page), the [dictionary of the high-volume file](https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_hvfhs.pdf) (March 18, 2025) and the [table of zones](https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv). The [list of observed versions](../config/hvfhv_manifest.json) has the address, size, rows and SHA-256 of both files.
