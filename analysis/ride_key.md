# How much does the ride count depend on its rule?

[Overview](../README.md) · [Results](answers.md) · [Flex Fare study](app_trips.md) · [SQL](ride_key.sql) · [Tests](../tests/test_ride_key.py)

**Little. No rule here changes the direction.** TLC publishes no trip ID, so the number of rides is an estimate. Five ways to count give growth of 19.3% to 20.6% since 2023, and a fall of 4.6% to 5.7% in the last year. [The files of 2023 miss some days](missing_days.md), so every yellow growth since 2023 on this page is somewhat high.

| January–October | 2023 | 2024 | 2025 | 2026 | 2023 to 2026 | 2025 to 2026 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| One ride per key and file, the rule in use | 31,327,577 | 33,419,165 | 39,602,045 | 37,370,212 | **+19.3%** | **−5.6%** |
| One ride per key in all the files | 31,327,575 | 33,419,164 | 39,602,043 | 37,370,212 | **+19.3%** | **−5.6%** |
| The rule in use, without refunds that have no charge | 31,293,515 | 33,360,745 | 39,438,206 | 37,349,182 | **+19.4%** | **−5.3%** |
| Every charge is a ride | 31,327,586 | 33,435,084 | 39,602,055 | 37,773,528 | **+20.6%** | **−4.6%** |
| Every record is a ride | 31,593,869 | 33,854,948 | 40,236,149 | 37,945,446 | **+20.1%** | **−5.7%** |

The published rule stays. This page deletes no record and changes no table.

## The rule in use

[Gold](../src/sdp/gold.py) takes the records of one file with the same provider, pickup time, drop-off time, pickup zone, drop-off zone and distance as one ride.

**Why the file is part of the key.** A correction replaces a whole file. With the file in the key, it cannot move the ride count of another file, and each file can be counted again alone.

**What that costs.** Five rides of the last seconds of a month have their charge in one file and their refund in the next one. Each of them counts as two rides.

| Pickup | First file | US$ | Next file | US$ |
| --- | ---: | ---: | ---: | ---: |
| 2023-06-30 23:59:51 | 2023-06 | 17.10 | 2023-07 | -17.10 |
| 2023-09-30 23:59:59 | 2023-09 | 11.50 | 2023-10 | -11.50 |
| 2024-01-31 23:59:54 | 2024-01 | 5.50 | 2024-02 | -5.50 |
| 2025-05-31 23:59:57 | 2025-05 | 34.65 | 2025-06 | -34.65 |
| 2025-07-31 23:59:50 | 2025-07 | 17.15 | 2025-08 | -17.15 |

**How fields are compared.** Times are compared as they are, and `GROUP BY` takes two missing values as equal, in Spark and in DuckDB. In these files, neither matters yet.

| Trip records | With a field of the key missing | With a fraction of a second |
| ---: | ---: | ---: |
| 166,147,888 | 0 | 0 |

## Do different rides share a key?

**Almost never.** Two rides that start ten minutes apart are not the same ride. If all the other fields agree after one clock is moved by those ten minutes, it is a coincidence.

| Clock moved by | Pairs of rides that still agree | Rides |
| --- | ---: | ---: |
| 10 minutes | 35 | 163,966,500 |

So the two million keys with more than one record are not there by chance.

| Records with the same key | Keys | With a refund | Flex Fare and another fare |
| --- | ---: | ---: | ---: |
| 1 | 161,785,148 | 390,780 | 0 |
| 2 | 2,181,316 | 1,762,080 | 387,200 |
| 3 | 36 | 35 | 0 |

**The refunds are the weak spot.** A negative total reverses a charge, but no field says which one. 390,780 keys have a refund and nothing else. They count as rides, because the charge can be missing or can differ a little. 2025 has the most of them, so leaving them out changes the last year more than any other year.

## The Flex Fare rides with another record

| Pairs | Another base fare | Another total | Share | Charges outside Flex Fare (US$) |
| ---: | ---: | ---: | ---: | ---: |
| 387,200 | 0 | 298,620 | 77.1% | 9,723,192.26 |

Each pair has one record on each side, so adding up one side counts no charge twice. The base fare is always the same, and the total usually is not. **The amount is the sum of the records outside Flex Fare, and nothing more.** The files do not show a second payment, a loss or a fraud, and they do not say which total is right.

## What the recount cannot see

Spark computes the rides for Gold, and [DuckDB counts them again](reproduce.py) from the files. They share no code. They do share the rule: the file and the six fields of the key, a negative total as a refund, and code 0 as Flex Fare. If one of these is wrong, both agree on the wrong number. Three errors would pass in both:

- **A second record that differs a little**, in a time, a zone or the distance. It counts as another ride. The [search for look-alikes](app_trips.md#is-any-ride-counted-twice) covers one month.
- **Two rides that agree in the whole key.** They count as one.
- **A refund in the next file.** It counts as another ride, as in the table above.

## Green taxis

**The same key gives a usable estimate there, for all rides together.** Every way to count gives the same change: a fall of 12.7% in the last year and of 34.2% since 2023.

| January–October | 2023 | 2024 | 2025 | 2026 | 2023 to 2026 | 2025 to 2026 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| One ride per key and file, the rule in use | 657,005 | 552,166 | 494,776 | 432,051 | **−34.2%** | **−12.7%** |
| One ride per key in all the files | 657,005 | 552,166 | 494,776 | 432,051 | **−34.2%** | **−12.7%** |
| The rule in use, without refunds that have no charge | 656,969 | 552,144 | 494,757 | 432,009 | **−34.2%** | **−12.7%** |
| Every charge is a ride | 657,005 | 552,166 | 494,777 | 432,051 | **−34.2%** | **−12.7%** |
| Every record is a ride | 658,827 | 554,003 | 496,227 | 433,334 | **−34.2%** | **−12.7%** |

All but one of the repeated keys are a charge and its refund. No two rides share a key by chance. And if providers sent second records that differ a little, the files would have more near pairs than a moved clock finds. They have about as many.

| In the green files | Found |
| --- | ---: |
| Trip records | 2,471,962 |
| Records with a field of the key missing | 0 |
| Records with a fraction of a second | 0 |
| Keys with more than one record | 7,378 |
| Of them, with a refund | 7,377 |
| Keys in more than one file | 0 |
| Keys with and without a payment type | 0 |
| Pairs of rides that agree in the key, with one clock moved by 10 minutes | 0 |
| Pairs of rides that nearly agree, as recorded | 4,490 |
| Pairs of rides that nearly agree, with one clock moved by 10 minutes | 4,451 |

A near pair has the same provider and zones, a distance within 0.1 mile and both times within 60 seconds. The pairs of the yellow files since July 2026, a request and an ordinary trip with one key, do not exist here.

**These rides cannot be split by type of fare.** A requested green trip [has no payment type](green.md#why-the-yellow-rule-does-not-work-here), so nothing says which of them were Flex Fare.

## Reproduce the tables

`python -m analysis.reproduce` downloads the 47 yellow files into `data/`, 2.9 GB. The green ones are 61 MB, and the second command downloads them if they are not there.

```bash
python -m analysis.ride_key                   # About three minutes here
python -m analysis.ride_key --service green   # 45 seconds
```

Each command fails if a line is not on this page.
