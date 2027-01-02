# Did green taxis hold steady in October 2026?

[Overview](../README.md) · [Yellow taxi results](answers.md) · [SQL](green.sql) · [Reproduce these results](#reproduce-these-results) · [Tests](../tests/test_green.py)

**The trip records did. The 13.5% fall comes from a filter.** In October 2026, New York's green taxis had 49,542 trip records, 0.3% more than a year earlier. Keep only the rows with a passenger count above zero, as a routine cleaning step would, and the same month fell 13.5%. Neither number is the trend. From January to October, the records fell 12.7%. A small provider sent almost nothing in the last six days of May 2026, and [its trips may be missing](missing_days.md#what-stays-open). With them, the fall would be 12.5%.

![New York green taxi trip records, 2026 against 2025. In October, every record changed by +0.3%, and the records with a passenger count above zero by −13.5%. From January to October, every record changed by −12.7%, and the records with a passenger count above zero by −20.4%.](../docs/green.svg)

| Green trip records | 2025 | 2026 | Change | Change in % | 2025, by file | 2026, by file | Change in % |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| October, every record | 49,417 | 49,542 | +125 | +0.3% | 49,416 | 49,544 | +0.3% |
| October, passenger count above zero | 43,700 | 37,803 | −5,897 | −13.5% | 43,699 | 37,805 | −13.5% |
| January–October, every record | 496,227 | 433,334 | −62,893 | −12.7% | 496,227 | 433,334 | −12.7% |
| January–October, passenger count above zero | 450,771 | 358,882 | −91,889 | −20.4% | 450,772 | 358,882 | −20.4% |

Counting by the month of the file or by the pickup moves October by two records at most.

## What the filter drops

The parts add up to the whole change. In October, 5,897 fewer records with a count above zero were made up by 6,153 more without any count.

| Passenger count, October | 2025 | 2026 | Change |
| --- | ---: | ---: | ---: |
| Above zero | 43,700 | 37,803 | −5,897 |
| Zero | 702 | 571 | −131 |
| Missing | 5,015 | 11,168 | +6,153 |
| All records | 49,417 | 49,542 | **+125** |

| Passenger count, January–October | 2025 | 2026 | Change |
| --- | ---: | ---: | ---: |
| Above zero | 450,771 | 358,882 | −91,889 |
| Zero | 6,988 | 5,673 | −1,315 |
| Missing | 38,468 | 68,779 | +30,311 |
| All records | 496,227 | 433,334 | **−62,893** |

**One month is not the trend, and the bias is not fixed.** In 2024 the coverage went up, so the same filter made that fall look smaller. Since then it makes every fall look larger.

| January–October, by pickup | 2023 | 2024 | 2025 | 2026 | 2025 to 2026 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Trip records | 658,827 | 554,003 | 496,227 | 433,334 | **−12.7%** |
| Records with a passenger count above zero | 607,663 | 527,866 | 450,771 | 358,882 | **−20.4%** |
| Passenger coverage | 92.2% | 95.3% | 90.8% | 82.8% | |

## Who sent the request

TLC's files name the sender since June 2026. Lyft's code first appears in August, as it does in the yellow files. In October it is on 6,039 green records, close to the 6,153 by which the missing counts grew in a year. The files do not say whether these riders are new to green taxis.

| `request_source` | Meaning | 2026-06 | 2026-07 | 2026-08 | 2026-09 | 2026-10 |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| HV0005 | Lyft | 0 | 0 | 1,179 | 3,627 | 6,039 |
| A | Company's own app | 6,471 | 6,428 | 5,130 | 5,205 | 5,125 |
| CC | Call center | 0 | 2 | 1 | 1 | 0 |
| empty | Not recorded | 37,692 | 34,822 | 34,377 | 37,843 | 38,380 |

## Why the yellow rule does not work here

In the yellow files, `payment_type` 0 marks Flex Fare, a price agreed before the trip. TLC's green dictionary lists the same code, and **no green record in the 47 files has it**. Lyft sends requests to both services, and the records differ:

| `HV0005` in the file of 2026-10 | Records | `payment_type` = 0 | `payment_type` missing | Passenger count missing |
| --- | ---: | ---: | ---: | ---: |
| Yellow | 485,538 | 485,538 | 0 | 485,538 |
| Green | 6,039 | 0 | 6,039 | 6,039 |

A trip with a known sender leaves the same fields empty in both services. In the green files, the payment type and the type of trip are empty too.

| Records without a value | Yellow, known sender | Yellow, no sender | Green, known sender | Green, no sender |
| --- | ---: | ---: | ---: | ---: |
| All records in the file | 1,324,368 | 3,041,726 | 11,164 | 38,380 |
| `passenger_count` | 1,324,368 | 362 | 11,164 | 4 |
| `RatecodeID` | 1,324,368 | 362 | 11,164 | 4 |
| `store_and_fwd_flag` | 1,324,368 | 362 | 11,164 | 4 |
| `congestion_surcharge` | 1,324,368 | 362 | 11,164 | 4 |
| `payment_type` | 0 | 0 | 11,164 | 4 |
| `trip_type` | no field | no field | 11,164 | 4 |
| `airport_fee` | 1,324,368 | 362 | no field | no field |
| `total_amount` | 0 | 0 | 0 | 0 |

Three shortcuts would therefore be wrong:

- **Code 0 as Flex Fare** finds no green trip at all.
- **Everything else as an ordinary fare** would do so with the 68,779 records of 2026 that have no payment type. Nothing in them says how the trip was priced.
- **`trip_type` 2, a dispatch, as a request** finds other trips. No record with a known sender has a type.

A request from Lyft does not prove a Flex Fare either, because the field that would say so is empty. This project counts a missing payment type apart and gives it no other name.

## What can be compared

| Question | Yellow taxis | Green taxis | One next to the other |
| --- | --- | --- | --- |
| Are there more trip records? | Yes, by pickup month | Yes, by pickup month | Compare the two changes. Never add the counts. |
| Are there more trips with passengers? | No. Show the coverage | No. Show the coverage | No. The filter drops requested trips in both, in different shares. |
| How many requests have a known sender? | Since June 2026 | Since June 2026 | Since June 2026, with the same codes |
| Is Flex Fare growing? | Yes, `payment_type` 0 | Not answerable | Hold it back |
| How many rides are there? | [An estimate](ride_key.md) | [An estimate](ride_key.md#green-taxis) | Compare the two changes. Never add the counts. |
| What does a trip cost? | [With care](answers.md#three-changes-that-no-schema-check-can-see) | Hold it back | Hold it back |

**Why never add them.** Green taxis may answer street hails only [above West 110th and East 96th Street in Manhattan and in the other boroughs](https://www.nyc.gov/assets/tlc/downloads/pdf/trip_record_user_guide.pdf), so the two services cover different places. Uber and Lyft rides in other cars are in a third set of files. A sum of two of the three is not the market.

| January–October, both services | Yellow 2025 | Yellow 2026 | Change | Green 2025 | Green 2026 | Change |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Every record | 40,236,149 | 37,945,446 | **−5.7%** | 496,227 | 433,334 | **−12.7%** |
| Passenger count above zero | 30,613,184 | 27,599,563 | **−9.8%** | 450,771 | 358,882 | **−20.4%** |

## For the monthly bulletin

1. Publish the trip records by pickup month, with the passenger coverage next to them.
2. Show October together with the ten months, and mark it as open. The November file can still bring a few of its trips.
3. Call the rides an estimate. They fell 12.7%, as the records did, [whatever the rule](ride_key.md#green-taxis).
4. Hold back Flex Fare and charges for green taxis.
5. If a green record arrives with `payment_type` 0, review this page first. The command below stops when that happens.

## Month by month

A trip counts in its local pickup month. Both services store New York time: on the four days since 2023 when the clock jumps from two to three in the morning, neither has a pickup in that hour. No trip came more than one file after its month. A few have a clock in 2008 or 2009 and are left out.

| Pickup month | Trip records | Above zero | Zero | Missing | Coverage | No payment type | Known sender | From other files |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 2023-01 | 68,231 | 63,571 | 336 | 4,324 | 93.2% | 4,324 | no field | 24 |
| 2023-02 | 64,792 | 59,601 | 370 | 4,821 | 92.0% | 4,821 | no field | 9 |
| 2023-03 | 72,039 | 67,042 | 460 | 4,537 | 93.1% | 4,537 | no field | 4 |
| 2023-04 | 65,391 | 60,296 | 613 | 4,482 | 92.2% | 4,482 | no field | 2 |
| 2023-05 | 69,178 | 63,818 | 628 | 4,732 | 92.3% | 4,732 | no field | 10 |
| 2023-06 | 65,548 | 59,914 | 443 | 5,191 | 91.4% | 5,191 | no field | 10 |
| 2023-07 | 61,346 | 56,274 | 340 | 4,732 | 91.7% | 4,732 | no field | 12 |
| 2023-08 | 60,675 | 56,189 | 606 | 3,880 | 92.6% | 3,880 | no field | 37 |
| 2023-09 | 65,439 | 60,086 | 738 | 4,615 | 91.8% | 4,615 | no field | 6 |
| 2023-10 | 66,188 | 60,872 | 639 | 4,677 | 92.0% | 4,677 | no field | 16 |
| 2023-11 | 64,015 | 58,797 | 508 | 4,710 | 91.8% | 4,710 | no field | 4 |
| 2023-12 | 64,213 | 58,839 | 462 | 4,912 | 91.6% | 4,912 | no field | 2 |
| 2024-01 | 56,555 | 52,628 | 512 | 3,415 | 93.1% | 3,415 | no field | 6 |
| 2024-02 | 53,578 | 50,115 | 535 | 2,928 | 93.5% | 2,928 | no field | 7 |
| 2024-03 | 57,451 | 54,795 | 559 | 2,097 | 95.4% | 2,097 | no field | 4 |
| 2024-04 | 56,473 | 54,050 | 435 | 1,988 | 95.7% | 1,988 | no field | 6 |
| 2024-05 | 61,007 | 58,573 | 542 | 1,892 | 96.0% | 1,892 | no field | 13 |
| 2024-06 | 54,738 | 52,305 | 534 | 1,899 | 95.6% | 1,899 | no field | 3 |
| 2024-07 | 51,820 | 49,700 | 511 | 1,609 | 95.9% | 1,609 | no field | 9 |
| 2024-08 | 51,806 | 49,676 | 546 | 1,584 | 95.9% | 1,584 | no field | 55 |
| 2024-09 | 54,422 | 52,134 | 584 | 1,704 | 95.8% | 1,704 | no field | 16 |
| 2024-10 | 56,153 | 53,890 | 618 | 1,645 | 96.0% | 1,645 | no field | 13 |
| 2024-11 | 52,214 | 49,960 | 668 | 1,586 | 95.7% | 1,586 | no field | 7 |
| 2024-12 | 53,987 | 51,258 | 748 | 1,981 | 94.9% | 1,981 | no field | 11 |
| 2025-01 | 48,299 | 45,815 | 648 | 1,836 | 94.9% | 1,836 | no field | 16 |
| 2025-02 | 46,645 | 43,536 | 592 | 2,517 | 93.3% | 2,517 | no field | 43 |
| 2025-03 | 51,550 | 47,392 | 609 | 3,549 | 91.9% | 3,549 | no field | 22 |
| 2025-04 | 52,134 | 48,291 | 655 | 3,188 | 92.6% | 3,188 | no field | 14 |
| 2025-05 | 55,405 | 51,404 | 757 | 3,244 | 92.8% | 3,244 | no field | 16 |
| 2025-06 | 49,385 | 44,730 | 870 | 3,785 | 90.6% | 3,785 | no field | 11 |
| 2025-07 | 48,202 | 42,255 | 762 | 5,185 | 87.7% | 5,185 | no field | 10 |
| 2025-08 | 46,305 | 40,881 | 682 | 4,742 | 88.3% | 4,742 | no field | 22 |
| 2025-09 | 48,885 | 42,767 | 711 | 5,407 | 87.5% | 5,407 | no field | 25 |
| 2025-10 | 49,417 | 43,700 | 702 | 5,015 | 88.4% | 5,015 | no field | 22 |
| 2025-11 | 46,915 | 40,734 | 612 | 5,569 | 86.8% | 5,569 | no field | 24 |
| 2025-12 | 48,227 | 41,728 | 656 | 5,843 | 86.5% | 5,843 | no field | 17 |
| 2026-01 | 40,272 | 34,296 | 562 | 5,414 | 85.2% | 5,414 | no field | 22 |
| 2026-02 | 37,388 | 31,434 | 567 | 5,387 | 84.1% | 5,387 | no field | 26 |
| 2026-03 | 44,203 | 36,927 | 584 | 6,692 | 83.5% | 6,692 | no field | 4 |
| 2026-04 | 44,243 | 37,410 | 543 | 6,290 | 84.6% | 6,290 | no field | 8 |
| 2026-05 | 44,925 | 38,553 | 600 | 5,772 | 85.8% | 5,772 | no field | 14 |
| 2026-06 | 44,156 | 37,124 | 560 | 6,472 | 84.1% | 6,472 | 6,471 | 6 |
| 2026-07 | 41,249 | 34,228 | 586 | 6,435 | 83.0% | 6,435 | 6,430 | 13 |
| 2026-08 | 40,704 | 33,866 | 525 | 6,313 | 83.2% | 6,313 | 6,310 | 31 |
| 2026-09 | 46,652 | 37,241 | 575 | 8,836 | 79.8% | 8,836 | 8,833 | 2 |
| 2026-10 | 49,542 | 37,803 | 571 | 11,168 | 76.3% | 11,168 | 11,164 | 0 |

"No field" means that the file could not name a sender, and not that nobody sent a request.

## In the lakehouse

Green taxis run through the [same pipeline module](../src/sdp/pipeline.py) with [other settings](../config/green.json): their own schemas, manifest, landing folder, tables and checkpoints. The last task publishes [`service_months`](../docs/architecture.md#the-comparison-of-both-services), one row per service and pickup month, only after DuckDB has counted the same files again.

**47 green files observed: 47 approved, 0 pending.** They hold 2,544,426 records. The [manifest](../config/green_manifest.json) has the address, size, rows, version and SHA-256 of each one. The owner of the project approved them on January 1, 2027, after an automated check of their schemas, codes and days. It found one defect, distances that no taxi can drive, and no number on this page uses them. [On Databricks](../docs/evidence/README.md#green-taxis-and-the-comparison-of-both-services), Spark and DuckDB counted the same records in every one of these files.

## Sources

Read on January 1, 2027: TLC's [trip record page](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) and its dictionaries for [yellow](https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf) (November 5, 2026), [green](https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_green.pdf) (March 18, 2025) and [high-volume](https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_hvfhs.pdf) trips (March 18, 2025). The green files and their dictionary disagree in three places:

- `request_source` is in the files since June 2026 and not in the dictionary. Its codes here are the ones of the yellow dictionary, and the high-volume one gives `HV0005` as Lyft.
- `ehail_fee` is in every file without a single value, and not in the dictionary.
- `payment_type` 0 is in the dictionary and in no file.

## Reproduce these results

Use Python 3.12 at the repository root. No Databricks account is needed.

```bash
python -m pip install -e .
python -m analysis.green
```

It downloads the 47 green files into `data/`, 61 MB, checks their SHA-256 and compares the columns of each file with the schema of its service and month before counting. The fields of the yellow file of October are read over HTTP, if it is not in `data/`. The first run took 38 seconds here. It fails if a line is not on this page. `--data <folder>` reads other copies, and `--all` also counts the 47 yellow files of [the results](answers.md#reproduce-these-results) for the table of both services.
