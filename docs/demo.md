# Demonstration: a March trip corrected in the April file

[Overview](../README.md) · [Scenario tests](../tests/test_scenarios.py) · [Operations](operations.md) · [Decisions](decisions.md)

Suppose TLC republishes the April file with a corrected charge for a trip that started on March 31. Which month changes, what happens to trips that look identical, and how do you go back?

The amounts below are **synthetic**. They are small enough to check by hand and are not TLC results.

## Run it

Prepare the environment once. Use Linux or WSL with Python 3.12, Java 21 and `JAVA_HOME` set. The first Spark run downloads the Delta libraries from Maven.

```bash
python -m pip install -r requirements.txt
```

Then run the demonstration. It needs no Databricks account and no TLC file. It took 24 seconds on the review machine with the libraries cached.

```bash
python -m pytest -q -s tests/test_scenarios.py -k "replay or correction or incompatible" 2>/dev/null
```

`-s` prints each step. `2>/dev/null` hides the Spark log, so remove it to investigate a failure.

## 1. Initial load

| Source file | Local pickup | Charge | Pickup month |
| --- | --- | ---: | --- |
| March | 2023-03-10 10:00 | US$ 30 | March |
| April | 2023-04-10 10:00 | US$ 40 | April |
| **April** | **2023-03-31 23:00** | **US$ 10** | **March** |

March is 30 + 10 = **US$ 40**. April is **US$ 40**.

Grouping by the month in the file name would give 30 and 50. The overall total is still 80, so a check of the grand total passes with both months wrong. The test compares each month.

## 2. Approved correction

The charge of the 23:00 trip changes from US$ 10 to US$ 12 in the April file. After the new hash is approved, March becomes **US$ 42** and April stays at **US$ 40**.

```text
2. Approved correction, US$ 10 to US$ 12
  Gold:   3 trips, 2023-03 US$ 42, 2023-04 US$ 40
  Bronze: 2023-03 file 1574b784 (1 rows); 2023-04 file abfb55c5 (2 rows); 2023-04 file ae4f855a (2 rows)
  Silver: 2023-03 file 1574b784 (1 rows); 2023-04 file abfb55c5 (2 rows)
```

Bronze keeps both April versions. Silver reads the approved one.

## 3. Rollback while the source still serves the correction

The manifest approves the first April hash again with `"use_retained_copy": true`. Staging verifies the copy already in landing instead of downloading a file that no longer exists at the source. Gold returns to 40 and 40, with the same rows and the same number of copies as step 1.

## 4. Replay and trips that look identical

Two January trips share all five Gold columns and differ only in the drop-off zone. A replay stages no new version and publishes both. The test also shows that `DISTINCT` would keep one of them.

## 5. Rejected version and recovery

An April file without `VendorID` is approved by mistake. Staging stops with the file and the reason, and the rejected version never reaches landing:

```text
yellow_tripdata_2023-04.parquet: missing required column: VendorID
```

Restoring the earlier manifest entry with the retained copy rebuilds the previous result.

## What this does not show

File reads replace Auto Loader, and each run builds the layers from scratch. The demonstration therefore cannot show that a managed checkpoint skips a file, or that the last Gold survives a failed refresh. The [end-to-end tests](../tests/test_sdp.py) check both on a Databricks test pipeline. They skip locally and have not run on this version of the code.
