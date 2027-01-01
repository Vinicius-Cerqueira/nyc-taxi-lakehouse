# Pilot design: Uber and Lyft rides in October 2026

[Overview](../README.md) · [Green taxis](../analysis/green.md) · [Decisions](decisions.md)

**This is a design.** No code or table of this project reads these files. The numbers come from a first look at one file, on January 1, 2027, and nobody approved that version.

## The question

**How long do riders wait for an Uber or a Lyft, and where is the wait longest?** The yellow and green files cannot answer. They have no time of the request.

## What the first look showed

| Company | Trip records | Request after the pickup | Share | Median wait | 90th percentile |
| --- | ---: | ---: | ---: | ---: | ---: |
| `HV0003`, Uber | 16,273,187 | 173,470 | 1.07% | 270 s | 638 s |
| `HV0005`, Lyft | 6,438,383 | 93,127 | 1.45% | 294 s | 569 s |

**The 266,597 inverted times are not random errors.** They look like rides that were booked for later:

- The request falls on a full minute in 91% of Uber's and 40% of Lyft's. In the other records, it does in about 2%.
- The driver was at the pickup place before the "request" in more than 99% of them.
- These trips are 10.5 miles long on average, against 4.9 for the others.

TLC describes `request_datetime` as the time "when passenger requested to be picked up". For a booked ride, that can be the time of the booking, or the time the rider asked for. Nothing in the file marks a booked ride, so this stays a hypothesis.

**Dropping only the inverted records would bias the wait.** It removes the booked rides whose driver came early and keeps the ones whose driver came late.

## What the pilot would publish

One row per company and pickup zone, for one month:

| Column | Rule |
| --- | --- |
| Trip records, usable records and coverage | Usable means that both times are there and the request is not after the pickup |
| Excluded records | One count for each reason |
| Possibly booked | The request falls on a full five minutes. By chance this happens in 0.33% of the records. It does in 0.95% of Uber's usable ones and in 0.35% of Lyft's |
| Median and 90th percentile of the wait | With and without the possibly booked ones. For the whole city, both are the same |

A zone appears only with 1,000 usable records, which leaves 250 of 261 zones for Uber and 246 of 261 for Lyft. There is no average, because a few very long waits would decide it.

**What the wait cannot show.** The file has only trips that happened. A rider who gave up is in no row, so the longest waits are missing, and a zone where many people give up can look fast. The page has to say so next to the table.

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

The pilot has to repeat this for the whole month, with 5, 60 and 120 seconds, with neighboring zones, and with each ride used once. Until then, the series stay apart and nobody computes a market share.

## What it would cost

| | One month | 46 months |
| --- | ---: | ---: |
| Files | 547 MB, 22,711,570 records | 22.7 GB, eight times the yellow ones |
| The table above, in DuckDB on a laptop | 4 seconds | Not measured |
| A pipeline run on Databricks | About 40 seconds, estimated from [the first yellow load](evidence/README.md#what-each-run-did) | Not measured |

On Free Edition, one pipeline runs at a time and a limit on compute can stop it. So each run would load one month, check it and stop. No run starts before the last one was compared with its file.

## When to go further

All of these have to be true:

1. Somebody needs the wait by zone, and would decide something with it.
2. The schema of every month was read and approved, as for the other services.
3. The inverted times have an explanation that holds in another month, and they move no zone by much.
4. The overlap with the taxi files is still at the level of chance for a whole month.
5. One month fits in one run on Free Edition, with the comparison in DuckDB included.

If the fourth one fails, the answer is two separate series. If the last one fails, the answer is a study in DuckDB and no pipeline.

## Repeat the first table

```sql
SELECT hvfhs_license_num, count(*) AS records, count(*) FILTER (wait < 0) AS inverted,
       quantile_cont(wait, 0.5) FILTER (wait >= 0) AS median, quantile_cont(wait, 0.9) FILTER (wait >= 0) AS p90
FROM (SELECT hvfhs_license_num, date_diff('second', request_datetime, pickup_datetime) AS wait
      FROM 'https://d37ci6vzurychx.cloudfront.net/trip-data/fhvhv_tripdata_2026-10.parquet')
GROUP BY 1 ORDER BY 1;
```
