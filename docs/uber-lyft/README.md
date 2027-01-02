# Tables of the Uber and Lyft study

[The study](../../analysis/uber_lyft.md) · [Method and open questions](../hvfhv-pilot.md) · [SQL](../../analysis/uber_lyft.sql)

Five small files for each month, ready for a page or a chart. `python -m analysis.uber_lyft` writes those of October 2026 from TLC's file, and `--month 2026-09` those of September. The same input gives the same bytes. The records themselves are not here.

| File | One row is | Rows in October 2026 | Rows in September 2026 |
| --- | --- | ---: | ---: |
| `areas` | A service in New York City, or in one of its parts, under one rule | [52](2026-10/areas.csv) | [52](2026-09/areas.csv) |
| `zones` | A service in a pickup zone, for the whole month | [520](2026-10/zones.csv) | [519](2026-09/zones.csv) |
| `zone_hours` | A service in a pickup zone, in some hours, on weekdays or weekends | [5,159](2026-10/zone_hours.csv) | [5,153](2026-09/zone_hours.csv) |
| `recurrent_weeks` | A service in one of four weeks, where long pickups repeat in all of them. In September, also in the three places of October | [200](2026-10/recurrent_weeks.csv) | [104](2026-09/recurrent_weeks.csv) |
| `first_places` | One of the first three places to look into, under one rule | [24](2026-10/first_places.csv) | [23](2026-09/first_places.csv) |

## Do not add or average

- **The files of a month overlap.** Each one has the same trips at another level. Add rows inside one file only.
- **In `areas.csv`, use one `rule` and one level.** `New York City` is the sum of the other areas. The main rule is `Every usable interval`, and the only one with the counts of every class. The rows with a mix have weighted percentiles.
- **A percentile cannot be averaged.** The median of two zones, or of two months, is not the mean of their medians. Use the file that has the level you need.

## Columns

| Column | Meaning |
| --- | --- |
| `service`, `month` | `Uber` is license `HV0003` and `Lyft` is `HV0005`. The month is the local pickup month. |
| `zone_id`, `zone`, `borough` | TLC's taxi zone of the pickup. Some zones share a name, such as Corona, so use the number as the key. |
| `area` | `Central Manhattan` is TLC's Yellow Zone, below East 96th and West 110th Street. `Unknown place` is outside the city or not in the table of zones. It is only in `areas.csv`. |
| `day_type`, `hours` | `weekday` is Monday to Friday. `06-10` is from 06:00 until before 10:00, by local pickup time. |
| `records` | Every record of TLC's file in this group. |
| `missing`, `negative` | Left out: a time is missing, or the request is after the pickup. |
| `usable` | `records` without these two. The percentiles and `over_10_min` are about them. `zero` is a part of it. |
| `coverage` | `usable` divided by `records`. |
| `p50_seconds`, `p90_seconds` | Seconds from request to pickup that half of the usable trips, and nine in ten, did not exceed. Empty when the row is not `compared`. |
| `over_5_min`, `over_10_min` | Usable trips of more than 300 and of more than 600 seconds. Divide by `usable`. The first one is only in `areas.csv`. |
| `compared` | `yes` when both services have enough trips: 1,000 usable ones in a zone, or 200 in each of the four weeks for a zone in some hours. |
| `weeks_sooner_p50`, `weeks_sooner_p90` | In how many of the four weeks this service had the lower percentile. Equal weeks count for nobody. |
| `weeks_long` | In how many of the four weeks at least one in five usable trips took more than ten minutes. |
| `week`, `first_day`, `last_day` | The four weeks from the 1st to the 28th. The last days of the month are in no week. |
| `rule`, `rank`, `days`, `per_day` | Which trips count, the place in the list, the days of that type in the month, and the trips of both services over ten minutes on each of them. |

Times of trips that happened say nothing about requests that got no car.
