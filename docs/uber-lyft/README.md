# Tables of the Uber and Lyft study

[The study](../../analysis/uber_lyft.md) · [Method and open questions](../hvfhv-pilot.md) · [SQL](../../analysis/uber_lyft.sql)

Five small files, ready for a page or a chart. `python -m analysis.uber_lyft` writes them from TLC's file of October 2026, and the same input gives the same bytes. The records themselves are not here.

| File | One row is | Rows |
| --- | --- | ---: |
| [areas.csv](areas.csv) | A service in New York City, or in one of its parts, under one rule | 46 |
| [zones.csv](zones.csv) | A service in a pickup zone, for the whole month | 520 |
| [zone_hours.csv](zone_hours.csv) | A service in a pickup zone, in some hours, on weekdays or weekends | 5,159 |
| [recurrent_weeks.csv](recurrent_weeks.csv) | A service in one of four weeks, where long pickups repeat in all of them | 200 |
| [first_places.csv](first_places.csv) | One of the first three places to look into, under one rule | 21 |

## Do not add or average

- **The files overlap.** Each one has the same trips at another level. Add rows inside one file only.
- **In `areas.csv`, use one `rule` and one level.** `New York City` is the sum of the other areas. The main rule is `Every usable interval`, and the only one with the counts of every class. The rows with a mix have weighted percentiles.
- **A percentile cannot be averaged.** The median of two zones is not the mean of their medians. Use the file that has the level you need.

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
| `over_10_min` | Usable trips of more than 600 seconds. Divide by `usable`. |
| `compared` | `yes` when both services have enough trips: 1,000 usable ones in a zone, or 200 in each of the four weeks for a zone in some hours. |
| `weeks_sooner_p50`, `weeks_sooner_p90` | In how many of the four weeks this service had the lower percentile. Equal weeks count for nobody. |
| `weeks_long` | In how many of the four weeks at least one in five usable trips took more than ten minutes. |
| `week`, `first_day`, `last_day` | The four weeks of October 1–28. The last three days of the month are in no week. |
| `rule`, `rank`, `days`, `per_day` | Which trips count, the place in the list, the days of that type in the month, and the trips of both services over ten minutes on each of them. |

Times of trips that happened say nothing about requests that got no car.
