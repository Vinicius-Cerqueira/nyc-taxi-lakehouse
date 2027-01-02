# What would still pass

**7 of the 25 faults pass every check.** The worst is a file in which pickup and drop-off zones change places: every trip would start where it ended, and no check would notice.

[Overview](../README.md) · [Decisions](decisions.md) · [Faults](../tests/faults.py) · [Test](../tests/test_what_would_pass.py) · [JSON](what-would-pass.json)

Each cell is what a check said about the fault. "stops" fails a task, and "warns" adds a line to the report.

<!-- matrix -->
| Fault | Staging | Pipeline rules | Comparison with the files | Report warnings | TLC's own count | The other service | Published copies |
| --- | --- | --- | --- | --- | --- | --- | --- |
| *At the source, in a file that is approved as it came* | | | | | | | |
| **One trip in a hundred is missing** |  |  |  |  |  |  |  |
| **One provider sends nothing for three hours** |  |  |  |  |  |  |  |
| **The clock is in UTC and not in local time** |  |  |  |  |  |  |  |
| **Pickup and drop-off zones change places** |  |  |  |  |  |  |  |
| **The distance is in kilometers** |  |  |  |  |  |  |  |
| One provider sends nothing for three days |  |  |  |  | warns | stops |  |
| Both services send nothing for three days |  |  |  |  | warns |  |  |
| Some rides come twice, as two different trips |  |  |  | warns | warns |  |  |
| Some rows are repeated exactly |  |  |  | warns |  |  |  |
| A third of the trips lose their passenger count |  |  |  | warns |  |  |  |
| The charge of one type of fare doubles |  |  |  | warns |  |  |  |
| One trip has an absurd charge |  |  |  | warns |  |  |  |
| Some trips have no pickup time |  | stops | stops |  |  |  |  |
| A column has another type | stops |  |  |  |  |  |  |
| *Between the file and the table* | | | | | | | |
| **One tip changes, in a column that Gold does not have** |  |  |  |  |  |  |  |
| The file is not the approved one | stops |  |  |  |  |  |  |
| A file is loaded twice |  | stops | stops | warns | warns |  |  |
| One trip is lost |  | stops | stops |  |  |  |  |
| One trip is lost and another with the same charge is there twice |  |  | stops | warns |  |  |  |
| One charge changes |  | stops | stops |  |  |  |  |
| One zone changes |  |  | stops |  |  |  |  |
| The replaced version of a file is served |  | stops | stops |  |  |  |  |
| *At the publication* | | | | | | | |
| **Somebody reads the pipeline's tables before the comparison ends** |  |  | too late |  |  |  |  |
| The tables change after the comparison |  |  |  |  |  |  | stops |
| An older run ends after a newer one |  |  |  |  |  |  | stops |
<!-- /matrix -->

- **Six more faults only warn.**
- **"The other service" stops only the comparison of both services.**
- **A refused file never becomes a table**. Published copies are asked only when the comparison passes.
- **The early read has the rows of the lost and repeated trip.** The comparison finds them too late.

## What passes, and what was decided

"Close" recommends a check. None was added.

| Fault | A reader would believe | Decision | Why | Reopen when |
| --- | --- | --- | --- | --- |
| **Zones change places** | Trips start where they end | **Close** | Two airports show it | |
| **Clock in UTC** | People ride hours later | **Close** | The quietest hour shows it | |
| **Distance in kilometers** | Trips became 61% longer | Accepted | A check is cheap, because the median distance barely moves between months. It is third in line | A result uses the distance |
| **One trip in a hundred missing** | 1% fewer trips | Accepted | TLC's count warns above 1.5 points | TLC publishes trip IDs or daily counts |
| **One provider silent for three hours** | A slow morning | Accepted | The rule looks at whole days. No hourly rule was tried | TLC's files lose some hours |
| **One tip changes** | The tip in Silver is right | Accepted | Gold has no tip, and the total is unchanged | A result reads tips from Silver |
| **A read before the comparison** | Gold was checked | Closed for the [public views](decisions.md#gold-is-public-before-the-last-comparison) in `dev`, accepted for `gold_trips` | The views show only compared copies | Others may read Gold, or `prod` gets readers |

### The two checks to add

Neither would have raised a false alarm from January 2023 to October 2026.

1. **The quietest hour of a month is between 2 and 5.** The skipped hour of March is empty too, but judges only March. The job already prints how many trips start after the month of their file, and a limit there looks cheaper. But a file that TLC cuts by the month in UTC would have none.
2. **At JFK and LaGuardia, yellow taxis pick up more than they drop off.** Green taxis are the reverse. It misses a swap of a few trips.

| Over the monthly files | Yellow | Green |
| --- | ---: | ---: |
| Monthly files | 46 | 46 |
| Quietest hour of a month | 4 to 5 | 3 to 5 |
| The same hour in UTC, 4 or 5 later | 8 to 10 | 7 to 10 |
| Quietest hour of a provider with 30,000 trips in the month | 3 to 5 | 4 to 5 |
| Trips from 2:00 to 2:59 on the night that skips that hour | 0 | 0 |
| The same hour a week earlier | 3,637 to 5,251 | 19 to 49 |
| Pickups for each drop-off at JFK and LaGuardia | 2.9 to 4.4 | 0.015 to 0.039 |
| The same with the zones swapped | 0.23 to 0.34 | 26 to 65 |
| Largest move of the median distance from the month before | 5.9% | 6.2% |
| Highest charge of 2025, spread over the month with the fewest trips | US$ 0.31 | US$ 0.03 |

`python -m analysis.usual_shape` reads the files in `data/` with [DuckDB](../analysis/usual_shape.py), and fails if this table is not what it finds.

## How it was measured

[`faults.py`](../tests/faults.py) has four months of synthetic trips: two yellow providers, Flex Fare, green taxis, a refund and a late trip. Each fault changes August, the first month that TLC's count can judge here.

```bash
python -m pytest -q tests/test_what_would_pass.py    # compare with the JSON and this page
python -m tests.faults --write                       # write the JSON and the matrix again
```

The test took 6 minutes on 2 cores.

**A fault of another size could be seen or missed:**

- **The absurd charge warns because the world is small.** In a real month, the highest charge of 2025 moves the average by cents (last row of the table), and the report warns at 25%.
- **Repeated rows warn from 0.1% of a month.** The real files have [14 in all](../analysis/exploration.md#5-repeated-rows).
- **TLC's count comes from the healthy world.** The real one seems to [count rides sent twice](../analysis/missing_days.md#tlcs-report-also-tests-the-estimate-of-rides) too.
- **The other service starts at 3 trips a day here**, and at 1,000 in the project.

The fixed totals and the check of the last load need the real tables, and were not asked. Neither were the types of Gold and the months without trips, because no fault here touches them.
