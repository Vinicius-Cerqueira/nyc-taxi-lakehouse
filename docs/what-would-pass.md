# What would still pass

**7 of the 25 faults pass every check.** The worst is a file in which pickup and drop-off zones change places: every trip would start where it ended, and no check would say a word.

[Overview](../README.md) · [Decisions](decisions.md) · [Architecture](architecture.md) · [Faults](../tests/faults.py) · [Test](../tests/test_what_would_pass.py) · [JSON](what-would-pass.json)

Each cell is the answer of a check of the project, run on the fault. "stops" fails a task. "warns" adds a line to the report, and the numbers are published. An empty cell is silence.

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

Four things to read with the table:

- **Six more faults only warn.** Both services silent, rides sent twice, repeated rows, lost passenger counts, a doubled charge and an absurd charge stop nothing.
- **"The other service" stops one table only**, the comparison of both services. Gold and the public views are published.
- **A file that staging refuses never becomes a table**, so the later checks have nothing to read. Published copies are asked only when the comparison with the files passes, because otherwise nothing is copied.
- **The early read has the wrong rows of the fault "lost and another with the same charge".** The comparison finds them too late: the reader already has them.

## What passes, and what was decided

"Close" means that a check is recommended. None was added yet.

| Fault | A reader would believe | Decision | Why | Reopen when |
| --- | --- | --- | --- | --- |
| **Pickup and drop-off zones change places** | Trips start where they end | **Close** | Yellow taxis have 2.9 to 4.4 pickups for each drop-off at JFK and LaGuardia, in all 46 months. Swapped, they would have less than 0.4 | |
| **The clock is in UTC** | People ride four or five hours later | **Close** | The quietest hour of a month is always between 3 and 5. In UTC it would be between 7 and 10 | |
| **The distance is in kilometers** | Trips became 61% longer | Accepted | The median distance of a month never moved more than 6.2% from the month before, so a check would be cheap. It is third in line, after the two above | A second unit shows up, or a result uses the distance |
| **One trip in a hundred is missing** | The month had 1% fewer trips | Accepted | TLC's count moves 1 point, and warns above 1.5. Nothing else counts the trips | TLC publishes trip IDs or daily counts |
| **One provider silent for three hours** | A slow morning | Accepted | The rule looks at whole days. A rule by the hour would have to judge hours with very few trips, and none was tried | A loss of hours is found in TLC's files |
| **One tip changes** | The tip in Silver is the file's | Accepted | Gold and the public views have no tip, and the total charge is unchanged. The comparison reads the columns of Gold | A published table or a result reads tips from Silver |
| **A read of the pipeline's tables before the comparison** | Gold was checked | Closed for the public views, in `dev`. Accepted for `gold_trips` | The [public views](decisions.md#gold-is-public-before-the-last-comparison) show only compared copies | Somebody else gets a grant on Gold, or `prod` gets readers |

### The two checks to add

Both are one aggregate over one month. Neither would have raised a false alarm in the files of January 2023 to October 2026, yellow and green, measured with DuckDB.

1. **The quietest hour of a month is between 2 and 5.** It held in all 92 monthly files, and for each provider with at least 30,000 trips in a month. A second test was measured: no trip starts in the hour that the clock skips in March. It held in all four years, with thousands of yellow trips in that hour a week earlier. It can only judge the March file.
2. **At the two airports, yellow taxis pick up more than they drop off.** For green taxis it is the reverse, with 0.015 to 0.039 pickups for each drop-off. It sees a swap of a large part of a file, and not of a few trips.

## How it was measured

[`faults.py`](../tests/faults.py) has four months of both services in synthetic trips: two yellow providers, Flex Fare trips, green taxis, a refund and a late trip. Yellow has 17 trips a day. Each fault changes August, and the healthy world is silent everywhere. TLC's count needs the three months before the one that it judges.

```bash
python -m pytest -q tests/test_what_would_pass.py    # compare with the JSON and this page
python -m tests.faults --write                       # write them again
```

The test took 6 minutes on a computer with 2 cores, with one Spark session.

**A fault of another size could be seen or missed.** These answers depend on it:

- **The absurd charge warns only because the world is small.** The [largest charge of 2025](../analysis/exploration.md#4-charges), US$ 863,380.37, would raise the average of a month of 2.7 million trips by US$ 0.32. The report warns at 25%.
- **Repeated rows warn at 1% of a month.** The warning starts at 0.1%. In the real files, [14 rows](../analysis/exploration.md#5-repeated-rows) repeat another one exactly, far below it.
- **TLC's count here comes from the healthy world.** TLC's own report seems to [count the rides sent twice](../analysis/missing_days.md#tlcs-report-also-tests-the-estimate-of-rides) in some months, and to leave out the days of September 2023. Then it says nothing.
- **The other service looks at providers with 3 trips a day here**, and with 1,000 in the project.

The fixed totals of the acceptance job belong to the reviewed files, so they cannot judge a new one. Its check of the last load needs the history of a real table and was not asked.
