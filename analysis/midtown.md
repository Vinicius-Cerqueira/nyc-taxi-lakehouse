# When does taxi flow reverse in Midtown Center?

[Overview](../README.md) · [DuckDB query](midtown.sql) · [Run locally](#reproduce-the-counts) · [Regression tests](../tests/test_midtown.py)

**Start by measuring weekday evenings.** On 107 of 108 weekdays in January–May 2023, Midtown Center saw more drop-offs than pickups in the morning and more pickups than drop-offs in the evening. Does the evening shift need more taxis? The trip records alone cannot answer that.

![Days when the taxi flow reversed in Midtown Center. January to May 2023: 107 of 108 weekdays and 14 of 43 weekend days. December 2024 and January 2025: 45 of 45 weekdays and 13 of 17 weekend days. May and June 2026: 42 of 43 weekdays and 11 of 18 weekend days. The only weekday exceptions were Memorial Day in 2023 and in 2026.](../docs/midtown-reversals.svg)

## The daily evidence

In [Midtown Center, zone 161](https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv), the balance is **pickups minus drop-offs**. A reversal requires a negative balance from 07:00 to 10:00 and a positive balance from 19:00 to 22:00 on the same New York date, excluding end times. A tie in either window rules it out. Weekdays include every Monday through Friday, including holidays.

| Reversal days | Mon–Fri | Sat–Sun |
| --- | ---: | ---: |
| Jan–May 2023 | 107/108 | 14/43 |
| Dec 2024–Jan 2025 | 45/45 | 13/17 |
| May–Jun 2026 | 42/43 | 11/18 |

The denominators include every calendar date in each group. The median weekday balances were **−752 in the morning and +805.5 in the evening** in the first sample, **−756 and +775** in the second and **−782 and +984** in the third. Each median uses all weekdays in its sample, one window at a time. The [chart file](../docs/midtown-reversals.svg) lists both balances for every date.

**Memorial Day was the only weekday exception, in 2023 and again in 2026.** Both balances were positive on both dates. These are the counts behind them.

| Date | New York time | Pickups | Drop-offs | Balance |
| --- | --- | ---: | ---: | ---: |
| May 29, 2023 | 07:00–10:00 | 168 | 107 | +61 |
| May 29, 2023 | 19:00–22:00 | 467 | 249 | +218 |
| May 25, 2026 | 07:00–10:00 | 169 | 121 | +48 |
| May 25, 2026 | 19:00–22:00 | 422 | 281 | +141 |

The weekend counts vary even within a sample. In 2023, 5 of 9 weekend days in January met both conditions, compared with 1 of 8 in May. December 2024 had 8 of 9 and January 2025 had 5 of 8. May 2026 had 5 of 10 and June 2026 had 6 of 8. The samples cover different months and cannot establish a year-over-year trend.

## What could change the decision?

Moving both windows **one hour earlier or later** left every weekday classification unchanged. Weekends were more sensitive. Each shift changed 10 of 43 weekend classifications in the first sample (18 reversals) and 3 of 17 in the second (12 reversals). In the third, the earlier windows changed 2 of 18 (11 reversals) and the later ones 6 of 18 (13 reversals). Keeping only trips with a drop-off after pickup changed one weekend day in the third sample and nothing else.

Drivers might already reposition between trips, and zone 161 borders neighboring Midtown zones (162–164 and 230) where a drop-off across an avenue can precede a pickup inside 161 minutes later. The balance counts events and cannot size a fleet adjustment. First measure request and pickup times, cancellations and empty miles under current dispatch practices.

If the pattern persists and those measurements warrant a trial, randomly assign comparable weekday evening shifts to usual dispatch or a repositioning suggestion. Look for lower 90th-percentile passenger wait time in Midtown without increasing empty miles per trip or 90th-percentile waits in neighboring zones. Track cancellations and the share of requests that lead to a pickup. Losing riders with long waits could make the remaining waits look shorter.

**Future check, still inconclusive.** The zone and windows came from exploring 2023, so 2023 cannot test them. Keep the same event rules and compare January–October across years, with January–May reported separately. For January–October 2026, require reversals on at least 80% of weekdays and a weekday rate at least 20 percentage points above the weekend rate. Drop the broader weekday claim if either threshold fails. A missing month or incomplete window makes the check inconclusive. These are proposed decision thresholds, not estimates of operational benefit.

**Two of the ten months are counted.** In May, 20 of 21 weekdays and 5 of 10 weekend days reversed. In June, 22 of 22 and 6 of 8. Each month is above both thresholds, which come before these counts in the Git history. May was chosen because it is also in the 2023 sample. June was downloaded at the same time, to study its new `request_source` column.

## Reproduce the counts

Use Python 3.12 and DuckDB 1.5.5 at the repository root. Prepare the local files for the sample you want to check.

- **Reference** uses the [five pinned files](../validation/acceptance.py#L41) in `data/` from January 1 through May 31, 2023. See [cache setup](answers.md#reproduce-these-results).
- **Pilot** uses [two separate files](midtown.py#L28) in `artifacts/schema-pilot/` from December 1, 2024 through January 31, 2025. See [pilot setup and staging failure](../docs/operations.md#reproduce-the-schema-change). The January file adds `cbd_congestion_fee`. Reading the event fields in DuckDB does not enable January ingestion in the pipeline.

- **Recent** uses [two more files](midtown.py#L38) in `artifacts/midtown-2026/` from May 1 through June 30, 2026. The two downloads total about 135 MB. Neither file is approved in the pipeline.

```bash
mkdir -p artifacts/midtown-2026
for month in 2026-05 2026-06; do
  file="yellow_tripdata_${month}.parquet"
  if [ ! -f "artifacts/midtown-2026/$file" ]; then
    curl -fsS "https://d37ci6vzurychx.cloudfront.net/trip-data/$file" -o "artifacts/midtown-2026/$file.part" &&
      mv "artifacts/midtown-2026/$file.part" "artifacts/midtown-2026/$file"
  fi
done
```

Each command opens a separate connection and reads only local files. Add `--daily` to any command for all dates and the four event counts. The default output includes file hashes, monthly counts, sensitivity checks and weekday exceptions.

```bash
python -m analysis.midtown reference --daily
python -m analysis.midtown pilot
python -m analysis.midtown recent
```

Keep the cache unchanged during the run. The [runner](midtown.py) checks one file name per calendar month and its SHA-256 before querying. Missing files, unexpected bytes or duplicate hashes stop the run. Other files in the directory are ignored. The runner rechecks file identity, size and modification time after the recount. This catches ordinary replacements without locking the files.

A correction needs a separate review and recount of the whole sample because a file can contain events from another month. These counts describe the pinned versions only.

### What the query checks

1. Count each pickup by `PULocationID` and pickup time, and each drop-off by `DOLocationID` and drop-off time. Include the start of each window and exclude its end. Preserve repeated rows. A trip can contribute to either window, both or neither. [Silver](../src/sdp/silver.py) filters by pickup time, which can exclude an in-period drop-off. [Gold](../src/sdp/gold.py) has no zone IDs.
2. Build every calendar date, including dates without events. For every hour in a window require at least one pickup and one drop-off with valid geographic zone IDs (1–263, excluding TLC's 264 and 265 unknown or outside-city codes) anywhere in the fleet. With that coverage, no Midtown events means zero. Otherwise the window and the day's classification are unknown. An incomplete group retains its date count and has no reversal total or medians. The command flags the gaps and exits unsuccessfully. Hourly presence cannot prove that every trip arrived, especially at the edges.
3. Independently group each direction by its own date using time comparisons and distinct hours. Compare the four counts, balances and reversal flag against the hourly calculation. The two methods agreed on all 151 reference dates, 62 pilot dates and 61 recent dates. All dates passed the coverage check in each scenario.

With [test dependencies](../requirements.txt) installed, run `python -m pytest -q -rs tests/test_midtown.py`. Synthetic tests run without TLC files. Each real-file check skips only when its cache directory is absent. A partial cache fails.
