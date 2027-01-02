# Databricks runs of January 1 and 2, 2027

[Overview](../../README.md) · [Architecture](../architecture.md) · [Decisions](../decisions.md) · [Operations](../operations.md) · [Bundle](../../databricks.yml)

The lakehouse ran on Databricks Free Edition, on serverless compute, in the `dev` target, with [CLI 1.34.0](bundle.txt) and Spark 4.2.0. With the 47 files in place, Bronze had 169,547,590 rows and Gold had 166,147,888 trips.

**Every row matched the source.** In the last run, the [comparison with the files](16-gap-of-one-file.txt) passed its 24 criteria. Eleven of them are totals that DuckDB had computed on another computer, such as US$ 4,704,565,371.97 in charges.

![A new month on Databricks. July 2026 arrives. One of four Auto Loader streams wrote 3,530,109 rows to Bronze. Silver read only those rows, in 10 seconds. Gold changed only what it had to. The job also verified the files before and compared every trip with them afterwards.](new-month.svg)

The picture was drawn from the job run and the pipeline event log. It is not a screenshot.

## What each run did

| Run | Commit | Bronze wrote | Silver | `gold_trips` | Pipeline |
| --- | --- | ---: | ---: | ---: | ---: |
| [1. First load, 40 files](1-first-load.txt) | `a77676c` | 142,679,303 | everything, 52 s | everything, 40 s | 235 s |
| [2. April 2026, first design](2-april-2026.txt) | `a77676c` | 3,831,240 | new rows, **184 s** | everything, 43 s | 293 s |
| [3. June 2026, new schema](3-june-2026.txt) | `11c06fb` | 3,837,248 | new rows, 12 s | not published | [failed](#what-went-wrong-on-the-way) |
| [4. July 2026](4-july-2026.txt) | `820bffc` | 3,530,109 | new rows, 10 s | changed rows, 18 s | 123 s |
| [5. August to October 2026](5-august-to-october-2026.txt) | `abde5a0` | 11,578,854 | new rows, 17 s | changed rows, 42 s | 152 s |
| [6. The same 47 files again](6-same-files.txt) | `abde5a0` | none | skipped | skipped | 55 s |
| [7. April 2023 corrected](7-correction.txt) | `abde5a0` | 3,288,250 | changed rows, 25 s | changed rows, 45 s | 166 s |
| [8. April 2023 restored](8-rollback.txt) | `abde5a0` | none | changed rows, 23 s | changed rows, 42 s | 145 s |
| [9. The final checks, on the same files](9-final-checks.txt) | `e368aab` | none | everything, 58 s | every row as a change, 169 s | 347 s |
| [10. The same files again](10-same-files.txt) | `9336ed1` | none | skipped | skipped | 54 s |
| [11. The same files, and Gold published](11-publication.txt) | [not committed](#check-the-code-yourself) | none | skipped | skipped | 57 s |
| [12. The same files again](12-same-files.txt) | `b289d9d` | none | skipped | skipped | 58 s |
| [13. April 2023 corrected again, and published](13-correction-published.txt) | `b289d9d` | none | changed rows, 23 s | changed rows, 27 s | 218 s |
| [14. April 2023 restored again](14-restored.txt) | `b289d9d` | none | changed rows, 23 s | changed rows, 131 s | 232 s |
| [15. The same files, with the declared gap](15-declared-gap.txt) | `5528ed0` | none | skipped | changed rows, 15 s | 100 s |
| [16. The same files, with the gap tied to its file](16-gap-of-one-file.txt) | `c803af7` | none | skipped | skipped | 56 s |

With a new month, the whole job takes about seven minutes. Half of that is the comparison with the source files, which reads all of them in every run.

**What the incremental refresh gains.** In Silver, a new month now takes 10 to 19 seconds, and everything takes 51 to 58. In Gold, the clock shows no gain at this size. [May 2026](may-2026.txt), with both Gold tables computed again, took 128 seconds in all. July, with only the changed rows, took 123.

**What it costs.** In run 9 the definition of Silver had changed, so Silver was computed again and every row was a change for Gold. Applying those changes to `gold_trips` took 169 seconds, and computing the whole table had taken [31](stored-but-not-approved.txt) to [54](full-refresh.txt). [Why Gold still asks for it](../decisions.md#decisions).

These are single runs, so small differences mean little. Runs 13 and 14 changed the same rows of `gold_trips`, in 27 and 131 seconds.

## What the runs used

Databricks keeps the usage and the queries of each run in [system tables](https://docs.databricks.com/aws/en/admin/system-tables/). [What they say about January 1](usage.txt) answers two questions that the clock could not.

**The first design read everything to add one month.** These counts do not depend on how busy the platform was.

| Silver | Rows read | Read from storage | Rows written | Seconds |
| --- | ---: | ---: | ---: | ---: |
| April 2026, first design | 150,345,959 | 2,383 MB | 3,831,237 | 185 |
| July 2026, present design | 7,064,312 | 59 MB | 3,530,108 | 10 |
| Everything, 40 files | 142,679,382 | 2,320 MB | 139,279,608 | 52 |

**Most of a run is the comparison with the files, and not the pipeline.** To add July, the pipeline used 0.63 DBU, the unit that Databricks bills, and the other tasks used 1.28. Run 6, with nothing new, used 0.12 and 1.54.

**One run is not a price.** The same job on the same 47 files used from 0.52 to 2.14 DBU, in 333 to 419 seconds. Nothing in the project or in its settings explains the difference. Free Edition has no bill, so there is no amount in dollars.

## The correction and the way back

Runs 7 and 8 are a [drill](../../validation/drill.py) on the real April 2023 file. A copy with one charge changed, from US$ 14.64 to US$ 16.64, was approved in a separate manifest. The trip began at 23:59:59 on March 31. Then the job ran with the original manifest again.

| After run | March 2023 | April 2023 | Versions of the April file in Bronze |
| --- | ---: | ---: | --- |
| 6 | US$ 94,634,027.66 | US$ 92,956,843.11 | `95c01c53` |
| 7 | US$ 94,634,029.66 | US$ 92,956,843.11 | `95c01c53`, `3e45ef9c` |
| 8 | US$ 94,634,027.66 | US$ 92,956,843.11 | `95c01c53`, `3e45ef9c` |

The other 46 files were not loaded again. After each run, every published trip was compared with the approved files and nothing was missing or unexpected.

## Gold, published after the comparison

Run 11 had one more task. After the comparison, `publish_gold` copied 166,147,888 trips and 93 monthly rows. In each of the 47 months, the copies had what the comparison had read from the files, so one inserted row made them public. It took 63 seconds. Before it, the public views did not exist. Run 12 had the same files. The task found the same rows in the public copies, kept their number and copied nothing, in 42 seconds.

**Then a wrong file was approved, published and taken back.** Runs 13 and 14 repeat the drill of April 2023 with the same altered copy, which Bronze already had. What a reader got for March 2023:

| After | `public_monthly_trips` | `gold_monthly_trips` |
| --- | ---: | ---: |
| Run 12 | US$ 94,634,027.66 | US$ 94,634,027.66 |
| [Run 13](13-correction-published.txt), with the altered file | US$ 94,634,029.66 | US$ 94,634,029.66 |
| [The first publication, approved again by its number](13-correction-published.txt) | **US$ 94,634,027.66** | US$ 94,634,029.66 |
| [Run 14](14-restored.txt), with the file from TLC | US$ 94,634,027.66 | US$ 94,634,027.66 |

Going back took 32 seconds with the command of the [operations page](../operations.md#read-gold-and-go-back). It inserted one row and copied no trip, while the tables of the pipeline still had the altered file. Run 14 found its rows already public, so it copied nothing either. The altered publication is still among the last three in `dev`, until two newer ones push it out.

A wrong copy, a repaired run and a run that ends late were tried only in [the tests](tests-publication.txt), on synthetic trips.

One row in the log of approvals says `approved again by a person`. An AI assistant had run that command for the owner of the project. The task now writes only what was done, and Delta keeps the account behind each commit. The log also has approvals of runs with earlier versions of the code, which are not on this page.

## Green taxis, and the comparison of both services

The owner of the project approved the 47 green files on January 1, 2027, after an automated check of their bytes, schemas, codes and days. Then the [green job](../operations.md#green-taxis-a-candidate-in-dev) ran for the first time.

| Green job | Bronze wrote | Silver | `service_months` | Pipeline | Whole job |
| --- | ---: | --- | --- | ---: | ---: |
| [First load, 47 files](green-first-load.txt) | 2,544,426 | everything, 8 s | published, 92 rows | 73 s | 435 s |
| [The comparison alone, while the yellow tables had the altered April](green-blocked.txt) | not run | not run | refused. The first version stayed | not run | 28 s |
| [The same files again](green-same-files.txt) | none | skipped | published, the same rows | 49 s | 369 s |
| [The same files, with the gap declared](green-declared-gap.txt) | none | skipped | published, with `days_with_gap` | 58 s | 381 s |
| [The comparison alone, with the gap not declared](green-undeclared-gap.txt) | not run | not run | refused. Version 2 stayed | not run | 263 s |
| [The comparison alone, with the gap declared again](green-undeclared-gap.txt) | not run | not run | published, version 3 | not run | 270 s |
| [The same files, with the gap tied to its file](green-gap-of-one-file.txt) | none | skipped | published, the same rows | 52 s | 374 s |

- **Spark and DuckDB counted the same records** in each of the 94 files, with the same fingerprint of their rows. The 46 months of each service also have the numbers of the [green page](../../analysis/green.md#month-by-month) and the [yellow results](../../analysis/answers.md#month-by-month), computed on another computer.
- **A column without a type was no problem.** `ehail_fee` has the null type in the two oldest files. Auto Loader read it as empty, as it is in every other file.
- **The comparison takes most of the time,** 282 of the 435 seconds in the first run. It reads the 2.9 GB of yellow files again.
- **The refused run named the file.** The yellow tables had another version of April 2023 than the manifest, so nothing was counted and nothing was written.

## A gap that the source never repaired

TLC's files have [almost no yellow trip outside Flex Fare](../../analysis/missing_days.md) from September 21, 2023 at 13:07 to the end of September 24. Run 15 loaded no new file and passed 24 criteria, because every table was equal to its file. The new criterion says that every row of the approved files is published or is from before the first published day: the 169,547,590 rows of the files are 166,147,888 in Silver and 3,399,702 from before that day. The run also computed `batch_validation` again, which has new columns, and built `daily_volume`, with the trips of each day, provider and type of fare.

**Without the declaration, the comparison of both services refuses.** The gap was taken out of [the list](../../config/known_gaps.json) for one deployment, which was not committed. The [run](green-undeclared-gap.txt) counted every file and then named eight provider-days, such as `yellow provider 1 on 2023-09-22: 0% of its usual trips, and the other service had 97% of its own`.

| Trips outside Flex Fare, as a share of the usual | Yellow, provider 1 | Yellow, provider 2 | Green taxis |
| --- | ---: | ---: | ---: |
| September 21, 2023 | 33% | 30% | 99% |
| September 22 | 0% | 0% | 97% |
| September 23 | 0% | 0% | 93% |
| September 24 | 1% | 0% | 89% |

`service_months` had version 2 before and after that run. With the gap declared again, the same task passed and wrote version 3.

**A gap belongs to one version of its file.** TLC can still send the trips, and then the same declaration would call a whole month short. Since run 16 both publications refuse a gap that was measured in another version of the file. TLC has sent no such file, so the runs on the real files only show that the check passes. Two tests bring the trips back, one for [the comparison](../../tests/test_service_months.py) and one for [the public views](../../tests/test_publication.py). Both ran on Databricks. The publication stops, and readers keep the last one until somebody changes the list.

**The green job now names May 2026.** Its [log](green-gap-of-one-file.txt) has the green files 1.95% under TLC's monthly report, and 0.01% under it in the three months before. Nothing stops, because it is [a suspicion](../../analysis/missing_days.md#what-stays-open).

**What a reader sees.** The rows are as the files have them, and the count of lost days is next to them. `publish_gold` copied no trip, and the publication of January 1 now shows the new column.

| `public_monthly_trips`, outside Flex Fare | Trips | `days_with_gap` |
| --- | ---: | ---: |
| August 2023 | 2,736,315 | 0 |
| September 2023 | 2,706,516 | 4 |
| October 2023 | 3,367,340 | 0 |

The other 92 rows of the view have 0. In `service_months`, yellow taxis have 2,846,741 records and 4 days in September 2023, and green taxis 65,439 records and none. The [report of the run](15-declared-gap.txt) estimates that 392,000 records are missing. It also names September 2023, June 2026 and July 2026 as months whose records per day moved away from TLC's monthly report.

## What went wrong on the way

- **April took longer than all of Silver.** The engine read all of Bronze to add one month. [The join was inverted](../decisions.md#1-the-incremental-refresh-was-slower-than-a-full-one), and July took 10 seconds.
- **June was rejected by mistake.** The [record in the error](3-june-2026.txt) has the June trips of Silver and none of Bronze, although both tables were complete. Databricks tried three times with the same result, until the job was stopped by hand. Gold kept its previous rows. [The checks no longer join tables](../decisions.md#2-checks-that-ran-in-the-middle-of-a-change), and June was published in a later run.
- **A wrong file blocked the way back.** [The tests](tests-find-blocked-rollback.txt) approved a file with 1.5 passengers and then restored the right one. Silver went on failing on the file that was already replaced. Silver raises no error any more, and the validation judges the result.
- **A run without news left a commit.** On Databricks a `DELETE` that finds no row is a commit, and in open-source Delta it is not. So a run with nothing to publish still wrote to the copies of Gold. [A test](tests-find-empty-delete.txt) noticed, before the task had touched the real tables. The cleanup now looks first.
- **A stopped run left a file behind.** One attempt stored the May file and failed before approving it, on a control table with an outdated column. [The next update](stored-but-not-approved.txt) loaded its 4,090,836 rows into Bronze. Silver left them out, because that run asked only for the months until April, and published them in the run that included May.

## Tests on Databricks

| Test | Commit | Result |
| --- | --- | --- |
| [A month is added, with joins in the validation](join-test-fails.txt) | `11c06fb` | Failed as in run 3, on 51 rows |
| [The same test, with one aggregate](join-test-passes.txt). Nothing else changed | `1819f4f` | Passed |
| [All the tests](tests-find-blocked-rollback.txt) | `cba5b52` | 177 passed and 3 failed. One had found the blocked way back |
| [All the tests, with the fix](tests.txt) | `9336ed1` | 191 passed |
| [All the tests, with the publication of Gold](tests-find-empty-delete.txt) | [not committed](#check-the-code-yourself) | 322 passed and 1 failed. It had found the empty commit |
| [All the tests, with the code of the last runs](tests-publication.txt) | `336e324` | 324 passed |
| [All the tests, with unfinished pages](tests-find-unfinished-pages.txt) | `5528ed0`, with two pages half written | 502 passed and 3 failed |
| [All the tests, on the commit of run 15](tests-completeness.txt) | `5528ed0` | 505 passed |
| [All the tests, on the commit of run 16](tests-gap-of-one-file.txt) | `c803af7` | 514 passed |

They run on serverless compute, and the two end-to-end tests refresh a pipeline of their own with the same code. What they skip needs the downloaded files or open-source Spark, and until `9336ed1` also DuckDB. It passes on Linux.

Two other runs failed before the one of `9336ed1`, and both faults were in the tests. One test looked for a name that only open-source Spark gives to an aggregate. Later the schema was full. Free Edition allows 100 tables, and the tests had left theirs behind. The test pipeline [now drops them](../operations.md#local-tests).

The tests of run 15 ran twice. The first time, the deployment had unfinished changes in `README.md` and `docs/decisions.md`: two links to a section that was not written yet, and two numbers that no page had. The three checks of the pages that failed found them. The code was the code of run 15. For the second time, only the committed files were deployed.

## Check the code yourself

Every task prints a code identity, computed from the files that Databricks received. Check out the commit and run [this command](../operations.md#run-and-inspect) to get the same value from Git. The commits were split by subject after the runs. Each one in this table has exactly the code that ran. The commit messages were edited on January 2, 2027, after these runs. That gave the commits new names and changed no file, so the identities are the same. Each commit also has its own definition of the identity, so these values stay true although later commits leave the studies and the tests out of it.

| Commit | Code identity | Runs |
| --- | --- | --- |
| [`a77676c`](https://github.com/Vinicius-Cerqueira/nyc-taxi-lakehouse/commit/a77676c) | `9e2462123e3ad8d86e4f16ec6c8a9afea3ab0e84aab119493376f75600bf28a5` | 1 and 2 |
| [`186019d`](https://github.com/Vinicius-Cerqueira/nyc-taxi-lakehouse/commit/186019d) | `0a00955996556f3d6f66237941db9830847dd59d52d396e1c15caf974da7e584` | May 2026, and the stored file that was not approved |
| [`11c06fb`](https://github.com/Vinicius-Cerqueira/nyc-taxi-lakehouse/commit/11c06fb) | `ceff95d0589d6becdadbe5c1f3c1dd2f00891a4a66253a92be5b157bfcfb7558` | 3 and the test with joins |
| [`1819f4f`](https://github.com/Vinicius-Cerqueira/nyc-taxi-lakehouse/commit/1819f4f) | `d5527eba8e7a04804c4de61bc563978d8363f56647d1fe6e66592d1959b8e068` | The test without joins |
| [`820bffc`](https://github.com/Vinicius-Cerqueira/nyc-taxi-lakehouse/commit/820bffc) | `f5ac1ac8df7e38ef248556db53ba6d55ac5c8f56b74f33160874201b3cb5c895` | 4, and the full refresh until June 2026 |
| [`abde5a0`](https://github.com/Vinicius-Cerqueira/nyc-taxi-lakehouse/commit/abde5a0) | `4df5314ca27046596547910a7b392307fd585b06e2a879259b712403e358c25a` | 5 to 8 |
| [`cba5b52`](https://github.com/Vinicius-Cerqueira/nyc-taxi-lakehouse/commit/cba5b52) | `f29f86d4d8c5f6e8a2d64341ace016784cb47636ebb24bf1ee5c4084c64cd054` | The tests that found the blocked way back |
| [`e368aab`](https://github.com/Vinicius-Cerqueira/nyc-taxi-lakehouse/commit/e368aab) | `8da6c5b3bb5cd773abeeda565c83de22dcb1e7e16b5e6c7878881f9dd42098db` | 9 |
| [`9336ed1`](https://github.com/Vinicius-Cerqueira/nyc-taxi-lakehouse/commit/9336ed1) | `290289674ef92b4fbab12ead56dbcb1a1c6bef9f45d1caa8def1e522c6bb4ea7` | 10 and its tests |
| [`b289d9d`](https://github.com/Vinicius-Cerqueira/nyc-taxi-lakehouse/commit/b289d9d) | `ec12a664abf612a834843f12df348a68f58bca91b92b92e03a61ca21ceeeb38b` | 12 to 14, the green runs after the first one, and the tests |
| [`5528ed0`](https://github.com/Vinicius-Cerqueira/nyc-taxi-lakehouse/commit/5528ed0) | `9b28c27a4aa15578bfd53c1815d9fb1366098057ad8ca601041b85eff78c9d50` | 15, the green runs around it and their tests |
| [`c803af7`](https://github.com/Vinicius-Cerqueira/nyc-taxi-lakehouse/commit/c803af7) | `fafb981080206b5f6e53ec825292b12ff27da84358d7a2e9ffd0ebf1a2a4e5bf` | 16, the green run after it and the tests |

Three versions in between were not committed. The tests that found the empty commit ran `b08a6e47`, without the fix. Run 11 had `33e07c6e`, with another text in the log of approvals. For both, the green files were still pending. The first load of green taxis had `c0c8a905`, which let DuckDB draw a progress bar in the log. The refused comparison of January 2 had `bf964e10`, with an empty list of gaps.

The logs come from the job and the pipeline event log, read through the Databricks API. `<user>` and `<run>` replace what identifies the account, and web addresses were left out. Dates and times are in UTC.

## What these runs do not show

- **The `prod` target in use**, or an account without admin rights. The CLI validates `prod` with `--strict`, and nothing was deployed there.
- **A price.** Free Edition has no bill, and the DBU of the same job on the same files [varied](#what-the-runs-used). The runs of January 2 are not in that reading.
- **A file that TLC replaced.** The corrected file is an altered copy. In these runs, no approved file had changed at the source.
- **Two people at once.** One deployment and one manifest were used at a time.
- **A correction of a green file.** Only the tests have one, and their files are synthetic.
- **A new month with `daily_volume`.** Each service built the view once. No run has refreshed it after new rows.
