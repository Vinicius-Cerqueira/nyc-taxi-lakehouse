# Databricks runs of January 1, 2027

[Overview](../../README.md) · [Architecture](../architecture.md) · [Decisions](../decisions.md) · [Operations](../operations.md) · [Bundle](../../databricks.yml)

The lakehouse ran on Databricks Free Edition, on serverless compute, in the `dev` target, with CLI 1.34.0 and Spark 4.2.0. With the 47 files in place, Bronze had 169,547,590 rows and Gold had 166,147,888 trips.

**Every row matched the source.** With all the files in place, the [comparison with the files](5-august-to-october-2026.txt) passed its 21 criteria. Nine of them are totals that DuckDB had computed on another computer, such as US$ 4,704,565,371.97 in charges.

![A new month on Databricks. July 2026 arrives. One of four Auto Loader streams wrote 3,530,109 rows to Bronze. Silver read only those rows, in 10 seconds. Gold changed only what it had to. The job also verified the files before and compared every trip with them afterwards.](new-month.svg)

The picture was drawn from the job run and the pipeline event log. It is not a screenshot.

## What each run did

| Run | Commit | Bronze wrote | Silver | `gold_trips` | Pipeline |
| --- | --- | ---: | ---: | ---: | ---: |
| [1. First load, 40 files](1-first-load.txt) | `afe3c2b` | 142,679,303 | everything, 52 s | everything, 40 s | 235 s |
| [2. April 2026, first design](2-april-2026.txt) | `afe3c2b` | 3,831,240 | new rows, **184 s** | everything, 43 s | 293 s |
| [3. June 2026, new schema](3-june-2026.txt) | `3baa2de` | 3,837,248 | new rows, 12 s | not published | [failed](#what-went-wrong-on-the-way) |
| [4. July 2026](4-july-2026.txt) | `f85db50` | 3,530,109 | new rows, 10 s | changed rows, 18 s | 123 s |
| [5. August to October 2026](5-august-to-october-2026.txt) | `43c6267` | 11,578,854 | new rows, 17 s | changed rows, 42 s | 152 s |
| [6. The same 47 files again](6-same-files.txt) | `43c6267` | none | skipped | skipped | 55 s |
| [7. April 2023 corrected](7-correction.txt) | `43c6267` | 3,288,250 | changed rows, 25 s | changed rows, 45 s | 166 s |
| [8. April 2023 restored](8-rollback.txt) | `43c6267` | none | changed rows, 23 s | changed rows, 42 s | 145 s |

The whole job takes about seven minutes. Half of that is the comparison with the source files, which reads all of them in every run.

[Computing both Gold tables again](full-refresh.txt), after a change in their checks, took 54 and 55 seconds. In run 4 they took 18 and 33.

## The correction and the way back

Runs 7 and 8 are a [drill](../../validation/drill.py) on the real April 2023 file. A copy with one charge changed, from US$ 14.64 to US$ 16.64, was approved in a separate manifest. The trip began at 23:59:59 on March 31. Then the job ran with the original manifest again.

| After run | March 2023 | April 2023 | Versions of the April file in Bronze |
| --- | ---: | ---: | --- |
| 6 | US$ 94,634,027.66 | US$ 92,956,843.11 | `95c01c53` |
| 7 | US$ 94,634,029.66 | US$ 92,956,843.11 | `95c01c53`, `3e45ef9c` |
| 8 | US$ 94,634,027.66 | US$ 92,956,843.11 | `95c01c53`, `3e45ef9c` |

The other 46 files were not loaded again. After each run, every published trip was compared with the approved files and nothing was missing or unexpected.

## What went wrong on the way

- **April took longer than a full refresh.** The engine read all of Bronze to add one month. [The join was inverted](../decisions.md#1-the-incremental-refresh-was-slower-than-a-full-one), and July took 10 seconds.
- **June was rejected by mistake.** The [record in the error](3-june-2026.txt) has the June trips of Silver and none of Bronze, although both tables were complete. Databricks tried three times with the same result, and Gold kept its previous rows. [The checks no longer join tables](../decisions.md#2-checks-that-ran-in-the-middle-of-a-change), and June was published in a later run.
- **A stopped run left a file behind.** One attempt stored the May file and failed before approving it, on a control table with an outdated column. [The next update](stored-but-not-approved.txt) loaded its 4,090,836 rows into Bronze. Silver left them out, because that run asked only for the months until April, and published them in the run that included May.

## Check the code yourself

Every task prints a code identity, computed from the files that Databricks received. Check out the commit and run [this command](../operations.md#run-and-inspect) to get the same value from Git.

| Commit | Code identity | Runs |
| --- | --- | --- |
| `afe3c2b` | `9e2462123e3ad8d86e4f16ec6c8a9afea3ab0e84aab119493376f75600bf28a5` | 1 and 2 |
| `6729d3e` | `0a00955996556f3d6f66237941db9830847dd59d52d396e1c15caf974da7e584` | The stored file that was not approved |
| `3baa2de` | `ceff95d0589d6becdadbe5c1f3c1dd2f00891a4a66253a92be5b157bfcfb7558` | 3 |
| `f85db50` | `f5ac1ac8df7e38ef248556db53ba6d55ac5c8f56b74f33160874201b3cb5c895` | 4 and the full refresh of Gold |
| `43c6267` | `4df5314ca27046596547910a7b392307fd585b06e2a879259b712403e358c25a` | 5 to 9 |

The logs come from the job and the pipeline event log, read through the Databricks API. `<user>` and `<run>` replace what identifies the account, and web addresses were left out. Dates and times are in UTC.

## What these runs do not show

- **The `prod` target in use**, or an account without admin rights. The CLI validates `prod` with `--strict`, and nothing was deployed there.
- **Cost.** The times are single runs on shared serverless compute. No DBU was measured.
- **A file that TLC replaced.** The corrected file is an altered copy. In these runs, no approved file had changed at the source.
- **Two people at once.** One deployment and one manifest were used at a time.
