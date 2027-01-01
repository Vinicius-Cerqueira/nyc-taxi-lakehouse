# Design decisions

[Overview](../README.md) · [Architecture](architecture.md) · [Databricks run](evidence/README.md) · [Demonstration](demo.md) · [Operations](operations.md)

Each decision names the alternative that was rejected, what it costs and what would reopen it. Three of them replaced an earlier design after a measurement on Databricks.

## Would DuckDB be enough?

For the published report, yes. The [local runner](../analysis/reproduce.py) computes the same tables from the 47 files in about two minutes on a laptop, without a cluster. If one person needed one report on a closed period, that would be the right design.

The pipeline earns its cost when several of these hold: consumers query a governed table all the time, files are corrected after publication, a wrong file must not replace a good result, and someone else has to find out which version of a file is being served.

## Decisions

| Requirement | Choice | Rejected | Cost | Reopen when |
| --- | --- | --- | --- | --- |
| Correct a file and be able to go back | The unit of correction is a file version, its name plus its SHA-256. Bronze keeps every version, and a reviewed manifest decides which one Silver reads. | Overwriting the month, or a merge by trip | A whole file is replaced even for one changed row. | TLC publishes a trip ID |
| Charge the right month | The local pickup time decides. | The month in the file name | A correction can change a neighboring month. | A consumer needs the months as delivered |
| Keep every legitimate record | Nothing is deleted as a duplicate. Rides with two records are [counted apart](../analysis/app_trips.md#is-any-ride-counted-twice). | `DISTINCT`. It [misses those rides](../analysis/exploration.md#5-repeated-rows) and deletes others | The consumer has to choose between records and rides. | TLC publishes a trip ID |
| Notice a schema change | Each schema is a contract that a person approved. An unknown column stops the file. | Automatic schema evolution. A new column would arrive without anyone reading it | A new schema waits for a review. | |
| Notice a change of meaning | The report warns about low passenger coverage, a jump in the average charge and rides with two records. | Schema and row counts alone. They saw none of the three | Each alarm needs a limit that someone chose. | An alarm rings without a reason |
| Do not download 2.9 GB in every run | Compare the server's ETag and check the hash of the stored copy. | Downloading everything to hash it | It trusts the server to change the ETag. | A file changes under the same ETag |
| Read only what changed | Silver leaves out the versions in a small table of replaced files. | See [the first design](#1-the-incremental-refresh-was-slower-than-a-full-one) | The approvals have to be published as tables before each refresh. | |
| One verdict per file version | The checks are one aggregate over a union. | See [the join](#2-a-check-that-saw-half-of-a-change) | Less familiar than a join. | |
| Never publish a failed check | Each Gold query compares its own Silver rows with the verdict about them. | Trusting the verdict alone. A failed update leaves the earlier one visible | One more aggregate in each Gold table. | |
| One stream per schema | Auto Loader reads the folder of each contract. | See [one stream per file](#3-one-stream-per-file) | A file with another schema must go to another folder. | |
| Trust the published rows | The same job reads the source files again and compares every trip with Gold. | A separate job that someone has to remember | It takes half of the run time, and it runs after the publication. | The run time matters more than finding out the same day |
| Do not report an old result as current | The report requires the approved versions and one completed update, before and after its queries. | Trusting the state of the last update | It blocks when an event is late. | False blocks become frequent |

## What the measurements changed

### 1. The incremental refresh was slower than a full one

The first design joined Silver with the table of approved files. Each new month was a new row in that table, and a new row could match anything in Bronze, so the engine read all of it. Adding April 2026 took 184 seconds in Silver. Computing everything again took 52.

The [current design](../src/sdp/silver.py) inverts the question. Silver keeps every version that is not in `replaced_files`. A new month does not change that table, so the refresh reads the new file and nothing else. June 2026 took 12 seconds and July took 10.

### 2. A check that saw half of a change

The validation joined three summaries: approvals, Bronze and Silver. When Databricks refreshed it incrementally, it rejected June 2026. The record in the error had the June trips of Silver and no trip in Bronze, although both tables were complete. The engine computes the change of a join in parts and evaluates the expectations in between.

It failed safe, because Gold kept its previous rows. But the same join would have failed on some later day without anyone changing the code. The [checks are now one aggregate](../src/sdp/quality.py) over the union of the tables, where each file version gets one verdict with all its numbers.

### 3. One stream per file

The five-month version declared one Auto Loader stream for each file, because two schemas cannot share a stream. That meant 47 streams now, and one more per month. The files of one schema now share a folder and a stream. There are four.

## What grows with the data

- **The comparison with the files** reads all of them in every run. It is the first thing to restrict to the months that changed.
- **The manifest and the stored files** are hashed again in every run, 2.9 GB now.
- **Storage** grows by a whole file with each correction. Nothing removes old versions, because a rollback needs them.
- **`gold_trips` is one table without clustering.** At 2.4 GB it is not worth it. [Liquid clustering](https://docs.databricks.com/aws/en/delta/clustering) by pickup time would be the next step if consumers filtered by date.
