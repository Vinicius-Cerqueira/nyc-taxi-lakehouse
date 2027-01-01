# Design decisions

[Overview](../README.md) · [Architecture](architecture.md) · [Databricks runs](evidence/README.md) · [Demonstration](demo.md) · [Operations](operations.md)

Three earlier designs of this pipeline were replaced. They come first, because the first two problems showed up only on Databricks. The table below has the other decisions, with the alternative that was rejected and what would reopen each one.

## Designs that were replaced

### 1. The incremental refresh was slower than a full one

The first design joined Silver with the table of approved files. Each new month was a new row in that table, and a new row could match anything in Bronze, so the engine read all of it. Adding April 2026 took 184 seconds in Silver. Computing all of Silver had taken 52.

The [current design](../src/sdp/silver.py) asks the opposite question. Silver keeps every version that is not in `replaced_files`. A new month does not change that table, so the refresh reads the new file and nothing else. June 2026 took 12 seconds and July took 10.

### 2. Checks that ran in the middle of a change

**A correct month was rejected.** The validation joined three summaries: approvals, Bronze and Silver. Refreshed incrementally, it rejected June 2026. The record in the error had the June trips of Silver and no trip of Bronze, although both tables were complete.

**A wrong file blocked the way back.** Silver raised an error for a passenger count that is not a whole number. A test on Databricks approved such a file by mistake and then restored the right one. Silver kept failing on the wrong file, although its query leaves replaced files out.

**The same test on two commits showed what had rejected June.** They differ only in the validation. [With the joins](evidence/join-test-fails.txt), the step that adds a month failed on 51 synthetic rows, with the same rules broken and the same empty Bronze. [With one aggregate](evidence/join-test-passes.txt), it passed. The likely mechanism is that an incremental refresh computes the change of a join in parts, and runs the check on rows that the finished query does not have.

Silver therefore raises no error any more. The [validation is one aggregate](../src/sdp/quality.py) over the union of the tables, and each file version gets one result with all its numbers. Both failures were safe: Gold kept its previous rows.

### 3. One stream per file

The five-month version declared one Auto Loader stream for each file, because two schemas cannot share a stream. That would be 47 streams now, and one more per month. The files of one schema now share a folder and a stream. There are four.

## Would DuckDB be enough?

For the published report, yes. The [local runner](../analysis/reproduce.py) computes the same tables from the 47 files in a few minutes on a laptop, without a cluster. If one person needed one report on a closed period, that would be the right design.

The pipeline earns its cost when several of these hold: consumers query a governed table all the time, files are corrected after publication, a wrong file must not replace a good result, and someone else has to find out which version of a file is being served.

## Decisions

| Requirement | Choice | Rejected | Cost | Reopen when |
| --- | --- | --- | --- | --- |
| Correct a file and be able to go back | The unit of correction is a file version, its name plus its SHA-256. Bronze keeps every version, and a reviewed manifest decides which one Silver reads. | Overwriting the month, or a merge by trip | A whole file is replaced even for one changed row. | TLC publishes a trip ID |
| Publish only what somebody reviewed | The manifest is in the repository. `prod` refuses any other one, and the report says when a run in `dev` used one. | A list that the job can change | A new month waits for a person. | |
| Stop when a file changes at the source | One replaced file stops the whole run, with the new month too, until somebody decides. `use_retained_copy` goes on with the approved version. | Going on with a warning | A change in an old file can delay a new month. | TLC replaces files often |
| Leave the published rows alone when a month arrives | The pipeline asks for incremental refreshes with `refresh_policy`. A full refresh makes every row a change for the next table that reads Gold. | The automatic policy. It [computed Gold again for May](evidence/may-2026.txt), because the new row is a tenth of the bytes in the small table of approved files | It is [no faster at this size](evidence/README.md#what-each-run-did). And after a change in the definition of Silver, `gold_trips` took 169 seconds, when a full refresh takes less than a minute | No table reads Gold incrementally, or definitions change often |
| Charge the right month | The local pickup time decides. | The month in the file name | A correction can change a neighboring month. | A consumer needs the months as delivered |
| Keep every record | Nothing is deleted as a duplicate. Gold counts records and [rides](../analysis/app_trips.md#is-any-ride-counted-twice). | `DISTINCT`. It [misses the double records](../analysis/exploration.md#5-repeated-rows), and on a few columns it deletes different trips | The consumer has to choose between records and rides. | TLC publishes a trip ID |
| Notice a schema change | Each schema is a contract that a person approved. An unknown column stops the file. | Automatic schema evolution. A new column would arrive without anyone reading it | A new schema waits for a review. | |
| Notice a change of meaning | The report warns about low passenger coverage, a jump in the average charge and rides recorded twice. | Schema and row counts alone. They saw none of the three | Each alarm needs a limit that someone chose. | An alarm rings without a reason |
| Do not download 2.9 GB in every run | Compare the server's ETag and check the hash of the stored copy. | Downloading everything to hash it | It trusts the server to change the ETag. | A file changes under the same ETag |
| Never publish a failed validation | Each Gold query checks that its Silver rows are the ones that were validated. | Trusting the last result alone. A failed update leaves the earlier one in place | One more aggregate in each Gold table. | |
| Trust the published rows | The same job reads the source files again and compares every trip with Gold. Each month is compared by its number of rows and the sum of a 64-bit hash of every row. Only a month that differs is [compared row by row](../validation/acceptance.py). | A separate job that someone has to remember, or a comparison row by row in every run. That one would shuffle 166 million trips each time | It takes half of the run time, and it runs after the publication. A view that changes only after the comparison would close that gap. | A consumer cannot wait for the job |
| Do not report an old result as current | The report requires the approved versions and one completed update, before and after its queries. | Trusting the state of the last update | It blocks when an event is late. | False blocks become frequent |

## What grows with the data

- **The comparison with the files** reads all of them in every run. It is the first thing to restrict to the months that changed.
- **The manifest and the stored files** are hashed again in every run, 2.9 GB now.
- **Storage** grows by a whole file with each correction. Nothing removes old versions, because a rollback needs them.
- **`gold_trips` is one table without clustering.** At 2.2 GB it is not worth it. [Liquid clustering](https://docs.databricks.com/aws/en/delta/clustering) by pickup time would be the next step if consumers filtered by date.
