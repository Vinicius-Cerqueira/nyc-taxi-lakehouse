# Design decisions

[Overview](../README.md) · [Architecture](architecture.md) · [Databricks runs](evidence/README.md) · [Demonstration](demo.md) · [Operations](operations.md)

Three earlier designs of this pipeline were replaced. They come first, because the first two problems showed up only on Databricks. Then come [a source that was short](#a-file-can-be-faithful-and-the-source-incomplete) and [a gap that is still open](#gold-is-public-before-the-last-comparison). The [table](#decisions) has the other decisions, with the alternative that was rejected and what would reopen each one.

## Designs that were replaced

### 1. The incremental refresh was slower than a full one

The first design joined Silver with the table of approved files. Each new month was a new row in that table, and a new row could match anything in Bronze, so the engine read all of it. Adding April 2026 took 184 seconds in Silver. Computing all of Silver had taken 52.

The [current design](../src/sdp/silver.py) asks the opposite question. Silver keeps every version that is not in `replaced_files`. A new month does not change that table, so the refresh reads the new file and nothing else. June 2026 took 12 seconds and July took 10.

The times are single runs of different months. [The rows and bytes that each refresh read](evidence/README.md#what-the-runs-used) do not depend on how busy the platform was. To add one month, the first design read 150,345,959 rows and 2,383 MB, and the present one read 7,064,312 rows and 59 MB. [Why that settles it](#how-to-compare-the-refresh-designs).

### 2. Checks that ran in the middle of a change

**A correct month was rejected.** The validation joined three summaries: approvals, Bronze and Silver. Refreshed incrementally, it rejected June 2026. The record in the error had the June trips of Silver and no trip of Bronze, although both tables were complete.

**A wrong file blocked the way back.** Silver raised an error for a passenger count that is not a whole number. A test on Databricks approved such a file by mistake and then restored the right one. Silver kept failing on the wrong file, although its query leaves replaced files out.

**The same test on two commits showed what had rejected June.** They differ only in the validation. [With the joins](evidence/join-test-fails.txt), the step that adds a month failed on 51 synthetic rows, with the same rules broken and the same empty Bronze. [With one aggregate](evidence/join-test-passes.txt), it passed. The likely mechanism is that an incremental refresh computes the change of a join in parts, and runs the check on rows that the finished query does not have. [Three tiny tables are enough to repeat it](false-expectation/README.md), without the rest of this project.

Silver therefore raises no error any more. The [validation is one aggregate](../src/sdp/quality.py) over the union of the tables, and each file version gets one result with all its numbers. Both failures were safe: Gold kept its previous rows.

### 3. One stream per file

The five-month version declared one Auto Loader stream for each file, because two schemas cannot share a stream. That would be 47 streams now, and one more per month. The files of one schema now share a folder and a stream. There are four.

## Would DuckDB be enough?

For the published report, yes. The [local runner](../analysis/reproduce.py) computes the same tables from the 47 files in a few minutes on a laptop, without a cluster. If one person needed one report on a closed period, that would be the right design.

The pipeline earns its cost when several of these hold: consumers query a governed table all the time, files are corrected after publication, a wrong file must not replace a good result, and someone else has to find out which version of a file is being served.

## A file can be faithful and the source incomplete

**Every table was equal to its file, and the file was short.** TLC's files have almost no yellow trip outside Flex Fare from September 21, 2023 at 13:07 to the end of September 24. [An estimated 392,000 records](../analysis/missing_days.md) are missing. No check could see it, because each one takes the file as the truth.

| Option | What a reader would get |
| --- | --- |
| Block the month | No September 2023 at all. TLC never restored the days |
| Fill it in | Trips that no file has |
| Warn in a log | The same table. The warning is somewhere else |
| **Declare it** (in use) | The rows as delivered, and `days_with_gap` next to them, from a [reviewed list](../config/known_gaps.json) |

**Two conditions find such a day.** A provider falls under 40% of its usual trips, and the other service keeps at least 75% of its own. In 1,400 days [the rule](../src/sdp/completeness.py) finds those four and no other. An anomaly model asks whether a day is unusual, and a blizzard is. The rule asks whether one service stopped alone, and two counts answer it. The comparison of both services refuses a day that nobody declared.

**What it cannot see:** a loss of a few hours, a provider with fewer than 1,000 trips a day, and a day that both services lost.

**What it names by mistake:** a large provider that closes, starts or passes its taxis on from one day to the next. None did in these files. To ask for normal weeks on both sides would spare those days, and it would also miss a provider that is lost for a month. [What to do then](operations.md#when-the-comparison-names-a-quiet-day).

**Other wrong files pass too.** [What would still pass](what-would-pass.md) injects 25 faults, runs every check on them and says what was decided about the ones that none sees.

## Gold is public before the last comparison

The pipeline checks the count and the total of every file before it replaces Gold. The comparison of every row with the files is another task, and it runs later. A lost trip passes the first check when another one with the same charge is there twice. [A test records the gap](../tests/test_scenarios.py): a direct query of Gold reads the wrong rows before and after the comparison fails.

**What the platform allows**, read in the documentation on January 1, 2027:

- A materialized view has [no time travel](https://docs.databricks.com/aws/en/ldp/limitations) and [cannot be cloned](https://docs.databricks.com/aws/en/delta/clone). So nobody can hold on to an earlier version of Gold, or publish a pointer to it.
- A [transaction](https://docs.databricks.com/aws/en/transactions/) can change several tables at once. They have to be managed tables with catalog commits. It can read a materialized view and not write one.
- Replacing two views one after the other is two changes. A reader between them gets one of each.

| Option | How it works | Who still reads unchecked rows | Cost |
| --- | --- | --- | --- |
| **A. Copies behind one approval** (in use in `dev`) | After the comparison, the job copies both Gold tables with the number of the publication in every row. Inserting one row in a table of approvals makes that number public, and both public views read only it. | Whoever queries the pipeline's own tables | One copy of Gold for each publication that is kept |
| B. Two tables in one transaction | `BEGIN ATOMIC` replaces both public tables at once | The same. And two queries of one reader can still get two versions | One copy. It depends on catalog commits, which nobody has tried here on Free Edition |
| C. An export for each run | The job writes the monthly results to a folder, and the report reads only approved folders | Everybody who queries Gold | Almost nothing |

**Why A.** One inserted row is one commit in any Delta table, so the whole design runs in [local tests](../tests/test_publication.py), and a reader can name the publication. The [comparison of both services](architecture.md#the-comparison-of-both-services) uses the same idea without copies, because its result is one small table.

**The copies are checked, and not Gold.** Gold can change between the comparison and the copy. So [`publish_gold`](../validation/publish_gold.py) compares the rows that it copied, month by month, with what the comparison of the same run read from the files.

| Situation | What a reader of the public views gets |
| --- | --- |
| First load | Nothing, until a publication is approved |
| The comparison fails, or Gold changes after it | The last approved publication. The new copies have a number that no view shows, and the next approval deletes them |
| The same files again | The same rows under the same number. The run checks the copies that are public, confirms them with one row and copies nothing, so the earlier publications stay |
| The same run repaired | The same. An approved publication never changes. If another file was approved by then, the repair fails |
| An old run that ends after a newer one | The newer one. Delta skips the approval of the old run, and its task fails |
| Going back | The publication that somebody names. [One row is inserted](operations.md#read-gold-and-go-back) and no trip is copied |
| Several queries on one version | Each row has the number of its publication. The views that end in `_by_publication` show the last three |

**What was seen.** In `dev`, [the first publication](evidence/README.md#gold-published-after-the-comparison) copied 166,147,888 trips, and the next run found the same rows and copied nothing. Then an altered April was published and taken back by its number, while `gold_trips` still had it. Everything else in this table comes from [tests](../tests/test_publication.py) on synthetic trips, in local Delta and on Databricks.

**The public months say which of them are short.** `days_with_gap` counts the days on which TLC's files miss trips, from a [reviewed list](../config/known_gaps.json). That is about the source and not about a publication, so an earlier publication shows what is known today. A gap belongs to the version of the file in which somebody measured it. Another version may have the trips, so both publications refuse it until the gap is measured again. `publish_gold` never looks for such days itself. The yellow job runs before the green one, so a new month has no other service to be compared with yet.

**What stays open.** `gold_trips` and `gold_monthly_trips` change as early as before, so readers should get the views and no grant on these tables. That was not tried with a second user. `prod` does not have the task.

## Decisions

| Requirement | Choice | Rejected | Cost | Reopen when |
| --- | --- | --- | --- | --- |
| Correct a file and be able to go back | The unit of correction is a file version, its name plus its SHA-256. Bronze keeps every version, and a reviewed manifest decides which one Silver reads. | Overwriting the month, or a merge by trip | A whole file is replaced even for one changed row. | TLC publishes a trip ID |
| Publish only what somebody reviewed | The manifest is in the repository. `prod` refuses any other one, and the report says when a run in `dev` used one. | A list that the job can change | A new month waits for a person. | |
| Stop when a file changes at the source | One replaced file stops the whole run, with the new month too, until somebody decides. `use_retained_copy` goes on with the approved version. | Going on with a warning | A change in an old file can delay a new month. | TLC replaces files often |
| Leave the published rows alone when a month arrives | The pipeline asks for incremental refreshes with `refresh_policy`. A full refresh makes every row a change for the next table that reads Gold. | The automatic policy. It [computed Gold again for May](evidence/may-2026.txt), because the new row is a tenth of the bytes in the small table of approved files | It is [no faster at this size](evidence/README.md#what-each-run-did). And after a change in the definition of Silver, `gold_trips` took 169 seconds, when a full refresh takes less than a minute | No table reads Gold incrementally, or definitions change often |
| Charge the right month | The local pickup time decides. | The month in the file name | A correction can change a neighboring month. | A consumer needs the months as delivered |
| Keep every record | Nothing is deleted as a duplicate. Gold counts records and [estimated rides](../analysis/ride_key.md). | `DISTINCT`. It [misses the probable duplicates](../analysis/exploration.md#5-repeated-rows), and on a few columns it deletes different trips | The consumer has to choose between records and rides. The rides are an estimate. | TLC publishes a trip ID |
| Add a second taxi service | One [`Service`](../src/sdp/services.py) holds what differs: file names, schemas, columns and delays. The modules are shared, and each service has its own schema, manifest, landing folder and pipeline. | A copy of the pipeline, where each fix has to be made twice. One table for both, where a column would mean two things | A change in a shared module has to be tested for both | A source with another shape, such as [for-hire trips](hvfhv-pilot.md) |
| Study a source before loading it | Uber and Lyft are [a study](../analysis/uber_lyft.md) of two files in DuckDB, with small tables in the repository. The files stay `pending`, and [their schema](../src/sdp/contracts.py) is not among the approved ones. | Loading 22.7 GB first, and asking later | The study repeats the rules in [PySpark](../src/sdp/hvfhv.py) to prove them, and nothing refreshes it | Somebody would decide something with the time by zone |
| Compare two services | Trip records by pickup month. A missing value, a zero, an unknown code and a file without the field have their own counts. | The yellow rule for Flex Fare. It [finds no green trip](../analysis/green.md#why-the-yellow-rule-does-not-work-here) | Fares and charges are not compared. The rides are, as [an estimate](../analysis/ride_key.md#green-taxis) outside the table | TLC fills in the payment type of requested green trips |
| Notice a schema change | Each schema is a contract that a person approved. An unknown column stops the file. | Automatic schema evolution. A new column would arrive without anyone reading it | A new schema waits for a review. | |
| Notice a change of meaning | The report warns about low passenger coverage, a jump in the average charge and probable duplicates. | Schema and row counts alone. They saw none of the three | Each alarm needs a limit that someone chose. | An alarm rings without a reason |
| Notice missing values | A missing pickup time or charge blocks its file. None of the 94 files has one. The passenger count has a limit that warns. In October 2026 three in ten records had none, and they were right. | A limit that blocks for every column. It would have stopped correct months | One record without a charge stops a whole month, until somebody decides. | TLC delivers such a record and says what it means |
| Notice a day that the source lost | The comparison of both services refuses a day on which a provider went quiet alone, until somebody declares it. The public tables count the declared days. [Why a rule, and what it misses](#a-file-can-be-faithful-and-the-source-incomplete). | Taking the file as the truth. It hid four days of September 2023 | A new yellow month is public before the rule can look at it. | TLC publishes its own count of each day |
| Do not download 2.9 GB in every run | Compare the server's ETag and check the hash of the stored copy. | Downloading everything to hash it | It trusts the server to change the ETag. | A file changes under the same ETag |
| Never publish a failed validation | Each Gold query checks that its Silver rows are the ones that were validated. | Trusting the last result alone. A failed update leaves the earlier one in place | One more aggregate in each Gold table. | |
| Trust the published rows | The same job reads the source files again and compares every trip with Gold. Each month is compared by its number of rows and the sum of a 64-bit hash of every row. Only a month that differs is [compared row by row](../validation/acceptance.py). | A separate job that someone has to remember, or a comparison row by row in every run. That one would shuffle 166 million trips each time | It takes half of the run time, and it runs after the publication. [How to close that gap](#gold-is-public-before-the-last-comparison). | A consumer cannot wait for the job |
| Do not report an old result as current | The report requires the approved versions and one completed update, before and after its queries. | Trusting the state of the last update | It blocks when an event is late. | False blocks become frequent |

## What grows with the data

- **The comparison with the files** reads all of them in every run. The green job adds another reading of the yellow files. It is also [the larger part of what a run uses](evidence/README.md#what-the-runs-used): adding July 2026 took 0.63 DBU for the pipeline and 1.28 for the other tasks. At about 2 DBU a month, nobody should check less to save it. With much more data, it would be the first thing to restrict to the months that changed.
- **The manifest and the stored files** are hashed again in every run, 2.9 GB now.
- **Storage** grows by a whole file with each correction. Nothing removes old versions, because a rollback needs them. In `dev`, up to three published copies of Gold stay too, 2.2 GB each.
- **`gold_trips` is one table without clustering.** At 2.2 GB it is not worth it. [Liquid clustering](https://docs.databricks.com/aws/en/delta/clustering) by pickup time would be the next step if consumers filtered by date.

## How to compare the refresh designs

Rows and bytes settled it: to add one month, the first design read 21 times the rows and 40 times the bytes of the present one, and neither count depends on how busy the serverless compute was. The two runs added different months of 3.8 and 3.5 million rows, which is far from enough to explain such a difference. How many seconds or DBU the present design saves would still need repeated runs of both designs from the same tables, because the same job on the same files has used from 0.52 to 2.14 DBU.
