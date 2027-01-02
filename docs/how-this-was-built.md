# How this was built

[Overview](../README.md) · [Decisions](decisions.md) · [Databricks runs](evidence/README.md) · [The missing days](../analysis/missing_days.md)

AI assistants took part in most of this repository. Of its first 111 commits, 97 name one as co-author. They wrote code, tests, studies and pages, and they ran the jobs in `dev`. This page says where they were wrong and how it showed, because nobody can see that in the code.

## Where the assistants were wrong

| What was wrong | How it showed | What changed |
| --- | --- | --- |
| **The 23 checks accepted a source that misses three days.** Each one takes the file as the truth. | An assistant was asked to attack the main claim. It compared the providers with each other and with another service, day by day. | [The gap is declared](../config/known_gaps.json), and the published growth says so. [The study](../analysis/missing_days.md) |
| **The fix for the missing days trusted its own estimate for ever.** If TLC sends the trips one day, the file and the estimate would count them twice. | Another assistant reviewed the change, and repeated it with the trips put back. | A gap belongs to the version of the file in which it was measured. [`7009773`](https://github.com/Vinicius-Cerqueira/nyc-taxi-lakehouse/commit/7009773) |
| **Pages said more than the logs.** | A review read every sentence next to the log behind it. | [`2706319`](https://github.com/Vinicius-Cerqueira/nyc-taxi-lakehouse/commit/2706319) |
| **A picture named a winner that the study does not name.** The gap was 9 seconds, and the limit of the study is 10. | A review compared the picture with the rules on the page. | [`922caa4`](https://github.com/Vinicius-Cerqueira/nyc-taxi-lakehouse/commit/922caa4). The table, the picture and the code use one limit now. |
| **A log said that a person had approved something.** An assistant had run the command. | The log was read again. | The task writes what was done, and not who did it. [The row is still there](evidence/README.md#gold-published-after-the-comparison) |
| **A record without a pickup time counted as a weekend trip.** | The same rule was written again in another engine, and the two did not agree. | Both engines leave it out of the week. [The comparison](hvfhv-pilot.md#two-engines) |

None of these failed a test. The code ran, and the result looked right.

## What made them show

- **Another question.** "Does it work?" had a good answer each time. "What would have to be true for this to be wrong?" found the first row of the table.
- **Another reader.** The assistant that wrote the fix had also tested it. The one that had not written it asked what happens when the source is repaired.
- **Two engines without shared code.** A rule that is written twice disagrees with itself when it is wrong once. When the same idea is wrong in both, [nothing shows](../analysis/ride_key.md#what-the-recount-cannot-see).
- **Rules before data.** What September had to show was [committed before its file was read](hvfhv-pilot.md#rules-fixed-before-september-was-read). Two of thirteen answers fell, and the page says so.
- **Pages tied to results.** A test fails when a number in the text is not in a computed table.
- **Logs with the identity of the code.** Each run names the exact files that ran, so an old result cannot pass for a new one.

## What the owner decides

- Which version of each file the lakehouse may read. The 47 green files were approved on January 1, 2027, after an automated check.
- What is published: every pull request, and every run in `dev`. Nothing has gone to `prod`.
- What the project is about, and [what stays out of it](decisions.md#would-duckdb-be-enough).
