# Design decisions

[Overview](../README.md) · [Demonstration](demo.md) · [Operations](operations.md) · [Experiments](experiments.md)

Suppose TLC republishes the April file with a corrected March trip. The right month must change, trips that look identical must survive, and consumers must not read a stale result as current. Each decision below names the requirement behind it, its cost and the observation that would reopen it.

## Would DuckDB be enough?

For the published report, yes. The [local runner](../analysis/reproduce.py) computes the same tables from the five files in about two seconds once they are cached, with no cluster. If the only consumer were a static report on a closed period, that would be the right design.

SDP earns its cost when several of these hold: consumers query a governed table continuously, corrections arrive after publication, a bad version must not replace a good result, and someone other than the author must trace which file version is being served. If corrections stop and the report stays the only consumer, the pipeline should be retired in favor of the local runner.

## The four decisions behind the design

**File identity and trip identity are different.** The five Gold columns contain 137 pairs of identical rows that differ in other source fields. A `DISTINCT` would discard $2,388.01 in reported charges. The pipeline handles replay at the file-version level and preserves the [original multiplicity](../analysis/exploration.md#6-trip-identity-and-duplicates).

**Pickup time determines the business period.** The April file includes 41 March pickups. Across the dataset, 333 in-range trips belong to a different month than the file label. The pipeline keeps the source file for traceability and uses `TIMESTAMP_NTZ` for the New York wall clock.

**Gold checks its own inputs.** A failed refresh can leave an earlier validation result visible. The [publication check](../src/sdp/quality.py) also runs inside Gold, including when Silver is empty. This adds work. On a [replay in Databricks](evidence/README.md#why-gold-recomputes-on-a-replay), at commit `a7cabc4`, Silver was skipped while validation and both Gold tables were recomputed. [Tests](../tests/test_sdp.py) cover missing versions, duplicate loads and mismatched sums.

**Why SDP here?** The static report alone would not justify it. [DuckDB is enough for that](#would-duckdb-be-enough). SDP serves a table that is corrected after publication, with managed checkpoints, a declared dependency graph and an event log to trace failures. One flow per version is manageable for this snapshot but grows with the file count. SDP is the only workflow. An earlier batch version was removed because it reused the same transformations, so comparing the two could not reveal a shared error, while it doubled the jobs and code to maintain. The [acceptance job](../validation/check_acceptance.py) now compares every Gold row with the approved source files instead. The [DuckDB report](../analysis/reproduce.py) calculates the metrics from the source files without Spark.

## Decision log

| Requirement | Choice | Rejected alternative | Evidence | Cost | Reopen when |
| --- | --- | --- | --- | --- | --- |
| Correct a file without losing legitimate repeats | Identity is file name plus SHA-256 | `DISTINCT` or a trip key | 137 repeated pairs worth US$ 2,388.01 differ in [other source fields](../analysis/exploration.md#6-trip-identity-and-duplicates) | Replaces a whole file even for one changed row | TLC publishes a trip identifier |
| Charge the right month | Group by local pickup time | Month in the file name | 333 trips sit in another month's file. [The demonstration](demo.md) shows a correct total with two wrong months | A correction can change neighboring months | A consumer needs the reporting month as delivered |
| Notice a source change, and still be able to go back | Download on every run, with an explicit `use_retained_copy` for rollback | Always reuse the landing copy | [Rollback tests](../tests/test_landing.py) cover both paths | About 264 MB per replay | Transfer cost or source outages matter more than early detection |
| Distinguish a missing column from a recorded null | Require all 19 columns on first storage of each file version | Require all 19 even for historical replays | [Staging tests](../tests/test_landing.py) remove each column in turn. A [rollback test](../tests/test_scenarios.py) restores a stored version without `congestion_surcharge` | An intentional removal also blocks ingestion. A legacy version needs its retained bytes for rollback | TLC changes the schema or a consumer needs completeness guarantees for column values |
| Never publish a failed reconciliation | Gold repeats the validation inside its own query | Read the `batch_validation` view | [Gate tests](../tests/test_sdp.py), including an empty Silver | Validation runs three times per refresh, once for its own view and once in each Gold table | [Experiment 2](experiments.md#2-incremental-processing--planned) shows a cheaper gate that still blocks |
| Follow app trips and passenger coverage without changing `gold_trips` for its consumers | A second Gold table by pickup month and channel, behind the same gate | Add `payment_type` to `gold_trips` | The [acceptance job](../validation/check_acceptance.py) recounts it from the source files. [Gate tests](../tests/test_sdp.py) cover both tables | One more validation per refresh. Each table has its own flow, so one can be new while the other is old. The checks and the report require both | A consumer needs the channel of each trip |
| Detect a lost trip hidden by a duplicate | Compare Gold with the source files in the acceptance job | Compare on every refresh | Counts and sums miss it. The [row comparison](../validation/acceptance.py) finds it | A full read of source and Gold. 13 to 16 s locally for 16.2 million rows on each side | A defect reaches consumers between refresh and acceptance |
| Accept an approved correction without editing the checks | Fixed reference values decide only for the file versions they were computed on | Fail until someone updates the values | [Script test](../tests/test_scenarios.py) with a correction, then a swapped trip | After a correction, Spark reads both sides of the row comparison, and no independent total backs it until the values are recomputed | Corrections become frequent enough to generate the values by command |
| Do not report a stale Gold as current | In the checks and in the report, require a completed Gold flow and the approved versions. Name a changed source file without blocking | Trust the state of the latest update | [Guard tests](../tests/test_monitoring.py) with a selective refresh after a failure. [Both jobs](../tests/test_scenarios.py) refuse a rollback made only in the manifest, although the Gold rows are identical | Blocks a valid report after a dry run, or when an event is lost. A reader can overlook the notice | False blocks become frequent, or someone acts on a superseded figure despite the notice |
| Answer for the months the queries cover | The checks and the report refuse any window other than January to May 2023 | Read the dates from the configuration | With June added, the acceptance job passed while the SQL still covered five months. [Both jobs](../tests/test_scenarios.py) now refuse it | A new month needs changes in the SQL, the PySpark metrics and the reference values | The report needs a moving period |
| Keep a checkpoint for each staged version | One Auto Loader flow per version | One flow per folder | Restoring a version finds its existing flow | Flow count grows with files and corrections | See below |

## What changes with 500 files

Five files produce five flows, and every correction adds one permanently. With 500 files, each update would plan at least 500 streams to discover that almost all have nothing new. No limit has been measured here. [Experiment 3](experiments.md#3-auto-loader-scalability--planned) compares 5, 50 and 500 files against a single flow per schema.

Three other costs grow with the file count: the download on every replay, the footer read of every approved file while the pipeline graph is built, and the length of the approved-version filter in Silver.
