# A false expectation failure on Databricks

[Overview](../../README.md) · [What it did to this project](../decisions.md#2-checks-that-ran-in-the-middle-of-a-change) · [Pipeline](pipeline.py) · [Steps](steps.py) · [Log](log.txt)

**`expect_all_or_fail` can reject correct data when a view with a left join is refreshed incrementally.** The tables never had the state that the error describes. Three tables with 21 rows show it in two minutes.

## What is expected

A materialized view gives [the same result as its query in batch](https://docs.databricks.com/aws/en/ldp/incremental-refresh). So its checks should judge the rows of that result.

## What happens

`files` says how many rows each file has. `loaded` has those rows, and `copied` is filled from `loaded`. Two views compare the counts, with the same two checks. One joins the summaries, and the other is one aggregate over a union. In batch, both queries return the same rows.

| Update | `verdict_with_joins` | `verdict_with_one_aggregate` |
| --- | --- | --- |
| 1. Two files | passed, `COMPLETE_RECOMPUTE` | passed, `COMPLETE_RECOMPUTE` |
| 2. One more file, in all three tables before the update | **failed**, `ROW_BASED` | passed, `GROUP_AGGREGATE` |
| 3. Full refresh of the failed view, same data | passed, `COMPLETE_RECOMPUTE` | not refreshed |

The record in the error of update 2:

```json
{"file":"march","expected_rows":4,"loaded_rows":null,"copied_rows":4}
```

Just before that update, the same query in batch returned 4, 4 and 4.

## Run it

You need the Databricks CLI with a default profile, serverless compute and a SQL warehouse. The catalog is `workspace`, as in Free Edition. To use another one, set `BUNDLE_VAR_catalog`.

```bash
cd docs/false-expectation
databricks bundle deploy
python steps.py
databricks bundle destroy
```

**Seen on January 2, 2027,** on serverless compute, channel `CURRENT`, runtime 19.x, build `dlt:19.18.4`. That day `PREVIEW` had the same build and failed too.

## Other queries on the same tables

From the [log](log.txt), with the same checks:

- One left join of `files` with one summary is enough to fail. One full join passed, and so did two inner joins.
- With `expect_all` or `expect_all_or_drop`, the failing query had no violation.
- A second update without new data failed on the same record.

## Two ways around it

- **One aggregate over the union,** as in the second view. [This project uses it](../../src/sdp/quality.py).
- **The checks on a second view** that only reads the one with the joins. It passed in an update where the joins with checks failed.

## What this does not show

- **Why.** A guess: the refresh computes the change of a left join in parts, and the check fails on a part that another one corrects.
- **How common it is.** Without `refresh_policy`, Databricks computed these tables in full and the checks passed. Larger tables were not tried.
