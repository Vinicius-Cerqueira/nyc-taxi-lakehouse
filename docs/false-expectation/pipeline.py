"""Ask one question in two ways: does every file have all its rows in `loaded` and in `copied`?

Both queries return the same rows in batch, and both views have the same checks."""

from pyspark import pipelines as dp
from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()

# With <=> a missing count is different from a number, so no check can be NULL.
CHECKS = {
    "every_row_is_loaded": "loaded_rows <=> expected_rows",
    "every_row_is_copied": "copied_rows <=> expected_rows",
}

WITH_JOINS = """
SELECT file, expected_rows, loaded_rows, copied_rows
FROM files
FULL JOIN (SELECT file, count(*) AS copied_rows FROM copied GROUP BY file) USING (file)
LEFT JOIN (SELECT file, count(*) AS loaded_rows FROM loaded GROUP BY file) USING (file)
"""

WITH_ONE_AGGREGATE = """
SELECT file, max(expected_rows) AS expected_rows,
       count_if(layer = 'loaded') AS loaded_rows, count_if(layer = 'copied') AS copied_rows
FROM (
    SELECT file, 'files' AS layer, expected_rows FROM files
    UNION ALL SELECT file, 'loaded', NULL FROM loaded
    UNION ALL SELECT file, 'copied', NULL FROM copied
)
GROUP BY file
"""


@dp.materialized_view(refresh_policy="incremental")
@dp.expect_all_or_fail(CHECKS)
def verdict_with_joins():
    return spark.sql(WITH_JOINS)


@dp.materialized_view(refresh_policy="incremental")
@dp.expect_all_or_fail(CHECKS)
def verdict_with_one_aggregate():
    return spark.sql(WITH_ONE_AGGREGATE)
