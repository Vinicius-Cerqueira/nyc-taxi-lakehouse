"""Select the trips of the current file versions by local pickup time, preserving duplicate rows.

Silver raises no error. An incremental refresh can run a check on rows that the same query then leaves out, such
as those of a replaced file. The validation judges the result instead."""

from __future__ import annotations

from datetime import date
from functools import reduce

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from sdp.bronze import BRONZE_COLUMNS, LINEAGE_COLUMNS

VERSION = ["source_file", "sha256"]
SILVER_COLUMNS: dict[str, str] = {
    **BRONZE_COLUMNS,
    "passenger_count": "BIGINT",
    "RatecodeID": "BIGINT",
}
BIGINT_LIMIT = float(2**63)


def published(start: date) -> Column:
    """Select the pickups from the first published day on, in local time.

    There is no end date. It would change the definition of every view each month, and a changed definition is
    a full refresh. A few trips can therefore show up before the file of their month."""
    return F.col("tpep_pickup_datetime") >= F.lit(f"{start} 00:00:00").cast("timestamp_ntz")


# TLC stored these counts as decimals until January 2023.
COUNTS = [name for name, kind in SILVER_COLUMNS.items() if kind == "BIGINT" and BRONZE_COLUMNS[name] == "DOUBLE"]


def is_whole(name: str) -> Column:
    """Say whether a BIGINT can hold the value without losing anything. A missing value is fine."""
    value = F.col(name)
    return value.isNull() | (~F.isnan(value) & (F.abs(value) < BIGINT_LIMIT) & (value % 1 == 0))


def whole_counts() -> Column:
    return reduce(Column.__and__, map(is_whole, COUNTS))


def build_silver(bronze: DataFrame, replaced: DataFrame, start: date) -> DataFrame:
    """Keep the trips of every version that no later approval replaced.

    A count that is not a whole number becomes NULL here. The validation then blocks the file."""
    rows = bronze.where(published(start)).join(replaced.select(*VERSION), VERSION, "left_anti")
    columns = [
        (F.when(is_whole(name), F.col(name).cast(kind)) if name in COUNTS else F.col(name).cast(kind)).alias(name)
        for name, kind in SILVER_COLUMNS.items()
    ]
    return rows.select(*columns, *LINEAGE_COLUMNS)
