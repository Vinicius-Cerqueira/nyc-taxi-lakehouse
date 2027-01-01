"""Select the trips of the current file versions by local pickup time, preserving duplicate rows.

Normalize integer fields without loss. Fractional values fail the query before the cast."""

from __future__ import annotations

from datetime import date

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from sdp.bronze import BRONZE_COLUMNS, LINEAGE_COLUMNS
from sdp.guards import guard_filter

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


def integer_violations() -> dict[str, Column]:
    """Flag fractional, NaN and out-of-range values before converting DOUBLE to BIGINT."""
    checks = {}
    for name, target in SILVER_COLUMNS.items():
        if target == "BIGINT" and BRONZE_COLUMNS[name] == "DOUBLE":
            value = F.col(name)
            checks[name] = value.isNotNull() & (
                F.isnan(value) | (F.abs(value) >= BIGINT_LIMIT) | ((value % 1) != 0)
            )
    return checks


def build_silver(bronze: DataFrame, replaced: DataFrame, start: date) -> DataFrame:
    """Keep the trips of every version that no later approval replaced, and reject fractional values."""
    rows = bronze.where(published(start)).join(replaced.select(*VERSION), VERSION, "left_anti")
    failures = []
    for name, invalid in integer_violations().items():
        message = F.concat(
            F.lit(f"{name}: non-integer value; casting to BIGINT would lose information: "),
            F.col(name).cast("string"),
            F.lit(" in "),
            F.col("source_file"),
        )
        failures.append((invalid, message))
    columns = [F.col(name).cast(data_type).alias(name) for name, data_type in SILVER_COLUMNS.items()]
    return rows.where(guard_filter(failures)).select(*columns, *LINEAGE_COLUMNS)
