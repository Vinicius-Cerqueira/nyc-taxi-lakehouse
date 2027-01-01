"""Select the trips of approved file versions by local pickup month, preserving duplicate rows.

Normalize integer fields without loss. Fractional values fail the query before the cast."""

from __future__ import annotations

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


def pickup_month() -> Column:
    """Name the local month of the pickup. The timestamp has no time zone, so the session cannot move it."""
    return F.date_format("tpep_pickup_datetime", "yyyy-MM")


def open_months(approvals: DataFrame) -> DataFrame:
    """Return the months that an approved file has opened.

    The months come from the table and not from dates in the query. A date would change the definition of
    every view each month, and a changed definition is a full refresh."""
    return approvals.where("opens_month IS NOT NULL").select(F.col("opens_month").alias("pickup_month"))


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


def build_silver(bronze: DataFrame, approvals: DataFrame) -> DataFrame:
    """Keep the approved trips of the open months and reject fractional values before casting."""
    rows = (
        bronze.withColumn("pickup_month", pickup_month())
        .join(approvals.select(*VERSION), VERSION)
        .join(open_months(approvals), "pickup_month")
    )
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
    return rows.where(guard_filter(failures)).select(*columns, "pickup_month", *LINEAGE_COLUMNS)
