"""Select approved trips by local pickup time, preserving duplicate rows.

Normalize integer fields without loss. Fractional values fail the query before the cast."""

from __future__ import annotations

from datetime import date
from functools import reduce

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from sdp.bronze import BRONZE_COLUMNS, LINEAGE_COLUMNS
from sdp.config import Config, PublicationBlocked
from sdp.guards import guard_filter

SILVER_COLUMNS: dict[str, str] = {
    **BRONZE_COLUMNS,
    "passenger_count": "BIGINT",
    "RatecodeID": "BIGINT",
}
BIGINT_LIMIT = float(2**63)


def pickup_between(start: date, end: date) -> Column:
    """Select local New York pickups in [start, end), independent of the Spark time zone."""
    lower = F.lit(f"{start.isoformat()} 00:00:00").cast("timestamp_ntz")
    upper = F.lit(f"{end.isoformat()} 00:00:00").cast("timestamp_ntz")
    pickup = F.col("tpep_pickup_datetime")
    return (pickup >= lower) & (pickup < upper)


def pickup_window(cfg: Config) -> Column:
    return pickup_between(cfg.start, cfg.end)


def version_filter(approved: list[tuple[str, str]]) -> Column:
    if not approved:
        raise PublicationBlocked(["no approved version to rebuild Silver"])
    return reduce(
        lambda a, b: a | b,
        [(F.col("source_file") == filename) & (F.col("sha256") == sha) for filename, sha in approved],
    )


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


def project_silver(df: DataFrame) -> DataFrame:
    columns = [F.col(name).cast(dtype).alias(name) for name, dtype in SILVER_COLUMNS.items()]
    return df.select(*columns, *LINEAGE_COLUMNS)


def build_silver(bronze: DataFrame, approved: list[tuple[str, str]], cfg: Config) -> DataFrame:
    """Select approved trips by pickup time and reject fractional values before casting."""
    source = bronze.where(version_filter(approved) & pickup_window(cfg))
    failures = []
    for name, invalid in integer_violations().items():
        message = F.concat(
            F.lit(f"{name}: non-integer value; casting to BIGINT would lose information: "),
            F.col(name).cast("string"),
            F.lit(" in "),
            F.col("source_file"),
        )
        failures.append((invalid, message))
    return project_silver(source.where(guard_filter(failures)))
