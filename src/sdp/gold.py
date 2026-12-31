"""Define the two Gold tables and release their rows only after validation succeeds."""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from sdp.bronze import REQUIRED_COLUMNS
from sdp.quality import SUM_TYPE
from sdp.silver import SILVER_COLUMNS

GOLD_COLUMNS = {name: SILVER_COLUMNS[name] for name in REQUIRED_COLUMNS}
MONTHLY_COLUMNS = {
    "pickup_month": "STRING",
    "channel": "STRING",
    "trips": "BIGINT",
    "total_amount": SUM_TYPE,
    "trips_without_passenger_count": "BIGINT",
}


def release(rows: DataFrame, columns: dict[str, str], released: DataFrame) -> DataFrame:
    """Return the rows only after the in-query publication check succeeds.

    A join could be optimized away for an empty Silver. The union keeps validation in
    a separate branch that adds no rows when it succeeds."""
    gate = released.where(~F.col("released")).select(
        *[F.lit(None).cast(data_type).alias(name) for name, data_type in columns.items()]
    )
    return rows.select(*columns).unionByName(gate)


def build_gold(silver: DataFrame, released: DataFrame) -> DataFrame:
    """Project the five consumer columns, one row per trip."""
    return release(silver, GOLD_COLUMNS, released)


def build_monthly_trips(silver: DataFrame, released: DataFrame) -> DataFrame:
    """Count trips by pickup month and by how the passenger asked for them.

    payment_type 0 is Flex Fare, an upfront price requested in an app. A passenger count of zero is
    as unusable as a missing one, so both lower the coverage of the occupancy metric."""
    unusable = F.coalesce("passenger_count", F.lit(0)) == 0
    monthly = silver.groupBy(
        F.date_format("tpep_pickup_datetime", "yyyy-MM").alias("pickup_month"),
        F.when(F.col("payment_type") == 0, "flex_fare").otherwise("other").alias("channel"),
    ).agg(
        F.count(F.lit(1)).alias("trips"),
        F.sum(F.col("total_amount").cast(SUM_TYPE)).alias("total_amount"),
        F.count(F.when(unusable, 1)).alias("trips_without_passenger_count"),
    )
    return release(monthly, MONTHLY_COLUMNS, released)
