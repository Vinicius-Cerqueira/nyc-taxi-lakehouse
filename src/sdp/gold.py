"""Define the two Gold tables and release their rows only when they are the ones that were validated."""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from sdp.quality import SUM_TYPE, stack
from sdp.silver import SILVER_COLUMNS

GOLD_COLUMNS = {
    name: SILVER_COLUMNS[name]
    for name in (
        "VendorID",
        "tpep_pickup_datetime",
        "tpep_dropoff_datetime",
        "PULocationID",
        "DOLocationID",
        "passenger_count",
        "trip_distance",
        "payment_type",
        "request_source",
        "total_amount",
    )
}
MONTHLY_COLUMNS = {
    "pickup_month": "STRING",
    "fare_type": "STRING",
    "trips": "BIGINT",
    "total_amount": SUM_TYPE,
    "trips_with_passenger_count": "BIGINT",
    "passengers": "BIGINT",
    "trips_from_other_files": "BIGINT",
    "trips_recorded_twice": "BIGINT",
}
# TLC publishes no trip ID. These fields agree to the second when a provider sends a ride twice in one file.
RIDE = [
    "source_file",
    "VendorID",
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "PULocationID",
    "DOLocationID",
    "trip_distance",
]


def release(rows: DataFrame, columns: dict[str, str], gate: DataFrame) -> DataFrame:
    """Return the rows only after the publication check of this same query succeeds.

    A join could be optimized away for an empty Silver. The union keeps the check in
    a separate branch that adds no rows when it succeeds."""
    nothing = gate.select(*[F.lit(None).cast(data_type).alias(name) for name, data_type in columns.items()])
    return rows.select(*columns).unionByName(nothing)


def build_gold(silver: DataFrame, gate: DataFrame) -> DataFrame:
    """Project the consumer columns, one row per trip."""
    return release(silver, GOLD_COLUMNS, gate)


def build_monthly_trips(silver: DataFrame, gate: DataFrame) -> DataFrame:
    """Count trips by pickup month and type of fare.

    payment_type 0 is Flex Fare, a price agreed before the trip. Most of those requests come from apps. A trip
    without a passenger count still counts as a trip. Only the occupancy columns leave it out, and a count of
    zero is as unusable as a missing one.

    Since July 2026 a provider sends some Flex Fare rides twice, the second time as an ordinary trip. Both stay.
    trips_recorded_twice counts the ordinary ones, so trips minus it is the number of rides."""
    flex_fare = F.coalesce(F.col("payment_type") == 0, F.lit(False))
    counted = F.col("passenger_count") > 0
    # The timestamp has no time zone, so the session cannot move a trip to another month.
    pickup_month = F.date_format("tpep_pickup_datetime", "yyyy-MM")
    delivered_late_or_early = ~F.col("source_file").contains(pickup_month)
    groups = ["pickup_month", "fare_type"]
    monthly = silver.groupBy(
        pickup_month.alias("pickup_month"), F.when(flex_fare, "flex_fare").otherwise("other").alias("fare_type")
    ).agg(
        F.count(F.lit(1)).alias("trips"),
        F.sum(F.col("total_amount").cast(SUM_TYPE)).alias("total_amount"),
        F.count(F.when(counted, 1)).alias("trips_with_passenger_count"),
        F.sum(F.when(counted, F.col("passenger_count")).otherwise(0)).alias("passengers"),
        F.count(F.when(delivered_late_or_early, 1)).alias("trips_from_other_files"),
    )
    rides = silver.groupBy(*RIDE).agg(
        F.count(F.when(flex_fare, 1)).alias("flex_fare"), F.count(F.when(~flex_fare, 1)).alias("others")
    )
    twice = rides.where("flex_fare > 0 AND others > 0").select(
        pickup_month.alias("pickup_month"), F.lit("other").alias("fare_type"), F.col("others").alias("trips_recorded_twice")
    )
    sums = [F.sum(name).alias(name) for name in MONTHLY_COLUMNS if name not in (*groups, "trips_recorded_twice")]
    in_both = F.coalesce(F.sum("trips_recorded_twice"), F.lit(0)).alias("trips_recorded_twice")
    return release(stack(monthly, twice).groupBy(*groups).agg(*sums, in_both), MONTHLY_COLUMNS, gate)
