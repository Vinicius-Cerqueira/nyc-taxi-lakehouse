"""Define the two Gold tables and release their rows only when they are the ones that were validated."""

from __future__ import annotations

from pyspark.sql import Column, DataFrame, GroupedData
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
    "rides": "BIGINT",
    "total_amount": SUM_TYPE,
    "trips_with_passenger_count": "BIGINT",
    "passengers": "BIGINT",
    "trips_from_other_files": "BIGINT",
    "trips_recorded_twice": "BIGINT",
    "amount_recorded_twice": SUM_TYPE,
}
# TLC publishes no trip ID, so the rides are an estimate. Records of one file that agree in all of these fields count
# as one ride. With the file in the key, a correction cannot move the rides of another file. What the rule misses, and
# how little other rules would change, is in analysis/ride_key.md.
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
    """Count trip records and estimated rides by pickup month and type of fare.

    payment_type 0 is Flex Fare, a price agreed before the trip. Most of those requests come from apps. A trip
    without a passenger count still counts as a trip. Only the occupancy columns leave it out, and a count of
    zero is as unusable as a missing one.

    A ride can have several records. A negative charge reverses an earlier one. Any other record after the first
    is a probable duplicate. Since July 2026 one provider seems to send some Flex Fare rides again as ordinary trips."""
    flex_fare = F.coalesce(F.col("payment_type") == 0, F.lit(False))
    counted = F.col("passenger_count") > 0
    charge = F.col("total_amount").cast(SUM_TYPE)
    # The timestamp has no time zone, so the session cannot move a trip to another month.
    pickup_month = F.date_format("tpep_pickup_datetime", "yyyy-MM")
    groups = ["pickup_month", "fare_type"]

    def by_month(table: DataFrame, is_flex: Column) -> GroupedData:
        fare_type = F.when(is_flex, "flex_fare").otherwise("other")
        return table.groupBy(pickup_month.alias("pickup_month"), fare_type.alias("fare_type"))

    records = by_month(silver, flex_fare).agg(
        F.count(F.lit(1)).alias("trips"),
        F.sum(charge).alias("total_amount"),
        F.count(F.when(counted, 1)).alias("trips_with_passenger_count"),
        F.sum(F.when(counted, F.col("passenger_count")).otherwise(0)).alias("passengers"),
        F.count(F.when(~F.col("source_file").contains(pickup_month), 1)).alias("trips_from_other_files"),
    )
    # The first record is the Flex Fare one, if there is one, and then the one with the lowest charge.
    is_charge = ~F.coalesce(charge < 0, F.lit(False))
    by_ride = silver.groupBy(*RIDE).agg(
        F.max(flex_fare).alias("is_flex"),
        F.count(F.when(is_charge, 1)).alias("charges"),
        F.sum(F.when(is_charge, charge)).alias("charged"),
        F.coalesce(F.min(F.when(is_charge & flex_fare, charge)), F.min(F.when(is_charge, charge))).alias("first_charge"),
    )
    again = F.col("charges") > 1
    rides = by_month(by_ride, F.col("is_flex")).agg(
        F.count(F.lit(1)).alias("rides"),
        F.sum(F.when(again, F.col("charges") - 1)).alias("trips_recorded_twice"),
        F.sum(F.when(again, F.col("charged") - F.col("first_charge"))).alias("amount_recorded_twice"),
    )
    totals = []
    for name, kind in MONTHLY_COLUMNS.items():
        if name not in groups:
            total = F.sum(name).cast(kind)  # Only the charges can be all missing.
            totals.append((total if name == "total_amount" else F.coalesce(total, F.lit(0).cast(kind))).alias(name))
    return release(stack(records, rides).groupBy(*groups).agg(*totals), MONTHLY_COLUMNS, gate)
