"""The time from request to pickup in TLC's high-volume files, in PySpark, for the study in analysis/uber_lyft.md.

No pipeline, job or table uses this module. It shares no column rule with the taxis, because these files have no
taximeter fare, no provider and no passenger count. validation/compare_uber_lyft.py compares it with DuckDB, where the
same rules are written again on purpose."""

from __future__ import annotations

from datetime import date, timedelta

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

SERVICES = {"HV0003": "Uber", "HV0005": "Lyft"}
SOON, LONG = 300, 600  # Seconds
UNKNOWN = "Unknown place"


def whole_seconds(clock: str) -> Column:
    """Cut a local clock to whole seconds since 1970. The time zone of the session plays no part."""
    return F.expr(f"timestampdiff(MICROSECOND, TIMESTAMP_NTZ'1970-01-01 00:00:00', {clock}) div 1000000")


def hours_of(clock: str) -> Column:
    """Name the block of hours. The borders at 6, 16 and 20 are the ones of the taxi fare."""
    hour, blocks = F.hour(clock), F.lit(None)
    for end, name in ((24, "20-24"), (20, "16-20"), (16, "10-16"), (10, "06-10"), (6, "00-06")):
        blocks = F.when(hour < end, name).otherwise(blocks)
    return blocks


def request_to_pickup(trips: DataFrame, zones: DataFrame, month: str) -> DataFrame:
    """Keep one row per record of this local pickup month, with its place, its hours and its interval.

    A record without a pickup time has no month. It stays, as missing. A negative interval stays negative."""
    first = date.fromisoformat(f"{month}-01")
    after = (first + timedelta(days=31)).replace(day=1)
    pickup = F.col("pickup_datetime")
    inside = (pickup >= F.lit(f"{first}").cast("timestamp_ntz")) & (pickup < F.lit(f"{after}").cast("timestamp_ntz"))
    places = F.broadcast(
        zones.select(
            F.col("LocationID").alias("zone_id"),
            F.when(F.col("Borough").isin("Unknown", "N/A"), UNKNOWN)
            .when(F.col("service_zone") == "Yellow Zone", "Central Manhattan")
            .otherwise("Everywhere else")
            .alias("area"),
        )
    )
    seconds, day, license = F.col("seconds"), F.dayofmonth(pickup), F.col("hvfhs_license_num")
    kind = F.when(seconds.isNull(), "missing").when(seconds < 0, "negative").when(seconds == 0, "zero").otherwise("positive")
    return (
        trips.where(pickup.isNull() | inside)
        .withColumn("zone_id", F.col("PULocationID"))
        .withColumn("seconds", whole_seconds("pickup_datetime") - whole_seconds("request_datetime"))
        .join(places, "zone_id", "left")
        .select(
            F.coalesce(*[F.when(license == code, name) for code, name in SERVICES.items()]).alias("service"),
            "zone_id",
            F.coalesce("area", F.lit(UNKNOWN)).alias("area"),
            F.when(F.weekday(pickup) < 5, "weekday").when(F.weekday(pickup) >= 5, "weekend").alias("day_type"),
            hours_of("pickup_datetime").alias("hours"),
            F.when(day <= 28, F.floor((day - 1) / 7) + 1).cast("int").alias("week"),
            "seconds",
            kind.alias("kind"),
        )
    )


def summarize(rows: DataFrame, *keys: str) -> DataFrame:
    """Count the records of each group by class. percentile interpolates as DuckDB's quantile_cont does."""
    kind, usable = F.col("kind"), F.col("seconds") >= 0
    interval = F.when(usable, F.col("seconds"))
    return rows.groupBy(*keys).agg(
        F.count("*").alias("records"),
        *[F.count_if(kind == name).alias(name) for name in ("missing", "negative", "zero", "positive")],
        F.count(interval).alias("usable"),
        F.percentile(interval, 0.5).alias("p50_seconds"),
        F.percentile(interval, 0.9).alias("p90_seconds"),
        F.count_if(interval > SOON).alias("over_5_min"),
        F.count_if(interval > LONG).alias("over_10_min"),
    )
