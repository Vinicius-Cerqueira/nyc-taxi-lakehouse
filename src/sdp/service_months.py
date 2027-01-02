"""Count the trip records of both taxi services in the same way, one row per service and pickup month.

Only the fields that both dictionaries define alike are counted. A missing value, a zero, a code that no dictionary
lists and a file without the field are four different things, so each of them has its own count. The rides
are an estimate with a page of their own, analysis/ride_key.md, and are not in this table."""

from __future__ import annotations

import json
from collections import Counter
from collections.abc import Sequence
from dataclasses import replace

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from sdp.config import Config, PublicationBlocked, approved_files, load_manifest
from sdp.contracts import delivery_month
from sdp.gaps import KnownGap, days_with_gap
from sdp.services import SERVICES, Service

MEASURES = (
    "records",
    "passenger_count_above_zero",
    "passenger_count_zero",
    "passenger_count_invalid",
    "passenger_count_missing",
    "payment_type_flex_fare",
    "payment_type_other_fare",
    "payment_type_unknown",
    "payment_type_missing",
    "request_source_delivered",
    "request_source_known",
)
SERVICE_MONTHS = {
    "service": "STRING",
    "pickup_month": "STRING",
    **dict.fromkeys(MEASURES, "BIGINT"),
    "from_other_files": "BIGINT",
    "can_still_change": "BOOLEAN",
    "days_with_gap": "BIGINT",
}
# A reader can go back to any publication of the last year. The table is tiny.
RETENTION = {"delta.deletedFileRetentionDuration": "interval 365 days", "delta.logRetentionDuration": "interval 365 days"}


# What can be compared


def common_window(*configs: Config) -> list[Config]:
    """Reduce the settings of every service to the months that all of them have."""
    start, end = max(cfg.start for cfg in configs), min(cfg.end for cfg in configs)
    if start >= end:
        raise PublicationBlocked(["the services have no month in common"])
    return [replace(cfg, start=start, end=end) for cfg in configs]


def usable_versions(cfg: Config) -> list[tuple[str, str]]:
    """Return the approved version of every file that these months need. Without one of them, nothing is compared."""
    approved = dict(approved_files(cfg, load_manifest(cfg.manifest)))
    expected = cfg.expected_files()
    if missing := [f"{name}: no approved version" for name in expected if name not in approved]:
        raise PublicationBlocked(missing)
    return [(name, approved[name]) for name in expected]


# Counts by file, in Spark


def delivered(service: Service, field: str) -> Column:
    """Say whether the file of a record has this field. Silver has NULL in both cases."""
    month, has_field = F.regexp_extract("source_file", r"(\d{4}-\d{2})", 1), F.lit(False)
    for contract in service.contracts:
        has_field = F.when(month >= contract.first_month, F.lit(field in contract.columns)).otherwise(has_field)
    return has_field


def fingerprint(service: Service) -> Column:
    """Turn the values of a record into a number. validation/recount.py writes the same text from the file.

    The sum of these numbers changes when a trip is lost and another one takes its place, although the counts and
    the charges stay the same. Distances and charges count to the hundredth."""

    def text(name: str, kind: str = "bigint") -> Column:
        return F.coalesce(F.col(name).cast(kind).cast("string"), F.lit(""))

    values = F.concat_ws(
        "|",
        text("VendorID"),
        text(service.pickup, "timestamp_ntz"),
        text(service.dropoff, "timestamp_ntz"),
        text("PULocationID"),
        text("DOLocationID"),
        text("trip_distance", "decimal(18,2)"),
        text("passenger_count"),
        text("payment_type"),
        text("request_source", "string"),
        text("total_amount", "decimal(18,2)"),
    )
    return F.conv(F.substring(F.md5(values), 1, 15), 16, 10).cast("decimal(38,0)")


def count_by_file(silver: DataFrame, cfg: Config, versions: list[tuple[str, str]]) -> DataFrame:
    """Count the records of these file versions, one row per file and pickup month."""
    service, passengers, payment = cfg.service, F.col("passenger_count"), F.col("payment_type")
    classes = {
        "records": F.lit(True),
        "passenger_count_above_zero": passengers > 0,
        "passenger_count_zero": passengers == 0,
        "passenger_count_invalid": passengers < 0,
        "passenger_count_missing": passengers.isNull(),
        "payment_type_flex_fare": payment == 0,
        "payment_type_other_fare": payment.between(1, 6),
        "payment_type_unknown": ~payment.between(0, 6),
        "payment_type_missing": payment.isNull(),
        "request_source_delivered": delivered(service, "request_source"),
        "request_source_known": F.col("request_source").isNotNull(),
    }
    version = F.concat_ws(" ", "source_file", "sha256")
    pickup_month = F.date_format(service.pickup, "yyyy-MM").alias("pickup_month")
    return (
        silver.where(version.isin([f"{name} {sha}" for name, sha in versions]))
        .where(F.col(service.pickup) >= F.lit(f"{cfg.start} 00:00:00").cast("timestamp_ntz"))
        .groupBy(F.lit(service.name).alias("service"), "source_file", pickup_month)
        .agg(
            *[F.count(F.when(condition, 1)).alias(name) for name, condition in classes.items()],
            F.sum(F.col("total_amount").cast("decimal(18,2)")).alias("charges"),
            F.sum(fingerprint(service)).alias("fingerprint"),
        )
    )


def stale_months(silver: DataFrame, volumes: list[dict], cfg: Config) -> list[str]:
    """Name the months whose days do not add up to the trips of Silver, with both numbers.

    The pipeline refreshes daily_volume and Silver in separate steps, so one of them can be older. All of Silver counts,
    because its tables can have a later file than the ones that are compared, and that file brings trips of these months."""
    pickup_month = F.date_format(cfg.service.pickup, "yyyy-MM").alias("pickup_month")
    trips = {row["pickup_month"]: row["count"] for row in silver.groupBy(pickup_month).count().collect()}
    days = Counter()
    for row in volumes:
        days[f"{row['pickup_day']:%Y-%m}"] += row["records"]
    return [
        f"{month}: {days[month]} in daily_volume and {trips.get(month, 0)} in Silver"
        for month in cfg.months()
        if days[month] != trips.get(month, 0)
    ]


# One row per service and pickup month


def roll_up(rows: list[dict], months: list[str], gaps: Sequence[KnownGap] = ()) -> list[dict]:
    """Add the files up. A month without records blocks, because its zero would look like a real count.

    A month can still change while a file that may bring some of its trips has not been delivered. A month with a declared
    gap is short in the files, so it says on how many days."""
    published, reasons = [], []
    for name, service in sorted(SERVICES.items()):
        for month in months:
            found = [row for row in rows if (row["service"], row["pickup_month"]) == (name, month)]
            if not found:
                reasons.append(f"{name}: no trip record with a pickup in {month}")
            others = (row["records"] for row in found if delivery_month(row["source_file"]) != month)
            published.append(
                {"service": name, "pickup_month": month}
                | {measure: sum(row[measure] for row in found) for measure in MEASURES}
                | {"from_other_files": sum(others), "can_still_change": month in months[-service.late_files :]}
                | {"days_with_gap": days_with_gap(gaps, name, month)}
            )
    if reasons:
        raise PublicationBlocked(reasons)
    return published


def publish(spark: SparkSession, table: str, rows: list[dict], versions: dict[str, str], started_at: int) -> bool:
    """Replace the published rows in one commit, and say whether this run is now the newest publication.

    A reader gets the earlier rows or these ones, and never a mix. started_at grows with every run. Delta skips a
    write whose number is not above the last one, so a slow old run cannot replace a newer result. Going back is a new
    run, after someone approved the earlier files again. The table can be older than one of these columns. The write then
    adds it, and the versions before stay as they were."""
    note = json.dumps({"started_at": started_at, "versions": versions})
    schema = ", ".join(f"{name} {kind}" for name, kind in SERVICE_MONTHS.items())
    (
        spark.createDataFrame([tuple(row[name] for name in SERVICE_MONTHS) for row in rows], schema)
        .coalesce(1)
        .write.format("delta")
        .mode("overwrite")
        .options(**RETENTION, mergeSchema="true", userMetadata=note, txnAppId="service_months", txnVersion=started_at)
        .saveAsTable(table)
    )
    publications = spark.sql(f"DESCRIBE HISTORY {table}").where("userMetadata IS NOT NULL")
    return publications.orderBy(F.desc("version")).first()["userMetadata"] == note
