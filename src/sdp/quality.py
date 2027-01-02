"""Reconcile every approved file version before Gold is released.

Compare Bronze with the Parquet row counts, then Silver with Bronze inside the published window. Every row that stays
out of Silver has a number: the ones from before the window, and the ones without a pickup time, which block the file."""

from __future__ import annotations

from datetime import date
from functools import reduce

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from sdp.services import YELLOW, Service
from sdp.silver import VERSION, published, whole_counts

SUM_TYPE = "DECIMAL(38,6)"

# Each rule is evaluated per (source_file, sha256).
# Expressions must return true or false, never NULL.
RULES = {
    "version_approved_in_manifest": "approved",
    "batch_in_bronze": "bronze_rows > 0",
    "one_load_per_batch": "loads = 1",
    "bronze_matches_parquet": "coalesce(bronze_rows = parquet_rows, false)",
    "bronze_silver_count": "bronze_window_rows = silver_rows",
    "bronze_silver_sum": "bronze_window_sum <=> silver_sum",
    "silver_in_window": "silver_window_rows = silver_rows",
    "whole_counts": "broken_counts = 0",
    # No window has a trip without a pickup time, and a sum skips a missing charge. So the rules above miss both.
    "pickup_known": "missing_pickups = 0",
    "charge_known": "missing_charges = 0",
}


def stack(*tables: DataFrame) -> DataFrame:
    """Put the tables one below the other, so that one aggregate can compare them.

    A join would do the same in a full refresh. An incremental one computes the change of a join in parts, and a
    check can then see the new file in one table and not yet in the other."""
    return reduce(lambda above, below: above.unionByName(below, allowMissingColumns=True), tables)


def validate_batches(
    bronze: DataFrame, silver: DataFrame, approvals: DataFrame, start: date, service: Service = YELLOW
) -> DataFrame:
    """Reconcile approved versions, Bronze loads, Parquet counts and Silver totals.

    Keep approved versions without rows visible, and also Silver rows without an approval."""

    def trips(table: DataFrame, layer: str) -> DataFrame:
        return table.select(
            *VERSION,
            F.lit(layer).alias("layer"),
            F.coalesce(published(start, service), F.lit(False)).alias("in_window"),
            F.col(service.pickup).isNull().alias("no_pickup"),
            F.col("total_amount").cast(SUM_TYPE).alias("amount"),
            whole_counts(service).alias("whole"),
            "ingested_at",
        )

    approved = approvals.select(*VERSION, F.lit("approvals").alias("layer"), "parquet_rows")
    in_bronze, in_silver = F.col("layer") == "bronze", F.col("layer") == "silver"
    in_window, no_pickup = F.col("in_window"), F.col("no_pickup")
    batches = (
        stack(approved, trips(bronze, "bronze"), trips(silver, "silver"))
        .groupBy(*VERSION)
        .agg(
            (F.count(F.when(F.col("layer") == "approvals", 1)) == 1).alias("approved"),
            F.max("parquet_rows").alias("parquet_rows"),
            F.count(F.when(in_bronze, 1)).alias("bronze_rows"),
            F.countDistinct(F.when(in_bronze, F.col("ingested_at"))).alias("loads"),
            F.count(F.when(in_bronze & in_window, 1)).alias("bronze_window_rows"),
            F.sum(F.when(in_bronze & in_window, F.col("amount"))).alias("bronze_window_sum"),
            F.count(F.when(in_bronze & ~in_window & ~no_pickup, 1)).alias("rows_before_window"),
            F.count(F.when(in_bronze & no_pickup, 1)).alias("missing_pickups"),
            F.count(F.when(in_bronze & F.col("amount").isNull(), 1)).alias("missing_charges"),
            F.count(F.when(in_bronze & in_window & ~F.col("whole"), 1)).alias("broken_counts"),
            F.count(F.when(in_silver, 1)).alias("silver_rows"),
            F.count(F.when(in_silver & in_window, 1)).alias("silver_window_rows"),
            F.sum(F.when(in_silver, F.col("amount"))).alias("silver_sum"),
        )
        .where("approved OR silver_rows > 0")  # A replaced version stays in Bronze and needs no verdict.
    )
    reasons = F.filter(
        F.array(*[F.when(~F.expr(rule), F.lit(name)) for name, rule in RULES.items()]),
        lambda m: m.isNotNull(),
    )
    # The rules also read silver_window_rows, broken_counts and missing_charges, which stay out of the persisted schema.
    return batches.select(
        "source_file",
        "sha256",
        "approved",
        "parquet_rows",
        "bronze_rows",
        "loads",
        "bronze_window_rows",
        "bronze_window_sum",
        "rows_before_window",
        "missing_pickups",
        "silver_rows",
        "silver_sum",
        reasons.alias("reasons"),
    ).withColumn("ok", F.size("reasons") == 0)


def publication_gate(silver: DataFrame, validation: DataFrame, approvals: DataFrame) -> DataFrame:
    """Return no rows. Fail unless this Silver is the one that passed the validation.

    A failed update can leave an earlier verdict in the validation view, so the verdict is not enough. Every
    approved version needs one, and its count and charges minus those of the rows read here must leave zero."""
    approved = approvals.select(*VERSION, F.lit(1).alias("approved"))
    passed = validation.where("ok").select(
        *VERSION,
        F.lit(1).alias("passed"),
        (-F.col("silver_rows")).alias("rows"),
        (-F.col("silver_sum")).alias("amount"),
    )
    read = silver.select(
        *VERSION, F.lit(1).cast("bigint").alias("rows"), F.col("total_amount").cast(SUM_TYPE).alias("amount")
    )
    expected = {"approved": 1, "passed": 1, "rows": 0, "amount": 0}
    state = (
        stack(approved, passed, read)
        .groupBy(*VERSION)
        .agg(*[(F.coalesce(F.sum(name), F.lit(0)) == value).alias(name) for name, value in expected.items()])
    )
    blocked = F.concat_ws(" ", F.lit("publication blocked:"), "source_file", "sha256", F.lit("has no valid verdict"))
    same = reduce(Column.__and__, map(F.col, expected))
    return state.where(F.when(same, F.lit(False)).otherwise(F.raise_error(blocked)))
