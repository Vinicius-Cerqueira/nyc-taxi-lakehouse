"""Reconcile every approved file version before Gold is released.

Compare Bronze with the Parquet row counts, then Silver with Bronze inside the open months."""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from sdp.silver import VERSION, open_months, pickup_month

SUM_TYPE = "DECIMAL(38,6)"

# Each rule is evaluated per (source_file, sha256).
# Expressions must return true or false, never NULL.
RULES = {
    "version_approved_in_manifest": "coalesce(approved, false)",
    "batch_in_bronze": "coalesce(bronze_rows, 0) > 0",
    "one_load_per_batch": "coalesce(loads, 0) = 1",
    "bronze_matches_parquet": "coalesce(bronze_rows = parquet_rows, false)",
    "bronze_silver_count": "coalesce(bronze_window_rows, 0) = coalesce(silver_rows, 0)",
    "bronze_silver_sum": "bronze_window_sum <=> silver_sum",
    "silver_in_window": "coalesce(silver_window_rows, 0) = coalesce(silver_rows, 0)",
}


def validate_batches(bronze: DataFrame, silver: DataFrame, approvals: DataFrame) -> DataFrame:
    """Reconcile approved versions, Bronze loads, Parquet counts and Silver totals.

    Keep unexpected Silver rows and missing inputs visible by joining on file and hash."""
    months = open_months(approvals).withColumnRenamed("pickup_month", "open_month")
    in_window = F.col("open_month").isNotNull()
    # Read the month from the pickup again. A wrong month stored in Silver must not approve itself.
    bronze_rows = bronze.join(months, pickup_month() == F.col("open_month"), "left")
    silver_rows = silver.join(months, pickup_month() == F.col("open_month"), "left")
    bronze_stats = bronze_rows.groupBy(*VERSION).agg(
        F.count(F.lit(1)).alias("bronze_rows"),
        F.countDistinct("ingested_at").alias("loads"),
        F.sum(F.when(in_window, 1).otherwise(0)).cast("bigint").alias("bronze_window_rows"),
        F.sum(F.when(in_window, F.col("total_amount").cast(SUM_TYPE))).alias("bronze_window_sum"),
    )
    silver_stats = silver_rows.groupBy(*VERSION).agg(
        F.count(F.lit(1)).alias("silver_rows"),
        F.count(F.when(in_window, 1)).alias("silver_window_rows"),
        F.sum(F.col("total_amount").cast(SUM_TYPE)).alias("silver_sum"),
    )
    approved = approvals.select(*VERSION, "parquet_rows", F.lit(True).alias("approved"))
    batches = approved.join(silver_stats, VERSION, "full_outer").join(bronze_stats, VERSION, "left")
    reasons = F.filter(
        F.array(*[F.when(~F.expr(rule), F.lit(name)) for name, rule in RULES.items()]),
        lambda m: m.isNotNull(),
    )
    # The rules also read silver_window_rows, which stays out of the persisted schema.
    return batches.select(
        "source_file",
        "sha256",
        "approved",
        "parquet_rows",
        "bronze_rows",
        "loads",
        "bronze_window_rows",
        "bronze_window_sum",
        "silver_rows",
        "silver_sum",
        reasons.alias("reasons"),
    ).withColumn("ok", F.size("reasons") == 0)


def publication_gate(validation: DataFrame) -> DataFrame:
    """Produce one row even for an empty input. Fail unless all expected batches pass."""
    detail = F.concat_ws(
        " ",
        F.col("source_file"),
        F.col("sha256"),
        F.concat_ws(",", F.col("reasons")),
    )
    failures = F.collect_list(F.when(~F.col("ok"), detail))
    summary = validation.agg(
        F.count(F.lit(1)).alias("batches"),
        F.sum(F.when(F.col("ok"), 0).otherwise(1)).alias("failed_batches"),
        F.concat_ws("; ", F.sort_array(failures)).alias("detail"),
    )
    passed = F.coalesce((F.col("batches") > 0) & (F.col("failed_batches") == 0), F.lit(False))
    return summary.select(
        F.when(passed, F.lit(True))
        .otherwise(F.raise_error(F.concat(F.lit("publication blocked by validation: "), F.col("detail"))))
        .cast("boolean")
        .alias("released")
    )
