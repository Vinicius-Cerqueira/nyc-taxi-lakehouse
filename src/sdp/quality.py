"""Reconcile every approved file version before Gold is released.

Compare Bronze with the Parquet row counts, then Silver with Bronze inside the published window."""

from __future__ import annotations

from datetime import date

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from sdp.silver import VERSION, published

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


def validate_batches(bronze: DataFrame, silver: DataFrame, approvals: DataFrame, start: date) -> DataFrame:
    """Reconcile approved versions, Bronze loads, Parquet counts and Silver totals.

    Keep unexpected Silver rows and missing inputs visible by joining on file and hash."""
    in_window = F.coalesce(published(start), F.lit(False))
    bronze_stats = bronze.groupBy(*VERSION).agg(
        F.count(F.lit(1)).alias("bronze_rows"),
        F.countDistinct("ingested_at").alias("loads"),
        F.sum(F.when(in_window, 1).otherwise(0)).cast("bigint").alias("bronze_window_rows"),
        F.sum(F.when(in_window, F.col("total_amount").cast(SUM_TYPE))).alias("bronze_window_sum"),
    )
    silver_stats = silver.groupBy(*VERSION).agg(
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


def publication_gate(silver: DataFrame, validation: DataFrame, approvals: DataFrame) -> DataFrame:
    """Return no rows. Fail unless this Silver is the one that passed the validation.

    A failed update can leave an earlier verdict in the validation view, so the verdict is not enough. Every
    approved version needs one, and its count and charges must be those of the rows that this query reads."""
    read = silver.groupBy(*VERSION).agg(
        F.count(F.lit(1)).alias("rows"), F.sum(F.col("total_amount").cast(SUM_TYPE)).alias("amount")
    )
    passed = validation.where("ok").select(*VERSION, "silver_rows", "silver_sum", F.lit(True).alias("passed"))
    versions = approvals.select(*VERSION, F.lit(True).alias("approved"))
    state = versions.join(read, VERSION, "full_outer").join(passed, VERSION, "left")
    same = (
        F.col("approved").isNotNull()
        & F.col("passed").isNotNull()
        & (F.coalesce("rows", F.lit(0)) == F.coalesce("silver_rows", F.lit(0)))
        & F.col("amount").eqNullSafe(F.col("silver_sum"))
    )
    blocked = F.concat_ws(" ", F.lit("publication blocked:"), "source_file", "sha256", F.lit("has no valid verdict"))
    return state.where(F.when(F.coalesce(same, F.lit(False)), F.lit(False)).otherwise(F.raise_error(blocked)))
