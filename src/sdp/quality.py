"""Reconcile every approved file version before Gold is released.

Compare Bronze with the Parquet row counts, then Silver with Bronze inside the pickup window."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from sdp.config import Config
from sdp.silver import pickup_window
from sdp.versions import ExpectedBatch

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

_EXPECTED_SCHEMA = T.StructType(
    [
        T.StructField("source_file", T.StringType()),
        T.StructField("sha256", T.StringType()),
        T.StructField("parquet_rows", T.LongType()),
    ]
)


def expected_batches_df(spark: SparkSession, batches: list[ExpectedBatch]) -> DataFrame:
    rows = [(batch.file_name, batch.sha256, batch.parquet_rows) for batch in batches]
    return spark.createDataFrame(rows, _EXPECTED_SCHEMA)


def validate_batches(bronze: DataFrame, silver: DataFrame, expected: DataFrame, cfg: Config) -> DataFrame:
    """Reconcile expected versions, Bronze loads, Parquet counts and Silver totals.

    Keep unexpected Silver rows and missing inputs visible by joining on file and hash."""
    in_window = pickup_window(cfg)
    key = ["source_file", "sha256"]
    bronze_stats = bronze.groupBy(*key).agg(
        F.count(F.lit(1)).alias("bronze_rows"),
        F.countDistinct("ingested_at").alias("loads"),
        F.sum(F.when(in_window, 1).otherwise(0)).cast("bigint").alias("bronze_window_rows"),
        F.sum(F.when(in_window, F.col("total_amount").cast(SUM_TYPE))).alias("bronze_window_sum"),
    )
    silver_stats = silver.groupBy(*key).agg(
        F.count(F.lit(1)).alias("silver_rows"),
        F.count(F.when(in_window, 1)).alias("silver_window_rows"),
        F.sum(F.col("total_amount").cast(SUM_TYPE)).alias("silver_sum"),
    )
    expected_rows = expected.withColumn("approved", F.col("sha256").isNotNull())
    # Missing approvals have a null hash and cannot match a loaded version.
    batches = (
        expected_rows.join(silver_stats, key, "full_outer")
        .join(bronze_stats, key, "left")
        .select(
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
            "silver_window_rows",
        )
    )
    reasons = F.filter(
        F.array(*[F.when(~F.expr(rule), F.lit(name)) for name, rule in RULES.items()]),
        lambda m: m.isNotNull(),
    )
    # Keep the helper column out of the persisted validation schema.
    return (
        batches.withColumn("reasons", reasons)
        .drop("silver_window_rows")
        .withColumn("ok", F.size("reasons") == 0)
    )


def publication_gate(validation: DataFrame) -> DataFrame:
    """Produce one row even for an empty input. Fail unless all expected batches pass."""
    detail = F.concat_ws(
        " ",
        F.col("source_file"),
        F.coalesce(F.col("sha256"), F.lit("(no approved version)")),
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
