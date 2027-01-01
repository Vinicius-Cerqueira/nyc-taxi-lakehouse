"""Publish the approved file versions as a Delta table that the pipeline reads.

An earlier version passed them to the pipeline as a list in memory. Databricks cannot compare such a list
with the previous update, so it recomputed the validation and Gold every time, even without new data."""

from __future__ import annotations

from pyspark.sql import SparkSession

from sdp.config import Config
from sdp.contracts import delivery_month
from sdp.landing import StagedFile

APPROVALS = {
    "source_file": "STRING",
    "sha256": "STRING",
    "parquet_rows": "BIGINT",
    # The month that this file opens. NULL for a file that only brings late trips to the first month.
    "opens_month": "STRING",
}
APPROVALS_DDL = ", ".join(f"{name} {data_type}" for name, data_type in APPROVALS.items())


def approval_rows(cfg: Config, staged: list[StagedFile]) -> list[tuple]:
    published = set(cfg.months())
    rows = []
    for file in staged:
        month = delivery_month(file.file_name)
        rows.append((file.file_name, file.sha256, file.file_rows, month if month in published else None))
    return rows


def publish_approvals(spark: SparkSession, cfg: Config, staged: list[StagedFile]) -> int:
    """Write only the versions that changed and return how many did.

    Without a write, every view that reads this table can skip its refresh."""
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {cfg.approvals} ({APPROVALS_DDL}) USING DELTA "
        "TBLPROPERTIES ('delta.enableRowTracking' = 'true')"
    )
    rows = set(approval_rows(cfg, staged))
    changed = rows ^ {tuple(row) for row in spark.table(cfg.approvals).collect()}
    if changed:
        spark.createDataFrame(sorted(rows), APPROVALS_DDL).createOrReplaceTempView("staged_versions")
        spark.sql(f"""
            MERGE INTO {cfg.approvals} AS approved USING staged_versions AS staged
            ON approved.source_file = staged.source_file
            WHEN MATCHED AND (approved.sha256 <> staged.sha256
                              OR NOT approved.opens_month <=> staged.opens_month) THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            WHEN NOT MATCHED BY SOURCE THEN DELETE
        """)
    return len({row[0] for row in changed})
