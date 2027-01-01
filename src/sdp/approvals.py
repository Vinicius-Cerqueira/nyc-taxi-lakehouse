"""Publish the approved file versions, and the ones they replaced, as Delta tables that the pipeline reads.

An earlier version passed the approvals to the pipeline as a list in memory. Databricks cannot compare such a
list with the previous update, so it recomputed the validation and Gold every time, even without new data.

Silver reads only the replaced versions. A new month adds no row to that table, so the refresh has nothing
to look up in the trips that are already there."""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import SparkSession

from sdp.config import Config
from sdp.landing import StagedFile, stored_versions

APPROVALS = {"source_file": "STRING", "sha256": "STRING", "parquet_rows": "BIGINT"}
REPLACED = {"source_file": "STRING", "sha256": "STRING"}


def ddl(columns: dict[str, str]) -> str:
    return ", ".join(f"{name} {data_type}" for name, data_type in columns.items())


def synchronize(spark: SparkSession, table: str, columns: dict[str, str], rows: set[tuple]) -> int:
    """Make the table hold these rows and return how many changed. Without a change, write nothing."""
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {table} ({ddl(columns)}) USING DELTA "
        "TBLPROPERTIES ('delta.enableRowTracking' = 'true')"
    )
    changed = rows ^ {tuple(row) for row in spark.table(table).collect()}
    if changed:
        spark.createDataFrame(sorted(rows), ddl(columns)).createOrReplaceTempView("wanted_versions")
        spark.sql(f"""
            MERGE INTO {table} AS present USING wanted_versions AS wanted
            ON present.source_file = wanted.source_file AND present.sha256 = wanted.sha256
            WHEN NOT MATCHED THEN INSERT *
            WHEN NOT MATCHED BY SOURCE THEN DELETE
        """)
    return len({row[0] for row in changed})


def publish_approvals(spark: SparkSession, cfg: Config, staged: list[StagedFile]) -> int:
    """Publish both tables and return the number of files whose approved version changed."""
    approved = {(file.file_name, file.sha256, file.file_rows) for file in staged}
    replaced = stored_versions(Path(cfg.landing), cfg.service) - {row[:2] for row in approved}
    synchronize(spark, cfg.replaced, REPLACED, replaced)
    return synchronize(spark, cfg.approvals, APPROVALS, approved)
