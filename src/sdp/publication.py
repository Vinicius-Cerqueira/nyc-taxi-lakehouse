"""Publish copies of both Gold tables behind one approval, so that a reader never sees rows that nobody checked.

Databricks replaces Gold before the last comparison with the source, and a materialized view has no earlier version to
go back to. So the job copies both tables after the comparison, with the number of the publication in every row. The
public views show the number of the last approval. Approving is one inserted row, which changes both views at once."""

from __future__ import annotations

from pyspark.sql import DataFrame, Row, SparkSession
from pyspark.sql import functions as F

from sdp.config import Config
from sdp.gaps import FARE_TYPES, KnownGap, days_with_gap
from sdp.gold import GOLD_COLUMNS, MONTHLY_COLUMNS

KEPT = 3  # Publications that a reader can still use and that somebody can approve again
LOG = "approved_at BIGINT, publication BIGINT, versions STRING, reason STRING"
GAP_MONTHS = "pickup_month STRING, fare_type STRING, days_with_gap BIGINT"


def prepare(spark: SparkSession, cfg: Config) -> None:
    """Create the tables and views once. Before the first approval the views are empty.

    The public months say on how many days the source lost trips. That is about the source and not about a publication,
    so an earlier publication shows what is known today."""
    for table, columns in ((cfg.published, GOLD_COLUMNS), (cfg.published_monthly, MONTHLY_COLUMNS)):
        ddl = ", ".join(f"{name} {kind}" for name, kind in columns.items())
        spark.sql(f"CREATE TABLE IF NOT EXISTS {table} (publication BIGINT, {ddl}) USING DELTA PARTITIONED BY (publication)")
    log = cfg.approved_publications
    spark.sql(f"CREATE TABLE IF NOT EXISTS {log} ({LOG}) USING DELTA TBLPROPERTIES ('delta.appendOnly' = 'true')")
    gaps = cfg.known_gap_months
    spark.sql(f"CREATE TABLE IF NOT EXISTS {gaps} ({GAP_MONTHS}) USING DELTA")
    trips = f"SELECT * FROM {cfg.published}"
    months = f"""
        SELECT months.*, coalesce(gaps.days_with_gap, 0) AS days_with_gap
        FROM {cfg.published_monthly} AS months
        LEFT JOIN {gaps} AS gaps ON gaps.pickup_month = months.pickup_month AND gaps.fare_type = months.fare_type"""
    current = f"publication = (SELECT max_by(publication, approved_at) FROM {log})"
    approved = f"publication IN (SELECT publication FROM {log})"
    for view, rows in ((cfg.public, trips), (cfg.public_monthly, months)):
        # The second one is for a reader who needs the same publication in several queries. Always filter it by one number.
        for name, which in ((view, current), (f"{view}_by_publication", approved)):
            spark.sql(f"CREATE VIEW IF NOT EXISTS {name} AS {rows} WHERE {which}")
            if view == cfg.public_monthly and "days_with_gap" not in spark.table(name).columns:
                # A view keeps the columns that it was created with. ALTER gives it this one and keeps its grants.
                spark.sql(f"ALTER VIEW {name} AS {rows} WHERE {which}")


def publish_gaps(spark: SparkSession, cfg: Config, gaps: list[KnownGap]) -> None:
    """Write how many days of each month the source lost, by type of fare. Without news, write nothing."""
    months = sorted({f"{day:%Y-%m}" for gap in gaps for day in gap.days()})
    counted = [(month, fare, days_with_gap(gaps, cfg.service.name, month, fare)) for month in months for fare in FARE_TYPES]
    rows = [row for row in counted if row[-1]]
    if sorted(tuple(row) for row in spark.table(cfg.known_gap_months).collect()) != rows:
        lost = spark.createDataFrame(rows, GAP_MONTHS).coalesce(1)
        lost.write.format("delta").mode("overwrite").saveAsTable(cfg.known_gap_months)


def copy(spark: SparkSession, cfg: Config, number: int) -> None:
    """Copy Gold as it is now under this number. A second attempt replaces the first one.

    An approved publication never changes. When somebody repairs its run, the number is the same and Gold may not be."""
    if approved_before(spark, cfg, number) is not None:
        return
    for gold, table in ((cfg.gold, cfg.published), (cfg.gold_monthly, cfg.published_monthly)):
        rows = spark.table(gold).select(F.lit(number).cast("bigint").alias("publication"), "*")
        replaced = rows.write.format("delta").mode("overwrite").option("replaceWhere", f"publication = {number}")
        replaced.saveAsTable(table)


def copies(spark: SparkSession, cfg: Config, number: int) -> list[DataFrame]:
    """Return the trips and the months of a publication, with the columns of Gold."""
    tables = (cfg.published, cfg.published_monthly)
    return [spark.table(table).where(f"publication = {number}").drop("publication") for table in tables]


def approve(spark: SparkSession, cfg: Config, number: int, approved_at: int, versions: str, reason: str) -> bool:
    """Make a publication public, and say whether this is now the last approval.

    approved_at is the start of the run. Delta skips an append whose number is not above the last one, so a slow old
    run cannot take the place of a newer one."""
    row = spark.createDataFrame([(approved_at, number, versions, reason)], LOG).coalesce(1)
    writer = row.write.format("delta").mode("append")
    writer.options(txnAppId="approved_publications", txnVersion=approved_at).saveAsTable(cfg.approved_publications)
    last = last_approval(spark, cfg)
    return (last["approved_at"], last["publication"]) == (approved_at, number)


def last_approval(spark: SparkSession, cfg: Config) -> Row | None:
    return spark.table(cfg.approved_publications).orderBy(F.desc("approved_at")).first()


def approved_before(spark: SparkSession, cfg: Config, number: int) -> str | None:
    """Return the digest of the file versions behind an approved publication."""
    found = spark.table(cfg.approved_publications).where(f"publication = {number}").select("versions").first()
    return found["versions"] if found else None


def forget(spark: SparkSession, cfg: Config, number: int) -> list[int]:
    """After an approval, delete the copies of all but the last publications, and return the numbers that stay.

    A higher number belongs to a run that is still working, so it stays too."""
    last = spark.table(cfg.approved_publications).groupBy("publication").agg(F.max("approved_at").alias("at"))
    kept = [row["publication"] for row in last.orderBy(F.desc("at")).limit(KEPT).collect()]
    others = f"publication < {number} AND publication NOT IN ({', '.join(map(str, kept))})"
    for table in (cfg.published, cfg.published_monthly):
        # On Databricks, a DELETE that finds nothing is a commit too.
        if not spark.table(table).where(others).isEmpty():
            spark.sql(f"DELETE FROM {table} WHERE {others}")
    return kept
