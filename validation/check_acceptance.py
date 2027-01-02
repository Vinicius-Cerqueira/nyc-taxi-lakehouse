"""Check published tables against the source files and save a JSON report.

Read the latest completed update and the current views. The comparison of every row with the approved files
decides. Fixed totals from DuckDB decide too, while the manifest approves the versions they were computed on.
After another approval they are listed as inconclusive."""

import argparse
import contextlib
import json
from dataclasses import dataclass

import pyarrow.parquet as pq
from pyspark.sql import DataFrame, Row, SparkSession
from pyspark.sql import functions as F

from sdp.config import Config, add_options, approved_files, config_from, load_manifest
from sdp.identity import print_code_identity
from sdp.landing import version_path
from sdp.monitoring import require_approved_versions, short_name, update_history
from validation import acceptance, reference
from validation.acceptance import AcceptanceReport, ChecksStopped
from validation.reference import GOLD_CONTRACT, MONTHLY_CONTRACT


@dataclass(frozen=True)
class Published:
    """The current tables and the approved file versions they should contain."""

    cfg: Config
    approved: list[tuple[str, str]]
    bronze: DataFrame
    silver: DataFrame
    gold: DataFrame
    gold_monthly: DataFrame

    def paths(self) -> list[str]:
        return [version_path(self.cfg.landing, filename, sha) for filename, sha in self.approved]

    def delivered(self, trips: DataFrame) -> DataFrame:
        """Leave out the few trips that came before the file of their month. The fixed totals do not have them."""
        return trips.where(f"tpep_pickup_datetime < TIMESTAMP_NTZ '{self.cfg.end} 00:00:00'")


def sdp_updates(spark, events: str) -> list[dict]:
    """Collect update and flow status, output rows and expectations in chronological order."""
    by_id = {
        r["id"]: {
            "id": r["id"],
            "start": str(r["started_at"]),
            "end": r["ended_at"],
            "state": r["update_state"],
            "error_events": r["error_events"],
            "first_error_flow": r["first_error_flow"],
            "flows": {},
            "output_rows": {},
            "expectations": [],
        }
        for r in update_history(spark, events)
    }
    # get_json_object also runs in open-source Spark, so these checks can be exercised locally.
    progress = "get_json_object(CAST(details AS STRING), '$.flow_progress"
    for r in spark.sql(f"""
            SELECT origin.update_id AS id, origin.flow_name AS flow_name,
                   {progress}.status') AS status,
                   CAST({progress}.metrics.num_output_rows') AS BIGINT) AS output_rows,
                   {progress}.data_quality.expectations') AS expectations
            FROM {events} WHERE event_type = 'flow_progress' ORDER BY timestamp""").collect():
        if r["id"] not in by_id:
            continue
        u, flow = by_id[r["id"]], short_name(r["flow_name"])
        if r["status"]:  # Metric-only events may lack a status.
            u["flows"][flow] = r["status"]
        # Keep None until a metric arrives. A missing metric is not a count of zero.
        if r["output_rows"] is None:
            u["output_rows"].setdefault(flow, None)
        else:
            u["output_rows"][flow] = (u["output_rows"].get(flow) or 0) + r["output_rows"]
        if r["expectations"]:
            u["expectations"] += [dict(e, flow=flow) for e in json.loads(r["expectations"])]
    return list(by_id.values())


def check_latest_update(report: AcceptanceReport, cfg: Config, updates: list[dict]) -> dict:
    """Require a completed update that refreshed every published table."""
    report.detail("update_log", [dict(u, end=str(u["end"])) for u in updates])
    if not updates:
        report.require("there is a visible SDP update", True, False)
    latest = updates[-1]
    # A failed update may leave the previous Gold visible. Save diagnostics and stop.
    report.require("latest SDP update completed", "COMPLETED", latest["state"])
    publication = [short_name(name) for name in (cfg.silver, cfg.validation, cfg.gold, cfg.gold_monthly)]
    failed_expectations = [e for e in latest["expectations"] if e.get("failed_records")]
    report.check(
        "latest update: completed, with Silver, validation and both Gold tables completed and "
        "no failed expectation",
        {"state": "COMPLETED", **{f: "COMPLETED" for f in publication}, "failed_expectations": 0},
        {
            "state": latest["state"],
            **{f: latest["flows"].get(f) for f in publication},
            "failed_expectations": len(failed_expectations),
        },
    )
    return latest


def bronze_versions(bronze: DataFrame) -> dict[tuple[str, str], int]:
    rows = bronze.groupBy("source_file", "sha256").count().collect()
    return {(row["source_file"], row["sha256"]): row["count"] for row in rows}


def check_counts(
    report: AcceptanceReport, published: Published, loaded: dict[tuple[str, str], int], verdicts: list[Row]
) -> None:
    """Follow the row counts from the Parquet footers to Gold. verdicts has the numbers of the validation."""
    footers = {
        version: pq.ParquetFile(path).metadata.num_rows
        for version, path in zip(published.approved, published.paths(), strict=True)
    }
    report.detail("rows_per_file", [f"{name}: {footers[name, sha]:,}" for name, sha in published.approved])
    different = [f"{name}: {loaded.get((name, sha), 0)}" for (name, sha), rows in footers.items()
                 if loaded.get((name, sha)) != rows]  # fmt: skip
    report.check("Bronze has the rows of every approved file", [], different)
    counted = {(row["source_file"], row["sha256"]): row["silver_rows"] + row["rows_before_window"] for row in verdicts}
    report.check(
        "every row of the approved files is published or is from before the first published day",
        [],
        [f"{version[0]}: {counted[version]} of {rows}" for version, rows in footers.items() if counted[version] != rows],
    )
    report.check_reference("rows in the approved files", "file_rows", sum(footers.values()))
    for layer, table in (("Silver", published.silver), ("Gold", published.gold)):
        trips = published.delivered(table).count()
        report.check_reference(f"trips in the delivered months ({layer})", "trips", trips)
    outside = acceptance.count_outside_window
    report.check(
        "published Silver and Gold: no row outside the window or without a pickup time",
        {"silver": 0, "gold": 0},
        {"silver": outside(published.silver, published.cfg), "gold": outside(published.gold, published.cfg)},
    )


def check_rows(spark, report: AcceptanceReport, published: Published) -> None:
    """Compare every published row with the approved files, repeated rows included."""
    source = acceptance.source_trips(spark, published.paths(), published.cfg)
    signatures = acceptance.month_signatures(source)
    trips = acceptance.compare_trips(source, published.gold, before=signatures)
    report.detail("source_x_gold_trips", trips)
    recount = acceptance.source_monthly_trips(spark, published.paths(), published.cfg)
    recount = spark.createDataFrame(recount.collect(), recount.schema)  # Some dozens of rows, and minutes of work
    monthly = acceptance.multiset_difference(recount, published.gold_monthly)
    # For the JSON. The publication of Gold checks its copies against these values of the files.
    report.result["details"] |= {"approved_versions": published.approved, **acceptance.source_details(signatures, recount)}
    report.detail("source_x_monthly_gold_rows", monthly)
    for criterion, rows in (
        ("Gold trips = trips of the approved files in the window, including repeated rows", trips),
        ("monthly Gold rows = recount of the approved files by pickup month and type of fare", monthly),
    ):
        observed = {"missing": rows["missing"], "unexpected": rows["unexpected"]}
        report.check(criterion, {"missing": 0, "unexpected": 0}, observed)


def check_totals(report: AcceptanceReport, published: Published) -> None:
    """Compare the published totals with the ones that DuckDB computed from the same files."""
    flex_fare = F.sum(F.when(F.col("fare_type") == "flex_fare", F.col("trips")).otherwise(0))
    columns = ("rides", "total_amount", "trips_with_passenger_count", "passengers")
    columns += ("trips_from_other_files", "trips_recorded_twice", "amount_recorded_twice")
    delivered = published.gold_monthly.where(F.col("pickup_month").isin(published.cfg.months()))
    totals = delivered.agg(flex_fare.alias("flex_fare"), *[F.sum(c).alias(c) for c in columns]).first()
    for name in ("flex_fare", *columns):
        report.check_reference(f"{name.replace('_', ' ')} (monthly Gold)", name, totals[name])
    found = {row["pickup_month"] for row in delivered.select("pickup_month").distinct().collect()}
    report.check("every delivered month has trips", [], sorted(set(published.cfg.months()) - found))


def check_lateness(report: AcceptanceReport, published: Published) -> None:
    """Show how far the month of the file is from the month of the pickup."""
    file_month = F.to_date(F.concat(F.regexp_extract("source_file", r"(\d{4}-\d{2})", 1), F.lit("-01")))
    later = F.months_between(file_month, F.trunc("tpep_pickup_datetime", "month")).cast("int")
    rows = published.silver.groupBy(later.alias("files_later")).count().orderBy("files_later").collect()
    report.detail("files_after_the_pickup_month", [f"{r['files_later']:+d}: {r['count']:,}" for r in rows])


def check_contracts(report: AcceptanceReport, published: Published) -> None:
    for name, contract, table in (
        ("Gold", GOLD_CONTRACT, published.gold),
        ("monthly Gold", MONTHLY_CONTRACT, published.gold_monthly),
    ):
        report.check(f"{name} contract ({len(contract)} columns and types)", contract, dict(table.dtypes))


def check_last_load(spark, report: AcceptanceReport, published: Published, updates: list[dict], loaded) -> None:
    """Look for extra Bronze writes in the latest update."""
    bronze = published.cfg.bronze

    def history():
        return [
            {
                "version": h["version"],
                "timestamp": h["timestamp"],
                "operation": h["operation"],
                "rows_written": int((h["operationMetrics"] or {}).get("numOutputRows") or 0),
            }
            for h in spark.sql(f"DESCRIBE HISTORY {bronze}").collect()
        ]

    def versions_at(version):
        return bronze_versions(spark.sql(f"SELECT source_file, sha256 FROM {bronze} VERSION AS OF {version}"))

    completed = [u for u in updates if u["state"] == "COMPLETED"]
    acceptance.check_last_load(report, completed, history, versions_at, loaded)


def run_checks(spark, report: AcceptanceReport, cfg: Config) -> None:
    updates = sdp_updates(spark, cfg.publications)
    latest = check_latest_update(report, cfg, updates)
    verdicts = spark.table(cfg.validation).orderBy("source_file", "sha256").collect()
    report.detail("batch_validation", [r.asDict() for r in verdicts])

    approved = approved_files(cfg, load_manifest(cfg.manifest))
    report.guard(
        "validated versions = approved versions", require_approved_versions, spark, cfg.validation, approved
    )
    report.same_versions = reference.versions_digest(approved) == reference.REFERENCE_VERSIONS
    tables = (spark.table(name) for name in (cfg.bronze, cfg.silver, cfg.gold, cfg.gold_monthly))
    published = Published(cfg, approved, *tables)
    loaded = bronze_versions(published.bronze)
    check_counts(report, published, loaded, verdicts)
    check_rows(spark, report, published)
    check_totals(report, published)
    check_lateness(report, published)
    check_contracts(report, published)
    check_last_load(spark, report, published, updates, loaded)

    after = update_history(spark, cfg.publications, latest_only=True)
    report.check("same SDP update throughout checks", latest["id"], after[0]["id"] if after else None)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser()
    add_options(parser)
    parser.add_argument("--output", default=None)
    args = parser.parse_args(argv)
    identity = print_code_identity(args.root)
    cfg = config_from(args)
    spark = SparkSession.builder.getOrCreate()
    report = AcceptanceReport(code_identity=identity, spark_version=spark.version)
    with contextlib.suppress(ChecksStopped):
        run_checks(spark, report, cfg)
    report.finish(args.output)
