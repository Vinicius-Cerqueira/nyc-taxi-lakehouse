"""Check published tables against the reference data and persist a JSON report.

Read the latest completed update and the current views. The fixed reference values decide only
while the manifest approves the versions they were computed on. After a correction they are
listed as inconclusive, and the comparison of every row with the source files decides."""

import argparse
import contextlib
import json
import os
from dataclasses import dataclass
from datetime import date
from decimal import ROUND_HALF_UP, Decimal

import pyarrow.parquet as pq
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from analysis.answers import monthly_totals, passengers_by_hour, require_period
from sdp.config import Config, approved_files, load_config, load_manifest
from sdp.identity import print_code_identity
from sdp.landing import version_path
from sdp.monitoring import require_approved_versions, short_name, update_history
from sdp.silver import version_filter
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


def check_counts(report: AcceptanceReport, published: Published) -> None:
    """Follow the row counts from the Parquet footers to Gold."""
    loaded = {
        (r["source_file"], r["sha256"]): r
        for r in published.bronze.groupBy("source_file", "sha256")
        .agg(F.count(F.lit(1)).alias("rows"), F.countDistinct("ingested_at").alias("loads"))
        .collect()
    }
    files = []
    for (filename, sha), path in zip(published.approved, published.paths(), strict=True):
        num_rows = pq.ParquetFile(path).metadata.num_rows
        batch = loaded.get((filename, sha))
        bronze_rows = batch["rows"] if batch else 0
        files.append(
            {
                "file_name": filename,
                "bronze": bronze_rows,
                "parquet_num_rows": num_rows,
                "loads": batch["loads"] if batch else 0,
                "match": bronze_rows == num_rows,
            }
        )
    report.detail("rows_per_file", files)
    report.detail("batches_in_bronze", sorted(f"{a} {s}" for a, s in loaded))
    report.check_reference(
        "rows in the five files (Bronze)", "file_rows", sum(file["bronze"] for file in files)
    )
    report.check_reference(
        "rows in the five files (Parquet num_rows)",
        "file_rows",
        sum(file["parquet_num_rows"] for file in files),
    )
    report.check(
        "Bronze = num_rows per file and one load per batch",
        True,
        all(file["match"] and file["loads"] == 1 for file in files),
    )
    silver, gold = published.silver, published.gold
    report.check_reference("rows in the period (published Silver)", "period_rows", silver.count())
    report.check_reference("rows in the period (published Gold)", "period_rows", gold.count())
    outside = acceptance.count_outside_window
    report.check(
        "published Silver and Gold: no row outside the window or without a pickup time",
        {"silver": 0, "gold": 0},
        {"silver": outside(silver, published.cfg), "gold": outside(gold, published.cfg)},
    )


def check_rows(spark, report: AcceptanceReport, published: Published) -> None:
    """Compare every published row with the approved files.

    Equal counts and sums can hide a lost trip replaced by a copy of another one, so compare whole
    rows with their number of copies."""
    for name, criterion, expected, actual in (
        (
            "source_x_gold_rows",
            "Gold rows = approved Parquet rows in the window, including repeated rows",
            acceptance.source_trips(spark, published.paths(), published.cfg),
            published.gold,
        ),
        (
            "source_x_monthly_gold_rows",
            "monthly Gold rows = recount of the approved Parquets by pickup month and channel",
            acceptance.source_monthly_trips(spark, published.paths(), published.cfg),
            published.gold_monthly,
        ),
    ):
        rows = acceptance.multiset_difference(expected, actual)
        report.detail(name, rows)
        report.check(
            criterion,
            {"missing": 0, "unexpected": 0},
            {"missing": rows["missing"], "unexpected": rows["unexpected"]},
        )


def check_months(report: AcceptanceReport, published: Published) -> None:
    """Compare the month in each file name with the pickup month of its trips."""
    file_month = F.regexp_extract("source_file", r"(\d{4}-\d{2})", 1)
    pickup_month = F.date_format("tpep_pickup_datetime", "yyyy-MM")
    matrix = (
        published.bronze.where(version_filter(published.approved))
        .groupBy(file_month.alias("file_month"), pickup_month.alias("pickup_month"))
        .count()
        .orderBy("file_month", "pickup_month")
        .collect()
    )
    report.detail(
        "file_month_x_pickup_month (Bronze, approved versions, all rows)",
        [
            {"file_month": r["file_month"], "pickup_month": r["pickup_month"], "rows": r["count"]}
            for r in matrix
        ],
    )
    cross_month = published.silver.where(file_month != pickup_month)
    report.check_reference(
        "March pickups in the April file",
        "march_in_april_file",
        cross_month.where((file_month == "2023-04") & (pickup_month == "2023-03")).count(),
    )
    report.check_reference(
        "period pickups in another month's file", "period_in_other_month_file", cross_month.count()
    )
    may = published.silver.where(pickup_month == "2023-05").groupBy(file_month.alias("file_month"))
    report.detail(
        "may_by_file",
        [
            {"file_month": r["file_month"], "rows": r["count"]}
            for r in may.count().orderBy("file_month").collect()
        ],
    )


def check_answers(report: AcceptanceReport, published: Published) -> None:
    """Compare the published answers with the fixed references."""
    gold, monthly = published.gold, published.gold_monthly
    # The May coverage below also needs at least one May trip.
    totals = report.guard("every month has trips and charges", monthly_totals, gold, published.cfg)
    report.detail("monthly_totals", [{"pickup_month": m, "total_amount": str(v)} for m, v in totals.items()])
    average = sum(totals.values(), Decimal(0)) / len(totals)
    report.detail("unrounded_average", str(average))
    report.check_reference(
        "average of the five monthly totals (US$, 2 decimal places)",
        "average_of_monthly_totals",
        average.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP),
    )

    hourly = [r.asDict() for r in passengers_by_hour(gold, date(2023, 5, 1), date(2023, 6, 1)).collect()]
    report.detail("may_by_hour", hourly)
    trips = sum(h["trips"] for h in hourly)
    eligible = sum(h["eligible"] for h in hourly)
    report.check_reference("May: trips", "may_trips", trips)
    report.check_reference("May: trips eligible for the average", "may_eligible", eligible)
    report.check_reference(
        "May: coverage (%)",
        "may_coverage_pct",
        (Decimal(eligible) * 100 / Decimal(trips)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP),
    )

    flex_fare, unusable = monthly.agg(
        F.sum(F.when(F.col("channel") == "flex_fare", F.col("trips")).otherwise(0)),
        F.sum("trips_without_passenger_count"),
    ).first()
    report.check_reference("Flex Fare trips in the period (monthly Gold)", "flex_fare_trips", flex_fare)
    report.check_reference(
        "period trips without a usable passenger count (monthly Gold)",
        "trips_without_passenger_count",
        unusable,
    )


def check_contracts(report: AcceptanceReport, published: Published) -> None:
    types = dict(published.gold.dtypes)
    report.detail("gold_types", types)
    report.check("Gold contract (five columns and types)", GOLD_CONTRACT, types)
    report.check(
        "monthly Gold contract (five columns and types)",
        MONTHLY_CONTRACT,
        dict(published.gold_monthly.dtypes),
    )


def check_replay(spark, report: AcceptanceReport, published: Published, updates: list[dict]) -> None:
    """Look for extra Bronze writes. The staged flows show the files in landing, not the approved version."""
    bronze = published.cfg.bronze
    completed = [u for u in updates if u["state"] == "COMPLETED"]
    report.detail(
        "staged_flows",
        [
            {"id": u["id"], "start": u["start"], "bronze_flows": sorted(acceptance.staged_flows(u) or ())}
            for u in completed
        ],
    )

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

    def rows_at(version):
        return spark.sql(f"SELECT count(*) FROM {bronze} VERSION AS OF {version}").first()[0]

    acceptance.check_replay(report, completed, history, rows_at, published.bronze.count)


def run_checks(spark, report: AcceptanceReport, cfg: Config) -> None:
    report.guard("configured window = period of both answers", require_period, cfg)
    updates = sdp_updates(spark, cfg.publications)
    latest = check_latest_update(report, cfg, updates)
    rows = spark.table(cfg.validation).orderBy("source_file", "sha256").collect()
    report.detail("batch_validation", [r.asDict() for r in rows])

    approved = approved_files(cfg, load_manifest(cfg.manifest))
    report.guard(
        "validated versions = approved versions", require_approved_versions, spark, cfg.validation, approved
    )
    references = reference.REFERENCE_VERSIONS
    report.same_versions = dict(approved) == references
    report.detail(
        "approved_versions_without_reference",
        [f"{name} {sha}" for name, sha in approved if references.get(name) != sha],
    )
    tables = (spark.table(name) for name in (cfg.bronze, cfg.silver, cfg.gold, cfg.gold_monthly))
    published = Published(cfg, approved, *tables)
    check_counts(report, published)
    check_rows(spark, report, published)
    check_months(report, published)
    check_answers(report, published)
    check_contracts(report, published)
    check_replay(spark, report, published, updates)

    after = update_history(spark, cfg.publications, latest_only=True)
    report.check("same SDP update throughout checks", latest["id"], after[0]["id"] if after else None)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", required=True)
    parser.add_argument("--config", default="config/sdp.json")
    parser.add_argument("--schema", help="catalog.schema of the target, instead of the one in the config")
    parser.add_argument("--output", default=None)
    args = parser.parse_args(argv)
    identity = print_code_identity(args.root)
    cfg = load_config(os.path.join(args.root, args.config), schema=args.schema)
    spark = SparkSession.builder.getOrCreate()
    report = AcceptanceReport(code_identity=identity, spark_version=spark.version)
    with contextlib.suppress(ChecksStopped):
        run_checks(spark, report, cfg)
    report.finish(args.output)
