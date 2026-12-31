"""Check published tables against the reference data and persist a JSON report.

Read the latest completed update and the current views. The fixed reference values decide only
while the manifest approves the versions they were computed on. After a correction they are
listed as inconclusive, and the comparison of every row with the source files decides."""

import argparse
import json
import os
import sys
from datetime import date
from decimal import ROUND_HALF_UP, Decimal

sys.dont_write_bytecode = True

parser = argparse.ArgumentParser()
parser.add_argument("--root", required=True)
parser.add_argument("--config", default="config/sdp.json")
parser.add_argument("--output", default=None)
args = parser.parse_args()
for folder in ("src", "analysis", "validation"):
    sys.path.insert(0, os.path.join(args.root, folder))

from identity import print_code_identity  # noqa: E402

identity = print_code_identity(args.root)

import pyarrow.parquet as pq  # noqa: E402
from acceptance import (  # noqa: E402
    GOLD_CONTRACT,
    MONTHLY_CONTRACT,
    REFERENCE,
    REFERENCE_VERSIONS,
    AcceptanceReport,
    check_replay,
    count_outside_window,
    multiset_difference,
    source_monthly_trips,
    source_trips,
    staged_flows,
)
from answers import monthly_totals, passengers_by_hour, require_period  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from landing import version_path  # noqa: E402
from sdp.config import PublicationBlocked, approved_files, load_config, load_manifest  # noqa: E402
from sdp.monitoring import require_approved_versions, short_name, update_history  # noqa: E402
from sdp.silver import version_filter  # noqa: E402

spark = SparkSession.builder.getOrCreate()
FILE_MONTH = F.regexp_extract("source_file", r"(\d{4}-\d{2})", 1)
PICKUP_MONTH = F.date_format("tpep_pickup_datetime", "yyyy-MM")

cfg = load_config(os.path.join(args.root, args.config))
acceptance = AcceptanceReport(code_identity=identity, spark_version=spark.version)
check, detail = acceptance.check, acceptance.detail


def require(name: str, guard, *inputs):
    """Run a guard that also blocks the report. If it blocks, save its reasons and end the job.

    The checks after it would read the wrong rows, or stop with an error before the JSON is saved."""
    result, reasons = None, []
    try:
        result = guard(*inputs)
    except PublicationBlocked as error:
        reasons = error.reasons
    if not check(name, [], reasons):
        acceptance.finish(args.output)
    return result


def sdp_updates():
    """Collect update and flow status, output rows and expectations in chronological order."""
    states = update_history(spark, cfg.publications)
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
        for r in states
    }
    # get_json_object also runs in open-source Spark, so this script can be exercised locally.
    progress = "get_json_object(CAST(details AS STRING), '$.flow_progress"
    for r in spark.sql(f"""
            SELECT origin.update_id AS id, origin.flow_name AS flow_name,
                   {progress}.status') AS status,
                   CAST({progress}.metrics.num_output_rows') AS BIGINT) AS output_rows,
                   {progress}.data_quality.expectations') AS expectations
            FROM {cfg.publications} WHERE event_type = 'flow_progress' ORDER BY timestamp""").collect():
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


require("configured window = period of both answers", require_period, cfg)

# Pipeline updates
updates = sdp_updates()
detail("update_log", [dict(u, end=str(u["end"])) for u in updates])
if not updates:
    check("there is a visible SDP update", True, False)
    acceptance.finish(args.output)
latest = updates[-1]
if not check("latest SDP update completed", "COMPLETED", latest["state"]):
    # A failed update may leave the previous Gold visible. Save diagnostics and stop.
    acceptance.finish(args.output)
completed = [u for u in updates if u["state"] == "COMPLETED"]
publication = [short_name(name) for name in (cfg.silver, cfg.validation, cfg.gold, cfg.gold_monthly)]
failed_expectations = [e for e in latest["expectations"] if e.get("failed_records")]
check(
    "latest update: completed, with Silver, validation and both Gold tables completed and "
    "no failed expectation",
    {"state": "COMPLETED", **{f: "COMPLETED" for f in publication}, "failed_expectations": 0},
    {
        "state": latest["state"],
        **{f: latest["flows"].get(f) for f in publication},
        "failed_expectations": len(failed_expectations),
    },
)
silver = spark.table(cfg.silver)
gold = spark.table(cfg.gold)
monthly = spark.table(cfg.gold_monthly)
validation = spark.table(cfg.validation)
detail("batch_validation", [r.asDict() for r in validation.orderBy("source_file", "sha256").collect()])

# Approved file versions and row counts
approved = approved_files(cfg, load_manifest(cfg.manifest))
require("validated versions = approved versions", require_approved_versions, spark, cfg.validation, approved)
same_versions = dict(approved) == REFERENCE_VERSIONS
detail(
    "approved_versions_without_reference",
    [f"{name} {sha}" for name, sha in approved if REFERENCE_VERSIONS.get(name) != sha],
)


def check_reference(name: str, key: str, actual) -> None:
    acceptance.check_reference(name, REFERENCE[key], actual, same_versions)


bronze = spark.table(cfg.bronze)
approved_bronze = bronze.where(version_filter(approved))
by_batch = {
    (r["source_file"], r["sha256"]): r
    for r in bronze.groupBy("source_file", "sha256")
    .agg(F.count(F.lit(1)).alias("rows"), F.countDistinct("ingested_at").alias("loads"))
    .collect()
}
batch_rows, bronze_sum, parquet_sum = [], 0, 0
for filename, sha in approved:
    num_rows = pq.ParquetFile(version_path(cfg.landing, filename, sha)).metadata.num_rows
    file_batch = by_batch.get((filename, sha))
    bronze_rows = file_batch["rows"] if file_batch else 0
    batch_rows.append(
        {
            "file_name": filename,
            "bronze": bronze_rows,
            "parquet_num_rows": num_rows,
            "loads": file_batch["loads"] if file_batch else 0,
            "match": bronze_rows == num_rows,
        }
    )
    bronze_sum += bronze_rows
    parquet_sum += num_rows
detail("rows_per_file", batch_rows)
detail("batches_in_bronze", sorted(f"{a} {s}" for a, s in by_batch))
check_reference("rows in the five files (Bronze)", "file_rows", bronze_sum)
check_reference("rows in the five files (Parquet num_rows)", "file_rows", parquet_sum)
check(
    "Bronze = num_rows per file and one load per batch",
    True,
    all(row["match"] and row["loads"] == 1 for row in batch_rows),
)
check_reference("rows in the period (published Silver)", "period_rows", silver.count())
check_reference("rows in the period (published Gold)", "period_rows", gold.count())
check(
    "published Silver and Gold: no row outside the window or without a pickup time",
    {"silver": 0, "gold": 0},
    {"silver": count_outside_window(silver, cfg), "gold": count_outside_window(gold, cfg)},
)

# Every published row against the approved files. Equal counts and sums can hide a lost trip
# replaced by a copy of another one, so compare whole rows with their number of copies.
approved_paths = [version_path(cfg.landing, filename, sha) for filename, sha in approved]
rows = multiset_difference(source_trips(spark, approved_paths, cfg), gold)
detail("source_x_gold_rows", rows)
check(
    "Gold rows = approved Parquet rows in the window, including repeated rows",
    {"missing": 0, "unexpected": 0},
    {"missing": rows["missing"], "unexpected": rows["unexpected"]},
)
rows = multiset_difference(source_monthly_trips(spark, approved_paths, cfg), monthly)
detail("source_x_monthly_gold_rows", rows)
check(
    "monthly Gold rows = recount of the approved Parquets by pickup month and channel",
    {"missing": 0, "unexpected": 0},
    {"missing": rows["missing"], "unexpected": rows["unexpected"]},
)
flex_fare, unusable = monthly.agg(
    F.sum(F.when(F.col("channel") == "flex_fare", F.col("trips")).otherwise(0)),
    F.sum("trips_without_passenger_count"),
).first()
check_reference("Flex Fare trips in the period (monthly Gold)", "flex_fare_trips", flex_fare)
check_reference(
    "period trips without a usable passenger count (monthly Gold)", "trips_without_passenger_count", unusable
)

# File month versus pickup month
matrix = (
    approved_bronze.groupBy(FILE_MONTH.alias("file_month"), PICKUP_MONTH.alias("pickup_month"))
    .count()
    .orderBy("file_month", "pickup_month")
    .collect()
)
detail(
    "file_month_x_pickup_month (Bronze, approved versions, all rows)",
    [{"file_month": r["file_month"], "pickup_month": r["pickup_month"], "rows": r["count"]} for r in matrix],
)
cross_month = silver.where(FILE_MONTH != PICKUP_MONTH)
check_reference(
    "March pickups in the April file",
    "march_in_april_file",
    cross_month.where((FILE_MONTH == "2023-04") & (PICKUP_MONTH == "2023-03")).count(),
)
check_reference(
    "period pickups in another month's file",
    "period_in_other_month_file",
    cross_month.count(),
)

# Monthly totals. The May coverage below also needs at least one May trip.
totals = require("every month has trips and charges", monthly_totals, gold, cfg)
detail("monthly_totals", [{"pickup_month": m, "total_amount": str(v)} for m, v in totals.items()])
average = sum(totals.values(), Decimal(0)) / len(totals)
detail("unrounded_average", str(average))
check_reference(
    "average of the five monthly totals (US$, 2 decimal places)",
    "average_of_monthly_totals",
    average.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP),
)

# May passenger counts by pickup hour
hourly = [r.asDict() for r in passengers_by_hour(gold, date(2023, 5, 1), date(2023, 6, 1)).collect()]
detail("may_by_hour", hourly)
trips = sum(h["trips"] for h in hourly)
eligible_count = sum(h["eligible"] for h in hourly)
check_reference("May: trips", "may_trips", trips)
check_reference("May: trips eligible for the average", "may_eligible", eligible_count)
check_reference(
    "May: coverage (%)",
    "may_coverage_pct",
    (Decimal(eligible_count) * 100 / Decimal(trips)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP),
)
detail(
    "may_by_file",
    [
        {"file_month": r["file_month"], "rows": r["count"]}
        for r in silver.where(PICKUP_MONTH == "2023-05")
        .groupBy(FILE_MONTH.alias("file_month"))
        .count()
        .orderBy("file_month")
        .collect()
    ],
)

# Gold schema
types = dict(gold.dtypes)
detail("gold_types", types)
check("Gold contract (five columns and types)", GOLD_CONTRACT, types)
check("monthly Gold contract (five columns and types)", MONTHLY_CONTRACT, dict(monthly.dtypes))

# Replay
# The staged flows show which files were in landing, not which version was approved.
# Bronze history detects additional writes. The row comparison above covers Gold.
detail(
    "staged_flows",
    [{"id": u["id"], "start": u["start"], "bronze_flows": sorted(staged_flows(u) or ())} for u in completed],
)


def bronze_history():
    return [
        {
            "version": h["version"],
            "timestamp": h["timestamp"],
            "operation": h["operation"],
            "rows_written": int((h["operationMetrics"] or {}).get("numOutputRows") or 0),
        }
        for h in spark.sql(f"DESCRIBE HISTORY {cfg.bronze}").collect()
    ]


def bronze_rows_at(version):
    return spark.sql(f"SELECT count(*) FROM {cfg.bronze} VERSION AS OF {version}").first()[0]


check_replay(acceptance, completed, bronze_history, bronze_rows_at, bronze.count)

after = update_history(spark, cfg.publications, latest_only=True)
check("same SDP update throughout checks", latest["id"], after[0]["id"] if after else None)

# Save results before signaling failure.
acceptance.finish(args.output)
