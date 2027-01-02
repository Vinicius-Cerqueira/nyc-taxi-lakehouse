"""Compare both taxi services by month, and publish the table only when DuckDB counts the same records in the files.

The rows that were checked are the rows that are written, in one commit of one table. When a check fails, nothing is
written, so a reader keeps the last comparison that passed. The yellow tables are only read."""

from __future__ import annotations

import argparse
import contextlib
import time

from pyspark.sql import SparkSession

from analysis.report import signed
from sdp.config import Config, add_options, config_from
from sdp.gaps import compare_with_indicator, load_indicators
from sdp.identity import print_code_identity
from sdp.landing import version_path
from sdp.service_months import common_window, count_by_file, publish, roll_up, usable_versions
from validation.acceptance import AcceptanceReport, ChecksStopped
from validation.recount import differences, recount
from validation.reference import versions_digest


def away_from_monthly_report(rows: list[dict], indicators: str, service: str) -> list[str]:
    """Name the months that left TLC's own trips per day. Somebody has to look, and nothing stops.

    The report of the yellow job does this for its months. No other task looks at the green ones."""
    trips = {row["pickup_month"]: row["records"] for row in rows if row["service"] == service}
    away, without, unjudged = compare_with_indicator(trips, load_indicators(indicators), service)
    return [
        *(f"{month}: {signed(here)}, and the three months before {signed(usual)}" for month, here, usual in away),
        *(f"{month}: TLC's number is not copied" for month in without),
        *(f"{month}: no three months before it to compare with" for month in unjudged),
    ] or ["none"]


def compare(spark: SparkSession, report: AcceptanceReport, configs: list[Config], table: str, started_at: int) -> None:
    configs = report.guard("the services have months in common", common_window, *configs)
    expected, found, digests = [], [], {}
    for cfg in configs:
        name = cfg.service.name
        versions = report.guard(f"{name}: every file of the common months is approved", usable_versions, cfg)
        validated = {tuple(row) for row in spark.table(cfg.validation).where("ok").select("source_file", "sha256").collect()}
        unseen = sorted(f"{file} {sha}" for file, sha in set(versions) - validated)
        report.require(f"{name}: every approved version passed its validation", [], unseen)
        found += [row.asDict() for row in count_by_file(spark.table(cfg.silver), cfg, versions).collect()]
        expected += recount([version_path(cfg.landing, *version) for version in versions], cfg.start)
        digests[name] = versions_digest(versions)
    report.result["details"]["records_by_file"] = found  # For the JSON. The log would be hundreds of lines longer.
    report.require("Spark and DuckDB count the same records in every file", [], differences(expected, found))
    rows = report.guard("every service has records in every month", roll_up, found, configs[0].months())
    for cfg in configs:
        name = cfg.service.name
        report.detail(f"{name}: months away from TLC's monthly report", away_from_monthly_report(rows, cfg.indicators, name))
    newest = publish(spark, table, rows, digests, started_at)
    report.require("this run is the newest publication", True, newest)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    add_options(parser)
    parser.add_argument("--green-config", default="config/green.json")
    parser.add_argument("--green-schema", help="catalog.schema of the green tables, instead of the one in the config")
    parser.add_argument("--started-at", type=int, help="start of the job run, in milliseconds. The default is now.")
    parser.add_argument("--output", default=None)
    args = parser.parse_args(argv)
    identity = print_code_identity(args.root)
    yellow = config_from(args)
    other = {"config": args.green_config, "schema": args.green_schema, "manifest": None}
    green = config_from(argparse.Namespace(**vars(args) | other))
    spark = SparkSession.builder.getOrCreate()
    report = AcceptanceReport(code_identity=identity, spark_version=spark.version)
    with contextlib.suppress(ChecksStopped):
        compare(spark, report, [yellow, green], green.service_months, args.started_at or int(time.time() * 1000))
    report.finish(args.output)
