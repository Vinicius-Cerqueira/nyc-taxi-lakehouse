"""Report on the current Gold views, pinned to one completed SDP update."""

import argparse
import os
from datetime import UTC, datetime

from pyspark.sql import SparkSession

from analysis.report import (
    changed_gap_note,
    charge_note,
    check_results,
    coverage_note,
    gap_note,
    indicator_note,
    load_queries,
    render,
    twice_note,
)
from sdp.config import PublicationBlocked, add_options, approved_files, config_from, load_manifest
from sdp.gaps import load_indicators, load_known_gaps, split_by_version
from sdp.identity import print_code_identity
from sdp.monitoring import pending_versions, require_approved_versions, require_completed_update
from sdp.propose import unlisted_month


def run_queries(spark, sql_path, gold: str, gold_monthly: str, last_month: str) -> dict:
    """Run every SQL block against the Gold tables or test views."""
    names = {"{gold}": gold, "{gold_monthly}": gold_monthly, "{last_month}": last_month}
    results = {}
    for name, text in load_queries(sql_path).items():
        for placeholder, value in names.items():
            text = text.replace(placeholder, value)
        results[name] = [row.asDict() for row in spark.sql(text).collect()]
    return results


def parse_args(argv=None):
    parser = argparse.ArgumentParser()
    add_options(parser)
    parser.add_argument("--run-id", default="")
    return parser.parse_args(argv)


def analyze(spark, cfg, sql_path, approved):
    """Require the approved versions, and the same completed update before and after reading Gold."""
    datasets = (cfg.validation, cfg.gold, cfg.gold_monthly)
    update = require_completed_update(spark, cfg.publications, datasets)
    require_approved_versions(spark, cfg.validation, approved)
    results = run_queries(spark, sql_path, cfg.gold, cfg.gold_monthly, cfg.months()[-1])
    empty = sorted(set(cfg.months()) - {row["pickup_month"] for row in results["months"]})
    if empty:
        raise PublicationBlocked([f"month without trips in Gold: {month}" for month in empty])
    require_completed_update(spark, cfg.publications, datasets, expected_id=update["id"])
    return results, update


def utc(moment: datetime) -> str:
    """PySpark returns a timestamp in the local time zone of the process, without saying so."""
    return moment.astimezone(UTC).strftime("%Y-%m-%d %H:%M UTC")


def source_notes(pending, retained: list[str]) -> list[str]:
    """Tell the reader what the approved versions leave out."""
    return [
        f"- **Changed at the source**: staging rejected `{r['file_name']}` with SHA-256 `{r['sha256']}` on "
        f"{utc(r['detected_at'])}. The manifest does not approve it, so this report does not include it."
        for r in pending
    ] + [
        f"- **Retained copy**: the current manifest tells staging to reuse its copy of `{name}`, "
        "so a change at the source would go unnoticed."
        for name in retained
    ]


def main(argv=None) -> None:
    args = parse_args(argv)
    identity = print_code_identity(args.root)
    cfg = config_from(args)
    spark = SparkSession.builder.getOrCreate()
    manifest = load_manifest(cfg.manifest)
    approved = approved_files(cfg, manifest)
    sql_path = os.path.join(args.root, "analysis", "answers.sql")
    results, update = analyze(spark, cfg, sql_path, approved)
    checks = check_results(results)
    pending = pending_versions(spark, cfg.rejections, approved, update["started_at"])
    retained = [e.file_name for e in manifest if e.use_retained_copy and (e.file_name, e.sha256) in approved]
    months = cfg.months()
    new_month = unlisted_month(cfg.end, manifest)
    gaps, changed_gaps = split_by_version(load_known_gaps(cfg.known_gaps), approved)
    md = [
        f"# New York yellow taxis, {months[0]} to {months[-1]}",
        "",
        f"- **Source**: `{cfg.gold}` and `{cfg.gold_monthly}`, update {update['id']} visible before and after the "
        f"analysis. {len(approved)} approved files.",
        f"- **Last refresh**: {utc(update['ended_at'])}.",
        *([f"- **Not the reviewed manifest**: this run read `{args.manifest}`."] if args.manifest else []),
        *([f"- **New file**: TLC has published {new_month}, and the manifest does not list it."] if new_month else []),
        *source_notes(pending, retained),
        *gap_note(gaps, results["months"]),
        *changed_gap_note(changed_gaps),
        *indicator_note(results["months"], load_indicators(cfg.indicators), "yellow"),
        *coverage_note(results["months"], cfg.min_passenger_coverage),
        *charge_note(results["months"], cfg.max_charge_change),
        *twice_note(results["months"], cfg.max_recorded_twice),
        f"- **Code**: SHA-256 `{identity['sha256']}` ({identity['files']} files), Spark {spark.version}.",
        f"- **Run**: {args.run_id or 'no identifier'}, generated at {utc(datetime.now(UTC))}.",
        "",
    ] + render(results, checks, gaps)

    print("----- begin answers.md -----")
    print("\n".join(md))
    print("----- end answers.md -----")
    if failed := [name for name, ok in checks.items() if not ok]:
        raise SystemExit(f"The Gold tables do not agree: {failed}")
