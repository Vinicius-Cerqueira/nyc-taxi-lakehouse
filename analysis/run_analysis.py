"""Report on the current Gold views, pinned to one completed SDP update."""

import argparse
import os
import sys
from datetime import UTC, date, datetime

MAY = (date(2023, 5, 1), date(2023, 6, 1))


def run_queries(spark, sql_path, gold: str, gold_monthly: str) -> dict:
    """Run every SQL block against the Gold tables or test views."""
    from report import load_queries

    results = {}
    for name, text in load_queries(sql_path).items():
        text = text.replace("{gold}", gold).replace("{gold_monthly}", gold_monthly)
        results[name] = [row.asDict() for row in spark.sql(text).collect()]
    return results


def cross_check(results, gold, cfg) -> dict[str, bool]:
    from answers import monthly_metrics, passengers_by_hour
    from pyspark.sql import functions as F
    from report import check_results

    from sdp.silver import pickup_between, pickup_window

    hourly = passengers_by_hour(gold, *MAY).collect()
    may = gold.where(pickup_between(*MAY)).agg(
        F.avg("passenger_count").alias("avg_zeros_as_zero"),
        (F.sum(F.nullif("passenger_count", F.lit(0))) / (MAY[1] - MAY[0]).days).alias(
            "recorded_passengers_per_day"
        ),
    )
    return check_results(
        results,
        monthly_api=monthly_metrics(gold, cfg),
        hourly_api={row["pickup_hour"]: row.asDict() for row in hourly},
        period_trips=gold.where(pickup_window(cfg)).count(),
        may_api=may.first().asDict(),
    )


def parse_args(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", required=True)
    parser.add_argument("--config", default="config/sdp.json")
    parser.add_argument("--run-id", default="")
    return parser.parse_args(argv)


def analyze(spark, cfg, sql_path, approved):
    """Require the approved versions, and the same completed update before and after reading Gold."""
    from sdp.monitoring import require_approved_versions, require_completed_update

    datasets = (cfg.validation, cfg.gold, cfg.gold_monthly)
    update = require_completed_update(spark, cfg.publications, datasets)
    require_approved_versions(spark, cfg.validation, approved)
    gold = spark.sql(f"SELECT * FROM {cfg.gold}")
    results = run_queries(spark, sql_path, cfg.gold, cfg.gold_monthly)
    checks = cross_check(results, gold, cfg)
    pickup_type = dict(gold.dtypes)["tpep_pickup_datetime"]
    require_completed_update(spark, cfg.publications, datasets, expected_id=update["id"])
    return results, checks, update, pickup_type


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


def coverage_notes(months: list[dict], limit: float) -> list[str]:
    """Warn about months where the occupancy average describes too few trips. The report still runs."""
    from report import percentage

    low = [
        f"{x['pickup_month']} ({percentage(x['eligible'], x['trips'])})"
        for x in months
        if x["eligible"] < limit * x["trips"]
    ]
    if not low:
        return []
    return [
        f"- **Low passenger coverage**: {', '.join(low)}. The configured limit is {limit:.0%}. "
        "The passenger averages describe only the trips with a usable count."
    ]


def main(argv=None) -> None:
    args = parse_args(argv)

    # Databricks passes the deployed project root to this script.
    sys.dont_write_bytecode = True
    sys.path.insert(0, os.path.join(args.root, "src"))
    sys.path.insert(0, os.path.join(args.root, "analysis"))
    from identity import print_code_identity

    identity = print_code_identity(args.root)
    from answers import require_period
    from pyspark.sql import SparkSession
    from report import render

    from sdp.config import approved_files, load_config, load_manifest
    from sdp.monitoring import pending_versions

    spark = SparkSession.builder.getOrCreate()
    cfg = load_config(os.path.join(args.root, args.config))
    require_period(cfg)
    manifest = load_manifest(cfg.manifest)
    approved = approved_files(cfg, manifest)
    sql_path = os.path.join(args.root, "analysis", "answers.sql")
    results, checks, update, pickup_type = analyze(spark, cfg, sql_path, approved)
    pending = pending_versions(spark, cfg.rejections, approved, update["started_at"])
    retained = [e.file_name for e in manifest if e.use_retained_copy and (e.file_name, e.sha256) in approved]
    md = [
        "# NYC Yellow Taxi trips, January to May 2023",
        "",
        f"- **Source**: `{cfg.gold}` and `{cfg.gold_monthly}` (SDP materialized views, "
        f"update {update['id']} visible before and after analysis).",
        f"- **Last refresh**: {utc(update['ended_at'])}.",
        *source_notes(pending, retained),
        *coverage_notes(results["q3_channels"], cfg.min_passenger_coverage),
        f"- **Code**: SHA-256 `{identity['sha256']}` ({identity['files']} files), Spark {spark.version}.",
        f"- **Run**: {args.run_id or 'no identifier'}, generated at {utc(datetime.now(UTC))}.",
        f"- **Time**: month and hour follow the local pickup time in `tpep_pickup_datetime` (`{pickup_type}`).",
        "- **Fleet**: all analyses cover Yellow taxis only.",
        "",
    ] + render(results, checks)

    print("----- begin answers.md -----")
    print("\n".join(md))
    print("----- end answers.md -----")
    if not all(checks.values()):
        raise SystemExit("SQL differs from the PySpark calculation. See the 'Internal cross-check' section.")


if __name__ == "__main__":
    main()
