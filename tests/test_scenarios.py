"""Run staged files through the pipeline transformations and check hand-calculated results.

File reads replace Auto Loader, so these scenarios do not cover checkpoints or managed
refreshes. Those need the end-to-end tests in test_sdp.py."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from functools import reduce

import pyarrow.parquet as pq
import pytest
from acceptance import compare_histograms, count_outside_window, pyarrow_histogram, spark_histogram
from answers import monthly_average, monthly_totals, passengers_by_hour
from conftest import trip
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from landing import stage_approved_files, version_path
from sdp.bronze import normalize_stream
from sdp.config import PublicationBlocked, load_manifest
from sdp.gold import build_gold
from sdp.quality import expected_batches_df, publication_gate, validate_batches
from sdp.silver import build_silver, version_filter
from sdp.versions import approved_versions, expected_batches, staged_versions

pytestmark = pytest.mark.spark
JAN, FEB, MAR, APR, MAY = (f"yellow_tripdata_2023-{m:02d}.parquet" for m in range(1, 6))


@dataclass(frozen=True)
class LocalRun:
    bronze: DataFrame
    silver: DataFrame
    validation: DataFrame
    gold: DataFrame


def run_locally(spark, cfg) -> LocalRun:
    """Stage the approved files, then build each layer as src/sdp/pipeline.py does."""
    stage_approved_files(spark, cfg)
    batches = expected_batches(cfg, load_manifest(cfg.manifest))
    frames = [
        normalize_stream(spark.read.parquet(version.path), version.file_name, version.sha256)
        for version in staged_versions(cfg)
    ]
    bronze = reduce(DataFrame.unionByName, frames)
    silver = build_silver(bronze, approved_versions(batches), cfg)
    validation = validate_batches(bronze, silver, expected_batches_df(spark, batches), cfg)
    return LocalRun(bronze, silver, validation, build_gold(silver, publication_gate(validation)))


def test_replay_keeps_identical_trips_and_stages_nothing_new(spark, test_env):
    cfg = test_env.config("2023-01-01", "2023-03-01")
    jan = test_env.source(
        "2023-01", [trip("2023-01-10 08:00:00", 10.0), trip("2023-01-10 08:00:00", 10.0)], style="january"
    )
    feb = test_env.source("2023-02", [trip("2023-02-10 09:00:00", 5.0)])
    test_env.write_manifest({"2023-01": jan, "2023-02": feb})

    first = run_locally(spark, cfg)
    versions = staged_versions(cfg)
    replay = run_locally(spark, cfg)

    assert staged_versions(cfg) == versions and len(versions) == 2
    for run in (first, replay):
        assert run.gold.count() == 3  # Preserve both identical rows.
        assert monthly_totals(run.gold, cfg) == {"2023-01": Decimal("20"), "2023-02": Decimal("5")}


def test_approved_correction_in_april_changes_march(spark, test_env):
    cfg = test_env.config("2023-03-01", "2023-05-01")
    mar = test_env.source("2023-03", [trip("2023-03-10 10:00:00", 30.0)])
    apr = test_env.source("2023-04", [trip("2023-04-10 10:00:00", 40.0), trip("2023-03-31 23:00:00", 10.0)])
    test_env.write_manifest({"2023-03": mar, "2023-04": apr})
    before = monthly_totals(run_locally(spark, cfg).gold, cfg)
    assert before == {"2023-03": Decimal("40"), "2023-04": Decimal("40")}

    test_env.source("2023-04", [trip("2023-04-10 10:00:00", 40.0), trip("2023-03-31 23:00:00", 12.0)])
    test_env.write_manifest({"2023-03": mar, "2023-04": apr})
    corrected = run_locally(spark, cfg)
    assert monthly_totals(corrected.gold, cfg) == {"2023-03": Decimal("42"), "2023-04": Decimal("40")}
    assert monthly_average(corrected.gold, cfg) == Decimal("41")

    # Bronze keeps both April versions. Silver reads only the approved one.
    april = F.col("source_file") == APR
    assert corrected.bronze.where(april).select("sha256").distinct().count() == 2
    assert corrected.silver.where(april).select("sha256").distinct().count() == 1


def test_restored_manifest_rebuilds_gold_after_an_incompatible_version(spark, test_env):
    cfg = test_env.config("2023-04-01", "2023-05-01")
    apr = test_env.source("2023-04", [trip("2023-04-10 10:00:00", 40.0)])
    test_env.write_manifest({"2023-04": apr})
    good_bytes = apr.read_bytes()
    assert monthly_totals(run_locally(spark, cfg).gold, cfg) == {"2023-04": Decimal("40")}

    pq.write_table(pq.read_table(apr).drop_columns(["VendorID"]), apr)
    test_env.write_manifest({"2023-04": apr})  # Approve the incompatible file by mistake.
    with pytest.raises(PublicationBlocked, match="missing required column: VendorID"):
        run_locally(spark, cfg)

    apr.write_bytes(good_bytes)
    test_env.write_manifest({"2023-04": apr})
    assert monthly_totals(run_locally(spark, cfg).gold, cfg) == {"2023-04": Decimal("40")}


def test_pickup_time_defines_the_month_and_the_window(spark, test_env):
    cfg = test_env.config("2023-01-01", "2023-06-01")
    sources = {
        "2023-01": test_env.source(
            "2023-01",
            [
                trip("2023-01-01 00:00:00", 1.0, airport_fee=1.25),  # Include the start.
                trip("2022-12-31 23:59:59", 100.0, airport_fee=1.25),  # Before the start
            ],
            style="january",
        ),
        "2023-02": test_env.source(
            "2023-02",
            [
                trip("2023-02-15 12:00:00", 3.0, airport_fee=2.5),
                trip("2023-01-31 23:50:00", 2.0, airport_fee=2.5),  # January pickup in another file
            ],
        ),
        "2023-03": test_env.source("2023-03", [trip("2023-03-15 12:00:00", 4.0, airport_fee=0.75)]),
        "2023-04": test_env.source("2023-04", [trip("2023-04-15 12:00:00", 5.0, airport_fee=1.75)]),
        "2023-05": test_env.source(
            "2023-05",
            [
                trip("2023-05-31 23:59:59", 6.0, airport_fee=3.5),  # Last included second
                trip("2023-06-01 00:00:00", 200.0, airport_fee=3.5),  # Exclusive end
            ],
        ),
    }
    test_env.write_manifest(sources)
    assert "airport_fee" in pq.read_schema(sources["2023-01"]).names
    assert "Airport_fee" in pq.read_schema(sources["2023-02"]).names

    run = run_locally(spark, cfg)
    assert monthly_totals(run.gold, cfg) == {
        "2023-01": Decimal("3"),
        "2023-02": Decimal("3"),
        "2023-03": Decimal("4"),
        "2023-04": Decimal("5"),
        "2023-05": Decimal("6"),
    }
    assert monthly_average(run.gold, cfg) == Decimal("4.2")
    assert run.gold.count() == 6
    assert count_outside_window(run.bronze, cfg) == 2
    assert count_outside_window(run.silver, cfg) == 0

    # Both source spellings map to the same column.
    fees = {(r[0], r[1]) for r in run.silver.select("source_file", "airport_fee").collect()}
    assert fees == {(JAN, 1.25), (FEB, 2.5), (MAR, 0.75), (APR, 1.75), (MAY, 3.5)}


def test_january_types_are_lossless(spark, test_env):
    cfg = test_env.config("2023-01-01", "2023-02-01")
    jan = test_env.source(
        "2023-01",
        [
            trip("2023-01-01 00:30:00", 10.0, passengers=1.0, vendor=1, ratecode=1.0),
            trip("2023-01-02 13:00:00", 11.0, passengers=0.0, vendor=2, ratecode=99.0),
            trip("2023-01-03 23:59:59", 12.0, passengers=None, vendor=1, ratecode=None),
            trip("2023-01-04 07:15:00", 13.0, passengers=7.0, vendor=2, ratecode=2.0),
        ],
        style="january",
    )
    test_env.write_manifest({"2023-01": jan})
    run = run_locally(spark, cfg)

    silver_types = dict(run.silver.dtypes)
    integers = ("VendorID", "passenger_count", "RatecodeID", "PULocationID", "DOLocationID", "payment_type")
    assert {silver_types[column] for column in integers} == {"bigint"}
    rows = run.silver.selectExpr(
        "CAST(tpep_pickup_datetime AS STRING) AS pickup", "passenger_count", "VendorID", "RatecodeID"
    ).orderBy("pickup")
    assert [tuple(r) for r in rows.collect()] == [
        ("2023-01-01 00:30:00", 1, 1, 1),
        ("2023-01-02 13:00:00", 0, 2, 99),
        ("2023-01-03 23:59:59", None, 1, None),
        ("2023-01-04 07:15:00", 7, 2, 2),
    ]


def test_session_time_zone_preserves_pickup_hours(spark, test_env):
    cfg = test_env.config("2023-03-01", "2023-04-01")
    mar = test_env.source(
        "2023-03",
        [
            trip("2023-03-01 00:00:00", 1.0),
            trip("2023-03-12 02:30:00", 2.0),  # Nonexistent wall clock time in New York
            trip("2023-03-31 23:59:59", 3.0),
        ],
    )
    test_env.write_manifest({"2023-03": mar})
    previous = spark.conf.get("spark.sql.session.timeZone")
    spark.conf.set("spark.sql.session.timeZone", "America/New_York")
    try:
        gold = run_locally(spark, cfg).gold
        assert monthly_totals(gold, cfg) == {"2023-03": Decimal("6")}
        hourly = passengers_by_hour(gold, date(2023, 3, 1), date(2023, 4, 1)).collect()
        assert [r["pickup_hour"] for r in hourly] == [0, 2, 23]
    finally:
        spark.conf.set("spark.sql.session.timeZone", previous)


def test_passenger_average_excludes_zero_and_missing_counts(spark, test_env):
    cfg = test_env.config("2023-05-01", "2023-06-01")
    may = test_env.source(
        "2023-05",
        [
            trip("2023-05-01 08:10:00", 1.0, passengers=2),
            trip("2023-05-01 08:40:00", 2.0, passengers=0),
            trip("2023-05-02 08:05:00", 3.0, passengers=None),
            trip("2023-05-03 08:30:00", 4.0, passengers=4),
            trip("2023-05-04 08:50:00", 0.0, passengers=8),  # Include counts above six.
        ],
    )
    test_env.write_manifest({"2023-05": may})
    gold = run_locally(spark, cfg).gold
    [hour] = passengers_by_hour(gold, date(2023, 5, 1), date(2023, 6, 1)).collect()
    assert hour.asDict() == {
        "pickup_hour": 8,
        "trips": 5,
        "nulls": 1,
        "zeros": 1,
        "eligible": 3,
        "avg_passengers": pytest.approx((2 + 4 + 8) / 3),
        "recorded_passengers_per_day": pytest.approx(14 / 31),
        "coverage": pytest.approx(0.6),
    }


def test_metric_rejects_a_month_without_trips_or_amounts(spark, test_env):
    cfg = test_env.config("2023-01-01", "2023-03-01")
    jan = test_env.source("2023-01", [trip("2023-01-10 08:00:00", 10.0)], style="january")
    feb = test_env.source("2023-02", [trip("2023-02-10 08:00:00", 50.0)])
    test_env.write_manifest({"2023-01": jan, "2023-02": feb})
    gold = run_locally(spark, cfg).gold
    in_february = F.month("tpep_pickup_datetime") == 2

    with pytest.raises(PublicationBlocked, match="month without data in the consumption layer: 2023-02"):
        monthly_average(gold.where(~in_february), cfg)
    without_amount = gold.withColumn("total_amount", F.when(~in_february, F.col("total_amount")))
    with pytest.raises(PublicationBlocked, match="month without any total_amount: 2023-02"):
        monthly_average(without_amount, cfg)


def test_acceptance_histogram_ignores_superseded_versions(spark, test_env):
    cfg = test_env.config("2023-01-01", "2023-02-01")
    for amount in (10.0, 12.0):  # The second pass approves a correction.
        jan = test_env.source("2023-01", [trip("2023-01-05 10:00:00", amount)], style="january")
        test_env.write_manifest({"2023-01": jan})
        run = run_locally(spark, cfg)
    approved = approved_versions(expected_batches(cfg, load_manifest(cfg.manifest)))

    reference = pyarrow_histogram(version_path(cfg.landing, *approved[0]))
    assert reference == {"2023-01-05 10": 1}
    assert spark_histogram(spark, run.bronze, "UTC")[JAN] == {"2023-01-05 10": 2}  # Both versions
    previous = spark.conf.get("spark.sql.session.timeZone")
    selected = run.bronze.where(version_filter(approved))
    by_zone = {zone: spark_histogram(spark, selected, zone) for zone in ("America/New_York", "UTC")}
    comparison = compare_histograms({JAN: reference}, by_zone)
    assert [(c["session_time_zone"], c["differing_buckets"]) for c in comparison] == [
        ("America/New_York", 0),
        ("UTC", 0),
    ]
    assert spark.conf.get("spark.sql.session.timeZone") == previous


def test_rejection_log_is_append_only(spark, test_env):
    cfg = test_env.config("2023-01-01", "2023-02-01")
    jan = test_env.source("2023-01", [trip("2023-01-05 10:00:00", 10.0)], style="january")
    test_env.write_manifest({}, pending={"2023-01": jan})
    with pytest.raises(PublicationBlocked, match="status 'pending'"):
        stage_approved_files(spark, cfg)

    properties = {r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES {cfg.rejections}").collect()}
    assert properties.get("delta.appendOnly") == "true"
    with pytest.raises(Exception, match="(?i)append"):
        spark.sql(f"DELETE FROM {cfg.rejections}").collect()
    assert spark.table(cfg.rejections).count() == 1
