"""Run staged files through the pipeline transformations and check hand-calculated results.

File reads replace Auto Loader, so these scenarios do not cover checkpoints or managed
refreshes. Those need the end-to-end tests in test_sdp.py. The acceptance and report scripts
run unchanged on the same results, with a simulated event log."""

from __future__ import annotations

import hashlib
import html
import json
import math
import re
import shutil
import time
from dataclasses import dataclass, replace
from datetime import date
from decimal import Decimal
from functools import reduce
from pathlib import Path

import pyarrow.parquet as pq
import pytest
from conftest import trip
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from analysis import run_analysis
from analysis.answers import monthly_average, monthly_totals, passengers_by_hour
from sdp.bronze import normalize_stream
from sdp.config import PublicationBlocked, approved_files, load_manifest
from sdp.gold import build_gold, build_monthly_trips
from sdp.landing import stage_approved_files, version_path
from sdp.quality import expected_batches_df, publication_gate, validate_batches
from sdp.silver import build_silver
from sdp.versions import approved_versions, expected_batches, staged_versions
from validation import acceptance, check_acceptance, reference
from validation.acceptance import (
    count_outside_window,
    multiset_difference,
    source_monthly_trips,
    source_trips,
)

pytestmark = pytest.mark.spark
ROOT = Path(__file__).resolve().parents[1]
REFRESHED = 1_797_588_180  # 2026-12-18 10:03 UTC
JAN, FEB, MAR, APR, MAY = (f"yellow_tripdata_2023-{m:02d}.parquet" for m in range(1, 6))


@dataclass(frozen=True)
class LocalRun:
    bronze: DataFrame
    silver: DataFrame
    validation: DataFrame
    gold: DataFrame
    gold_monthly: DataFrame


def run_locally(spark, cfg) -> LocalRun:
    """Stage the approved files, then build and store each layer as a pipeline update does."""

    def store(layer: DataFrame) -> DataFrame:
        # Without this, every later query would compute all the layers below it again.
        return spark.createDataFrame(layer.collect(), layer.schema)

    stage_approved_files(spark, cfg)
    batches = expected_batches(cfg, load_manifest(cfg.manifest))
    frames = [
        normalize_stream(spark.read.parquet(version.path), version.file_name, version.sha256)
        for version in staged_versions(cfg)
    ]
    bronze = store(reduce(DataFrame.unionByName, frames))
    silver = store(build_silver(bronze, approved_versions(batches), cfg))
    validation = store(validate_batches(bronze, silver, expected_batches_df(spark, batches), cfg))
    released = publication_gate(validation)
    gold, gold_monthly = store(build_gold(silver, released)), store(build_monthly_trips(silver, released))
    return LocalRun(bronze, silver, validation, gold, gold_monthly)


def write_config(test_env, cfg) -> str:
    """Save the settings that the acceptance and report scripts read."""
    tables = ("bronze", "silver", "gold", "gold_monthly", "publications", "rejections")
    settings = {
        "manifest": cfg.manifest,
        "landing": cfg.landing,
        "tables": {table: getattr(cfg, table) for table in tables},
        "window": {"start": str(cfg.start), "end": str(cfg.end)},
    }
    path = test_env.base / "job.json"
    path.write_text(json.dumps(settings), encoding="utf-8")
    return str(path)


@pytest.fixture
def publish(spark, test_env, event_log):
    """Expose a local run to the job scripts as the result of one completed pipeline update."""
    layers = ("bronze", "silver", "gold", "gold_monthly")
    names = {layer: f"v{test_env.suffix}_{layer}" for layer in layers}
    views = {**names, "validation": "batch_validation"}  # The config derives this name from Silver.

    def create(cfg, run: LocalRun, refreshed: int = REFRESHED) -> str:
        for layer, view in views.items():
            getattr(run, layer).createOrReplaceTempView(view)
        flows = [("run", refreshed, "INFO", "flow_progress", None, v, "COMPLETED") for v in views.values()]
        log = event_log(*flows, ("run", refreshed, "INFO", "update_progress", "COMPLETED", None, None))
        return write_config(test_env, replace(cfg, **names, publications=log))

    yield create
    for view in views.values():
        spark.catalog.dropTempView(view)


@pytest.fixture
def accept(test_env):
    """Run the acceptance job and return its JSON, which must exist even when the job fails."""
    output = test_env.base / "acceptance.json"

    def run(config: str) -> dict:
        output.unlink(missing_ok=True)
        message = ""
        try:
            check_acceptance.main(["--root", str(ROOT), "--config", config, "--output", str(output)])
        except SystemExit as error:
            message = str(error)
        result = json.loads(output.read_text(encoding="utf-8"))
        assert message == (f"mismatched criteria: {result['mismatches']}" if result["mismatches"] else "")
        return result

    return run


@pytest.fixture
def report(capsys):
    """Run the report script and return what it printed."""

    def run(config: str) -> str:
        capsys.readouterr()
        run_analysis.main(["--root", str(ROOT), "--config", config])
        return capsys.readouterr().out

    return run


@pytest.fixture
def both_refuse(accept, report):
    """Check that both jobs stop for the same reasons and that the acceptance JSON keeps them."""

    def run(config: str) -> tuple[str, str]:
        result = accept(config)
        with pytest.raises(PublicationBlocked) as blocked:
            report(config)
        last = result["criteria"][-1]
        assert result["mismatches"] == [last["criterion"]]
        assert last["observed"] == str(blocked.value.reasons)
        return last["criterion"], last["observed"]

    return run


def show(step: str, run: LocalRun, cfg) -> None:
    """Print one step of the demonstration. Run pytest with -s to see it.

    docs/demo.svg shows this output, so a line that is not there fails the test. File hashes may differ."""
    totals = ", ".join(f"{month} US$ {total.normalize():f}" for month, total in monthly_totals(run.gold, cfg).items())
    trips = run.gold.count()
    lines = [step, f"  Gold    {totals} ({trips} trip{'s' if trips != 1 else ''})"]
    for layer, df in (("Silver", run.silver), ("Bronze", run.bronze)):
        files = df.select("source_file", "sha256").distinct().orderBy("source_file", "sha256").collect()
        lines.append(f"  {layer}  " + ", ".join(f"{name[-15:-8]}@{sha[:8]}" for name, sha in files))
    print("", *lines, sep="\n")

    def without_hashes(text: str) -> str:
        return re.sub(r"@[0-9a-f]{8}", "@", text)

    image = without_hashes(html.unescape((ROOT / "docs/demo.svg").read_text(encoding="utf-8")))
    assert [line for line in lines if f">{without_hashes(line).strip()}<" not in image] == []


def versions(df: DataFrame, file_name: str) -> set[str]:
    return {r[0] for r in df.where(F.col("source_file") == file_name).select("sha256").distinct().collect()}


def test_replay_keeps_identical_trips_and_stages_nothing_new(spark, test_env):
    cfg = test_env.config("2023-01-01", "2023-03-01")
    # Two rides that differ only in the drop-off zone, which Gold does not expose.
    ride = trip("2023-01-10 08:00:00", 10.0)
    jan = test_env.source("2023-01", [ride, ride | {"DOLocationID": 140}], style="january")
    feb = test_env.source("2023-02", [trip("2023-02-10 09:00:00", 5.0)])
    test_env.write_manifest({"2023-01": jan, "2023-02": feb})

    first = run_locally(spark, cfg)
    staged = staged_versions(cfg)
    replay = run_locally(spark, cfg)
    show("Replay of the same files", replay, cfg)

    assert staged_versions(cfg) == staged and len(staged) == 2
    assert multiset_difference(first.gold, replay.gold) == {"missing": 0, "unexpected": 0, "samples": []}
    assert replay.gold.count() == 3 and replay.gold.distinct().count() == 2  # DISTINCT would lose a ride.
    assert monthly_totals(replay.gold, cfg) == {"2023-01": Decimal("20"), "2023-02": Decimal("5")}


def test_approved_correction_in_april_changes_march(spark, test_env):
    """March = 30 + the 31 March 23:00 trip that TLC delivered in the April file. April = 40."""
    cfg = test_env.config("2023-03-01", "2023-05-01")
    mar = test_env.source("2023-03", [trip("2023-03-10 10:00:00", 30.0)])
    apr = test_env.source("2023-04", [trip("2023-04-10 10:00:00", 40.0), trip("2023-03-31 23:00:00", 10.0)])
    test_env.write_manifest({"2023-03": mar, "2023-04": apr})
    first_manifest = test_env.manifest.read_text(encoding="utf-8")
    before = run_locally(spark, cfg)
    show("1. Initial load", before, cfg)
    assert monthly_totals(before.gold, cfg) == {"2023-03": Decimal("40"), "2023-04": Decimal("40")}

    # Grouping by the month in the file name gives 30 and 50. The overall total is still 80.
    by_file = before.silver.groupBy("source_file").agg(F.sum("total_amount").alias("total")).collect()
    assert {r["source_file"]: r["total"] for r in by_file} == {MAR: 30.0, APR: 50.0}

    test_env.source("2023-04", [trip("2023-04-10 10:00:00", 40.0), trip("2023-03-31 23:00:00", 12.0)])
    test_env.write_manifest({"2023-03": mar, "2023-04": apr})
    corrected = run_locally(spark, cfg)
    show("2. Approved correction, US$ 10 to US$ 12", corrected, cfg)
    assert monthly_totals(corrected.gold, cfg) == {"2023-03": Decimal("42"), "2023-04": Decimal("40")}
    assert monthly_average(corrected.gold, cfg) == Decimal("41")

    # Bronze keeps both April versions. Silver reads only the approved one.
    [old], both, [new] = (versions(df, APR) for df in (before.silver, corrected.bronze, corrected.silver))
    assert old != new and both == {old, new}

    # Roll back while the source still serves the corrected file.
    test_env.restore_manifest(first_manifest, retained=("2023-04",))
    restored = run_locally(spark, cfg)
    show("3. Rollback to the retained version", restored, cfg)
    assert versions(restored.silver, APR) == {old} and versions(restored.bronze, APR) == both
    assert multiset_difference(before.gold, restored.gold) == {"missing": 0, "unexpected": 0, "samples": []}


def test_restored_manifest_rebuilds_gold_after_an_incompatible_version(spark, test_env):
    cfg = test_env.config("2023-04-01", "2023-05-01")
    apr = test_env.source("2023-04", [trip("2023-04-10 10:00:00", 40.0)])
    test_env.write_manifest({"2023-04": apr})
    first_manifest = test_env.manifest.read_text(encoding="utf-8")
    assert monthly_totals(run_locally(spark, cfg).gold, cfg) == {"2023-04": Decimal("40")}
    staged = staged_versions(cfg)

    pq.write_table(pq.read_table(apr).drop_columns(["VendorID"]), apr)
    test_env.write_manifest({"2023-04": apr})  # Approve the incompatible file by mistake.
    with pytest.raises(PublicationBlocked, match="missing required column: VendorID") as error:
        run_locally(spark, cfg)
    print(f"\nIncompatible version\n  {error.value.reasons[0]}")
    assert staged_versions(cfg) == staged  # The rejected file gets no pipeline flow.

    # The source still serves the incompatible file.
    test_env.restore_manifest(first_manifest, retained=("2023-04",))
    recovered = run_locally(spark, cfg)
    show("Recovery from the retained version", recovered, cfg)
    assert monthly_totals(recovered.gold, cfg) == {"2023-04": Decimal("40")}


def test_version_stored_without_a_column_still_loads_and_can_be_restored(spark, test_env):
    """Landing may hold a version from before staging required every column. It must stay usable."""
    cfg = test_env.config("2023-04-01", "2023-05-01")
    apr = test_env.source("2023-04", [trip("2023-04-10 10:00:00", 40.0)])
    complete = pq.read_table(apr)
    pq.write_table(complete.drop_columns(["congestion_surcharge"]), apr)
    test_env.write_manifest({"2023-04": apr})
    first_manifest = test_env.manifest.read_text(encoding="utf-8")
    [version] = approved_files(cfg, load_manifest(cfg.manifest))
    stored = Path(version_path(cfg.landing, *version))
    stored.parent.mkdir(parents=True)
    shutil.copy(apr, stored)

    def surcharge(run: LocalRun):
        [row] = run.silver.select("congestion_surcharge").collect()
        return row[0]

    assert surcharge(run_locally(spark, cfg)) is None
    pq.write_table(complete, apr)
    test_env.write_manifest({"2023-04": apr})
    assert surcharge(run_locally(spark, cfg)) == 2.5
    test_env.restore_manifest(first_manifest, retained=("2023-04",))
    assert surcharge(run_locally(spark, cfg)) is None


def test_leap_day_trip_in_the_march_file_counts_in_february(spark, test_env):
    """February = 5 + the 29 February 22:00 trip that TLC delivered in the March file. March = 20."""
    cfg = test_env.config("2024-02-01", "2024-04-01")
    feb = test_env.source("2024-02", [trip("2024-02-29 23:59:59", 5.0)])
    march = trip("2024-03-01 00:00:00", 20.0)
    mar = test_env.source("2024-03", [trip("2024-02-29 22:00:00", 10.0), march])
    test_env.write_manifest({"2024-02": feb, "2024-03": mar})
    gold = run_locally(spark, cfg).gold
    assert monthly_totals(gold, cfg) == {"2024-02": Decimal("15"), "2024-03": Decimal("20")}
    hourly = passengers_by_hour(gold, date(2024, 2, 1), date(2024, 3, 1)).collect()
    assert {r["pickup_hour"]: r["recorded_passengers_per_day"] for r in hourly} == {
        22: pytest.approx(1 / 29),
        23: pytest.approx(1 / 29),
    }

    test_env.source("2024-03", [trip("2024-02-29 22:00:00", 12.0), march])
    test_env.write_manifest({"2024-02": feb, "2024-03": mar})
    corrected = run_locally(spark, cfg).gold
    assert monthly_totals(corrected, cfg) == {"2024-02": Decimal("17"), "2024-03": Decimal("20")}

    # Without the March file, February would lose the late trip.
    test_env.write_manifest({"2024-02": feb})
    with pytest.raises(PublicationBlocked, match="2024-03.parquet: missing batch: not in the manifest"):
        run_locally(spark, cfg)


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


def test_source_comparison_finds_a_loss_hidden_by_a_duplicate(spark, test_env):
    """Counts and sums cannot see a $10 trip at 09:00 replaced by a copy of the $10 trip at 08:00."""
    cfg = test_env.config("2023-04-01", "2023-05-01")
    apr = test_env.source(
        "2023-04",
        [
            trip("2023-04-10 08:00:00", 10.0),
            trip("2023-04-10 09:00:00", 10.0),
            trip("2023-04-10 11:00:00", 7.0, passengers=None),
            trip("2023-04-10 11:00:00", 7.0, passengers=None),  # Legitimate repetition with nulls
            trip("2023-05-01 00:00:00", 99.0),  # Outside the window
        ],
    )
    test_env.write_manifest({"2023-04": apr})
    run = run_locally(spark, cfg)
    batches = expected_batches(cfg, load_manifest(cfg.manifest))
    source = source_trips(spark, [b.path for b in batches], cfg)
    assert run.gold.count() == 4
    assert multiset_difference(source, run.gold) == {"missing": 0, "unexpected": 0, "samples": []}

    pickup_hour = F.hour("tpep_pickup_datetime")
    eight = run.silver.where(pickup_hour == 8)
    damaged = run.silver.where(pickup_hour != 9).unionByName(eight)
    validation = validate_batches(run.bronze, damaged, expected_batches_df(spark, batches), cfg)
    gold = build_gold(damaged, publication_gate(validation))

    # All seven publication rules, the row count and the monthly total still agree.
    assert validation.where("ok").count() == len(batches) == 1
    assert gold.count() == run.gold.count()
    assert monthly_totals(gold, cfg) == monthly_totals(run.gold, cfg)
    # The hourly answer is wrong, and only the row comparison reports it.
    hours = {r["h"]: r["count"] for r in gold.groupBy(pickup_hour.alias("h")).count().collect()}
    assert hours == {8: 2, 11: 2}
    difference = multiset_difference(source, gold)
    assert (difference["missing"], difference["unexpected"]) == (1, 1)


def test_source_comparison_finds_a_truncated_passenger_count(spark, test_env):
    """Silver rejects 1.5 passengers. If that guard broke, the comparison must not truncate as well."""
    cfg = test_env.config("2023-01-01", "2023-02-01")
    jan = test_env.source("2023-01", [trip("2023-01-10 08:00:00", 10.0, passengers=1.5)], style="january")
    source = source_trips(spark, [str(jan)], cfg)
    truncated = source.withColumn("passenger_count", F.lit(1).cast("bigint"))
    difference = multiset_difference(source, truncated)
    assert (difference["missing"], difference["unexpected"]) == (1, 1)


def test_monthly_trips_match_a_recount_of_the_source_and_keep_repeated_trips(spark, test_env):
    cfg = test_env.config("2023-03-01", "2023-05-01")
    app = trip("2023-03-31 23:00:00", 12.5, passengers=None) | {"payment_type": 0}
    mar = test_env.source("2023-03", [trip("2023-03-10 10:00:00", 30.0), trip("2023-02-28 23:59:59", 9.0)])
    apr = test_env.source("2023-04", [app, app, trip("2023-04-10 10:00:00", 40.0, passengers=0)])
    test_env.write_manifest({"2023-03": mar, "2023-04": apr})
    monthly = run_locally(spark, cfg).gold_monthly
    assert sorted(tuple(row) for row in monthly.collect()) == [
        ("2023-03", "flex_fare", 2, Decimal("25"), 2),
        ("2023-03", "other", 1, Decimal("30"), 0),
        ("2023-04", "other", 1, Decimal("40"), 1),
    ]
    source = source_monthly_trips(spark, [str(mar), str(apr)], cfg)
    assert source.dtypes == monthly.dtypes
    assert multiset_difference(source, monthly) == {"missing": 0, "unexpected": 0, "samples": []}


def five_months(test_env) -> dict[str, Path]:
    """Write one US$ 40 trip per month, from January to May."""
    months = [f"2023-{month:02d}" for month in range(1, 6)]
    return {month: test_env.source(month, [trip(f"{month}-10 10:00:00", 40.0)]) for month in months}


def test_acceptance_passes_an_approved_change_and_finds_lost_trips(
    spark, test_env, publish, accept, report, monkeypatch
):
    """The job must not fail because totals moved after an approved correction."""
    cfg = test_env.config("2023-01-01", "2023-06-01")
    files = five_months(test_env)
    test_env.source("2023-03", [trip("2023-03-10 10:00:00", 30.0)])
    # Flex Fare arrives without a passenger count.
    april = trip("2023-04-10 10:00:00", 40.0, passengers=None) | {"payment_type": 0}
    test_env.source("2023-04", [april, trip("2023-03-31 23:00:00", 10.0)])
    may = [trip("2023-05-01 08:00:00", 20.0), trip("2023-05-01 09:00:00", 20.0, passengers=0)]
    test_env.source("2023-05", may)
    test_env.write_manifest(files)
    monkeypatch.setattr(
        reference, "REFERENCE_VERSIONS", dict(approved_files(cfg, load_manifest(cfg.manifest)))
    )
    by_hand = {
        "file_rows": 7,
        "period_rows": 7,
        "march_in_april_file": 1,
        "period_in_other_month_file": 1,
        "average_of_monthly_totals": Decimal("40.00"),
        "may_trips": 2,
        "may_eligible": 1,
        "may_coverage_pct": Decimal("50.00"),
        "flex_fare_trips": 1,
        "trips_without_passenger_count": 2,
    }
    monkeypatch.setattr(acceptance, "REFERENCE", by_hand)
    config = publish(cfg, run_locally(spark, cfg))
    result = accept(config)
    assert result["mismatches"] == []
    assert [item["criterion"] for item in result["inconclusive"]] == ["replay"]
    assert len(result["criteria"]) == 24  # docs/operations.md tells the operator to expect this number.
    text = report(config)
    assert "| 2023-04 | 1 | 1 | 100.00% | 40.00 | 0 | 0.00% |" in text
    assert "- **Low passenger coverage**: 2023-04 (0.00%), 2023-05 (50.00%). The configured limit is 90%." in text

    # The correction moves the March total and leaves May with trips but no usable passenger count.
    test_env.source("2023-04", [april, trip("2023-03-31 23:00:00", 12.0)])
    test_env.source("2023-05", [may[0] | {"passenger_count": None}, may[1]])
    test_env.write_manifest(files)
    corrected = run_locally(spark, cfg)
    result = accept(publish(cfg, corrected))
    reasons = {item["criterion"]: item["reason"] for item in result["inconclusive"]}
    assert result["mismatches"] == []
    assert "observed 40.40" in reasons["average of the five monthly totals (US$, 2 decimal places)"]
    assert "observed 0.00" in reasons["May: coverage (%)"]

    # Replace the 09:00 trip with a copy of the 08:00 trip. Counts and totals stay the same.
    same_rows = "Gold rows = approved Parquet rows in the window, including repeated rows"
    first_of_may = F.to_date("tpep_pickup_datetime") == date(2023, 5, 1)
    eight, nine = (first_of_may & (F.hour("tpep_pickup_datetime") == hour) for hour in (8, 9))
    swapped = corrected.gold.where(~nine).unionByName(corrected.gold.where(eight))
    assert accept(publish(cfg, replace(corrected, gold=swapped)))["mismatches"] == [same_rows]

    # Count the April app trip as an ordinary one. Every total stays the same.
    same_months = "monthly Gold rows = recount of the approved Parquets by pickup month and channel"
    relabeled = corrected.gold_monthly.withColumn("channel", F.lit("other"))
    result = accept(publish(cfg, replace(corrected, gold_monthly=relabeled)))
    assert result["mismatches"] == [same_months]

    # Without any May trip there is no coverage to compute.
    config = publish(cfg, replace(corrected, gold=corrected.gold.where(~first_of_may)))
    assert accept(config)["mismatches"] == [same_rows, "every month has trips and charges"]
    with pytest.raises(PublicationBlocked, match="month without data in the consumption layer: 2023-05"):
        report(config)


def test_both_jobs_require_the_approved_versions(spark, test_env, publish, accept, report, both_refuse):
    """Versions A and B of April give the same Gold rows. Only their hashes tell them apart."""
    cfg = test_env.config("2023-01-01", "2023-06-01")
    files = five_months(test_env)
    test_env.write_manifest(files)
    manifest_a = test_env.manifest.read_text(encoding="utf-8")
    a = dict(approved_files(cfg, load_manifest(cfg.manifest)))[APR]
    config = publish(cfg, run_locally(spark, cfg))

    test_env.source("2023-04", [trip("2023-04-10 10:00:00", 40.0) | {"DOLocationID": 1}])
    test_env.write_manifest(files)
    b = dict(approved_files(cfg, load_manifest(cfg.manifest)))[APR]
    criterion, reasons = both_refuse(config)  # B is approved, but staging has not stored it yet.
    assert criterion == "validated versions = approved versions"
    assert f"approved but not validated: {APR} {b}" in reasons
    assert f"validated but not approved: {APR} {a}" in reasons

    config = publish(cfg, run_locally(spark, cfg))
    test_env.restore_manifest(manifest_a, retained=("2023-04",))
    _, reasons = both_refuse(config)  # B is published, and only the manifest went back to A.
    assert f"approved but not validated: {APR} {a}" in reasons
    assert f"validated but not approved: {APR} {b}" in reasons

    config = publish(cfg, run_locally(spark, cfg))
    assert accept(config)["mismatches"] == []
    assert "| 2023-04 | 1 | 40.00 |" in report(config)

    april = files.pop("2023-04")
    test_env.write_manifest(files, pending={"2023-04": april})
    _, reasons = both_refuse(config)  # April lost its approval after the refresh.
    assert "approved but not validated" not in reasons
    assert f"validated but not approved: {APR} {a}" in reasons


@pytest.mark.parametrize(
    "start, end", [("2023-01-01", "2023-07-01"), ("2023-01-01", "2023-05-01")], ids=["june_added", "no_may"]
)
def test_both_jobs_refuse_another_window(test_env, both_refuse, start, end):
    """The queries have fixed dates. No table or manifest exists here, so the jobs must stop first."""
    criterion, reasons = both_refuse(write_config(test_env, test_env.config(start, end)))
    assert criterion == "configured window = period of both answers"
    assert f"{start} to {end}" in reasons


def test_report_dates_the_refresh_and_names_a_version_that_is_not_approved(spark, test_env, publish, report):
    """TLC republishes April. The report keeps the approved version and must say so."""
    cfg = test_env.config("2023-01-01", "2023-06-01")
    files = five_months(test_env)
    test_env.write_manifest(files)
    approved_manifest = test_env.manifest.read_text(encoding="utf-8")
    config = publish(cfg, run_locally(spark, cfg))

    text = report(config)
    assert "- **Last refresh**: 2026-12-18 10:03 UTC." in text
    assert "Changed at the source" not in text and "Retained copy" not in text

    test_env.source("2023-04", [trip("2023-04-10 10:00:00", 42.0)])
    with pytest.raises(PublicationBlocked, match="differs from approved"):
        stage_approved_files(spark, cfg)
    received = hashlib.sha256(files["2023-04"].read_bytes()).hexdigest()
    text = report(config)
    assert f"- **Changed at the source**: staging rejected `{APR}` with SHA-256 `{received}` on " in text
    assert "| 2023-04 | 1 | 40.00 |" in text

    # The flag instructs the next staging run. It does not say how the last one read the file.
    test_env.restore_manifest(approved_manifest, retained=("2023-04",))
    text = report(config)
    assert f"- **Retained copy**: the current manifest tells staging to reuse its copy of `{APR}`" in text

    # The source serves the approved file again, so staging passes and the tables are refreshed.
    test_env.restore_manifest(approved_manifest)
    test_env.source("2023-04", [trip("2023-04-10 10:00:00", 40.0)])
    text = report(publish(cfg, run_locally(spark, cfg), refreshed=math.ceil(time.time())))
    assert "Changed at the source" not in text and "Retained copy" not in text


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
