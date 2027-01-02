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
import time
from dataclasses import dataclass, replace
from datetime import date
from decimal import Decimal
from functools import reduce
from pathlib import Path

import pyarrow.parquet as pq
import pytest
from conftest import staged, trip
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from analysis import run_analysis
from sdp.approvals import APPROVALS, REPLACED, ddl, publish_approvals
from sdp.bronze import RESCUED_COLUMN, normalize
from sdp.config import PublicationBlocked, approved_files, load_manifest
from sdp.contracts import contract_for
from sdp.gold import build_gold, build_monthly_trips
from sdp.landing import stage_approved_files, version_path
from sdp.quality import publication_gate, validate_batches
from sdp.silver import build_silver
from validation import acceptance, check_acceptance, reference
from validation.acceptance import (
    compare_trips,
    count_outside_window,
    multiset_difference,
    source_monthly_trips,
    source_trips,
)

pytestmark = pytest.mark.spark
ROOT = Path(__file__).resolve().parents[1]
REFRESHED = 1_797_588_180  # 2026-12-18 10:03 UTC
MAR, APR = (f"yellow_tripdata_2023-{m:02d}.parquet" for m in (3, 4))
SAME = {"months": [], "missing": 0, "unexpected": 0, "samples": []}
APP = {"payment_type": 0, "passenger_count": None}  # Flex Fare arrives without a passenger count.


@dataclass(frozen=True)
class LocalRun:
    approvals: DataFrame
    bronze: DataFrame
    silver: DataFrame
    validation: DataFrame
    gold: DataFrame
    gold_monthly: DataFrame


def read_version(spark, path: str) -> DataFrame:
    """Read one staged file as the stream of its contract does."""
    contract = contract_for(Path(path).name)
    files = spark.read.schema(contract.ddl).parquet(path)
    return normalize(files.withColumn(RESCUED_COLUMN, F.lit(None).cast("string")), contract)


def run_locally(spark, cfg) -> LocalRun:
    """Stage the approved files, then build and store each layer as a pipeline update does."""

    def store(layer: DataFrame) -> DataFrame:
        # Without this, every later query would compute all the layers below it again.
        return spark.createDataFrame(layer.collect(), layer.schema)

    files = stage_approved_files(spark, cfg)
    approved = [(file.file_name, file.sha256, file.file_rows) for file in files]
    replaced = [version for version in staged(cfg) if version not in {row[:2] for row in approved}]
    approvals = spark.createDataFrame(approved, ddl(APPROVALS))
    versions = [read_version(spark, version_path(cfg.landing, *version)) for version in staged(cfg)]
    bronze = store(reduce(DataFrame.unionByName, versions))
    silver = store(build_silver(bronze, spark.createDataFrame(replaced, ddl(REPLACED)), cfg.start))
    validation = store(validate_batches(bronze, silver, approvals, cfg.start))
    gate = publication_gate(silver, validation, approvals)
    gold, gold_monthly = store(build_gold(silver, gate)), store(build_monthly_trips(silver, gate))
    return LocalRun(approvals, bronze, silver, validation, gold, gold_monthly)


def monthly_totals(gold: DataFrame) -> dict[str, Decimal]:
    """Add up the charges by pickup month without any code of the project."""
    month = F.substring(F.col("tpep_pickup_datetime").cast("string"), 1, 7).alias("month")
    rows = gold.groupBy(month).agg(F.sum(F.col("total_amount").cast("decimal(18,2)")).alias("total"))
    return {row["month"]: row["total"] for row in rows.orderBy("month").collect()}


def write_config(test_env, cfg) -> str:
    """Save the settings that the acceptance and report scripts read."""
    tables = ("approvals", "replaced", "bronze", "silver", "gold", "gold_monthly", "publications", "rejections")
    window = {"start": cfg.start, "end": cfg.end, "first_delivery": cfg.first_delivery or cfg.start}
    settings = {
        "manifest": cfg.manifest,
        "landing": cfg.landing,
        "tables": {table: getattr(cfg, table) for table in tables},
        "window": {name: str(day) for name, day in window.items()},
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
def report(capsys, monkeypatch):
    """Run the report script and return what it printed. TLC's server stays out of the tests."""
    monkeypatch.setattr(run_analysis, "unlisted_month", lambda end, entries: None)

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


def show(step: str, run: LocalRun) -> None:
    """Print one step of the demonstration. Run pytest with -s to see it.

    docs/demo.svg shows this output, so a line that is not there fails the test. File hashes may differ."""
    totals = ", ".join(f"{month} US$ {total.normalize():f}" for month, total in monthly_totals(run.gold).items())
    trips = run.gold.count()
    lines = [step, f"  Gold    {totals} ({trips} trip{'s' if trips != 1 else ''})"]
    for layer, df in (("Silver", run.silver), ("Bronze", run.bronze)):
        files = df.select("source_file", "sha256").distinct().orderBy("source_file", "sha256").collect()
        lines.append(f"  {layer}  " + ", ".join(f"{name[-15:-8]}@{sha[:8]}" for name, sha in files))
    print("", *lines, sep="\n")
    assert [line for line in lines if not in_the_picture(line)] == []


def in_the_picture(line: str) -> bool:
    def without_hashes(text: str) -> str:
        return re.sub(r"@[0-9a-f]{8}", "@", text)

    image = without_hashes(html.unescape((ROOT / "docs/demo.svg").read_text(encoding="utf-8")))
    return f">{without_hashes(line).strip()}<" in image


def versions(df: DataFrame, file_name: str) -> set[str]:
    return {r[0] for r in df.where(F.col("source_file") == file_name).select("sha256").distinct().collect()}


# The demonstration


def test_replay_keeps_identical_trips_and_stages_nothing_new(spark, test_env):
    cfg = test_env.config("2023-01-01", "2023-03-01")
    # Two rides that differ only in a field that Gold does not expose.
    ride = trip("2023-01-10 08:00:00", 10.0)
    jan = test_env.source("2023-01", [ride, ride | {"tip_amount": 1.0}])
    feb = test_env.source("2023-02", [trip("2023-02-10 09:00:00", 5.0)])
    test_env.write_manifest({"2023-01": jan, "2023-02": feb})

    first = run_locally(spark, cfg)
    before = staged(cfg)
    replay = run_locally(spark, cfg)
    show("Replay of the same files", replay)

    assert staged(cfg) == before and len(before) == 2
    assert compare_trips(first.gold, replay.gold) == SAME
    assert replay.gold.count() == 3 and replay.gold.distinct().count() == 2  # DISTINCT would lose a ride.
    assert monthly_totals(replay.gold) == {"2023-01": Decimal("20"), "2023-02": Decimal("5")}


def test_approved_correction_in_april_changes_march(spark, test_env):
    """March = 30 + the 31 March 23:00 trip that TLC delivered in the April file. April = 40."""
    cfg = test_env.config("2023-03-01", "2023-05-01")
    mar = test_env.source("2023-03", [trip("2023-03-10 10:00:00", 30.0)])
    apr = test_env.source("2023-04", [trip("2023-04-10 10:00:00", 40.0), trip("2023-03-31 23:00:00", 10.0)])
    test_env.write_manifest({"2023-03": mar, "2023-04": apr})
    first_manifest = test_env.manifest.read_text(encoding="utf-8")
    before = run_locally(spark, cfg)
    show("1. Initial load", before)
    assert monthly_totals(before.gold) == {"2023-03": Decimal("40"), "2023-04": Decimal("40")}

    # Grouping by the month in the file name gives 30 and 50. The overall total is still 80.
    by_file = before.silver.groupBy("source_file").agg(F.sum("total_amount").alias("total")).collect()
    assert {r["source_file"]: r["total"] for r in by_file} == {MAR: 30.0, APR: 50.0}

    test_env.source("2023-04", [trip("2023-04-10 10:00:00", 40.0), trip("2023-03-31 23:00:00", 12.0)])
    test_env.write_manifest({"2023-03": mar, "2023-04": apr})
    corrected = run_locally(spark, cfg)
    show("2. Approved correction, US$ 10 to US$ 12", corrected)
    assert monthly_totals(corrected.gold) == {"2023-03": Decimal("42"), "2023-04": Decimal("40")}

    # Bronze keeps both April versions. Silver reads only the approved one.
    [old], both, [new] = (versions(df, APR) for df in (before.silver, corrected.bronze, corrected.silver))
    assert old != new and both == {old, new}

    # Roll back while the source still serves the corrected file.
    test_env.restore_manifest(first_manifest, retained=("2023-04",))
    restored = run_locally(spark, cfg)
    show("3. Rollback to the retained version", restored)
    assert versions(restored.silver, APR) == {old} and versions(restored.bronze, APR) == both
    assert compare_trips(before.gold, restored.gold) == SAME


def test_restored_manifest_rebuilds_gold_after_an_incompatible_version(spark, test_env):
    cfg = test_env.config("2023-04-01", "2023-05-01")
    apr = test_env.source("2023-04", [trip("2023-04-10 10:00:00", 40.0)])
    test_env.write_manifest({"2023-04": apr})
    first_manifest = test_env.manifest.read_text(encoding="utf-8")
    assert monthly_totals(run_locally(spark, cfg).gold) == {"2023-04": Decimal("40")}
    before = staged(cfg)

    pq.write_table(pq.read_table(apr).drop_columns(["VendorID"]), apr)
    test_env.write_manifest({"2023-04": apr})  # Approve the incompatible file by mistake.
    with pytest.raises(PublicationBlocked, match="missing column: VendorID") as error:
        run_locally(spark, cfg)
    reason = error.value.reasons[0].split(";")[0]
    print(f"\nIncompatible version\n  {reason}")
    assert in_the_picture(reason)
    assert staged(cfg) == before  # The stream never sees the rejected file.

    # The source still serves the incompatible file.
    test_env.restore_manifest(first_manifest, retained=("2023-04",))
    recovered = run_locally(spark, cfg)
    show("Recovery from the retained version", recovered)
    assert monthly_totals(recovered.gold) == {"2023-04": Decimal("40")}


# Files, schemas and months


def test_four_schemas_become_one_table(spark, test_env):
    """TLC changed the files three times in 42 months. A field that did not exist yet stays NULL."""
    rows = {
        "2022-12": trip("2022-12-10 10:00:00", 1.0, passengers=1.0, ratecode=99.0, airport_fee=1.25),
        "2023-02": trip("2023-02-10 10:00:00", 2.0, passengers=2, airport_fee=1.75),
        "2025-01": trip("2025-01-10 10:00:00", 3.0, passengers=3) | {"cbd_congestion_fee": 0.75},
        "2026-06": trip("2026-06-10 10:00:00", 4.0)
        | APP
        | {"cbd_congestion_fee": 0.75, "request_source": "HV0003"},
    }
    bronze = reduce(
        DataFrame.unionByName, [read_version(spark, str(test_env.source(month, [row]))) for month, row in rows.items()]
    )
    silver = build_silver(bronze, spark.createDataFrame([], ddl(REPLACED)), date(2022, 12, 1))
    columns = ("passenger_count", "RatecodeID", "airport_fee", "cbd_congestion_fee", "request_source")
    assert [tuple(r) for r in silver.orderBy("total_amount").select(*columns).collect()] == [
        (1, 99, 1.25, None, None),
        (2, 1, 1.75, None, None),
        (3, 1, 0.0, 0.75, None),
        (None, 1, 0.0, 0.75, "HV0003"),
    ]
    integers = ("VendorID", "passenger_count", "RatecodeID", "PULocationID", "DOLocationID", "payment_type")
    assert {dict(silver.dtypes)[column] for column in integers} == {"bigint"}


def test_older_file_brings_only_its_trips_of_the_first_month(spark, test_env):
    """TLC delivered five trips of the first minutes of January 2023 in the December file."""
    cfg = test_env.config("2023-01-01", "2023-02-01", first_delivery="2022-12-01")
    december = [trip("2022-12-31 23:59:59", 100.0), trip("2023-01-01 00:00:51", 7.0)]
    january = [trip("2023-01-31 23:59:59", 1.0), trip("2023-02-01 00:00:00", 2.0)]
    test_env.write_manifest(
        {"2022-12": test_env.source("2022-12", december), "2023-01": test_env.source("2023-01", january)}
    )
    run = run_locally(spark, cfg)
    # February has one trip before its own file comes. Without an end date, a new month changes no definition.
    assert monthly_totals(run.gold) == {"2023-01": Decimal("8"), "2023-02": Decimal("2")}
    from_other_files = {row["pickup_month"]: row["trips_from_other_files"] for row in run.gold_monthly.collect()}
    assert from_other_files == {"2023-01": 1, "2023-02": 1}
    assert count_outside_window(run.bronze, cfg) == 1 and count_outside_window(run.silver, cfg) == 0


def test_leap_day_trip_in_the_march_file_counts_in_february(spark, test_env):
    """February = 5 + the 29 February 22:00 trip that TLC delivered in the March file. March = 20."""
    cfg = test_env.config("2024-02-01", "2024-04-01")
    feb = test_env.source("2024-02", [trip("2024-02-29 23:59:59", 5.0)])
    march = trip("2024-03-01 00:00:00", 20.0)
    mar = test_env.source("2024-03", [trip("2024-02-29 22:00:00", 10.0), march])
    test_env.write_manifest({"2024-02": feb, "2024-03": mar})
    assert monthly_totals(run_locally(spark, cfg).gold) == {"2024-02": Decimal("15"), "2024-03": Decimal("20")}

    # Without the March file, February would lose the late trip.
    test_env.write_manifest({"2024-02": feb})
    with pytest.raises(PublicationBlocked, match="2024-03.parquet: missing batch: not in the manifest"):
        run_locally(spark, cfg)


def test_session_time_zone_cannot_move_a_trip_to_another_month(spark, test_env):
    cfg = test_env.config("2023-03-01", "2023-04-01")
    rows = [
        trip("2023-03-01 00:00:00", 1.0),
        trip("2023-03-12 02:30:00", 2.0),  # Nonexistent wall clock time in New York
        trip("2023-03-31 23:59:59", 3.0),
    ]
    test_env.write_manifest({"2023-03": test_env.source("2023-03", rows)})
    previous = spark.conf.get("spark.sql.session.timeZone")
    spark.conf.set("spark.sql.session.timeZone", "America/New_York")
    try:
        run = run_locally(spark, cfg)
        assert monthly_totals(run.gold) == {"2023-03": Decimal("6")}
        assert [row["trips"] for row in run.gold_monthly.collect()] == [3]
    finally:
        spark.conf.set("spark.sql.session.timeZone", previous)


def test_approvals_change_only_with_the_files(spark, test_env):
    """An unchanged table is what lets Databricks skip a refresh, so a replay must not write to it.

    A new month must not touch the table of the replaced versions, the only one that Silver reads."""
    mar = test_env.source("2023-03", [trip("2023-03-10 10:00:00", 30.0)])
    apr = test_env.source("2023-04", [trip("2023-04-10 10:00:00", 40.0)])
    test_env.write_manifest({"2023-03": mar, "2023-04": apr})
    first_manifest = test_env.manifest.read_text(encoding="utf-8")
    march = (MAR, hashlib.sha256(mar.read_bytes()).hexdigest())
    april_a = (APR, hashlib.sha256(apr.read_bytes()).hexdigest())

    def publish_until(end, retained=()):
        """Return how many approvals changed, the rows of both tables and the number of writes to each."""
        cfg = test_env.config("2023-03-01", end)
        changed = publish_approvals(spark, cfg, stage_approved_files(spark, cfg))
        tables = (cfg.approvals, cfg.replaced)
        rows = [sorted(tuple(row)[:2] for row in spark.table(table).collect()) for table in tables]
        return changed, *rows, *(spark.sql(f"DESCRIBE HISTORY {table}").count() for table in tables)

    assert publish_until("2023-04-01") == (1, [march], [], 2, 1)  # Created, and the first one filled in
    assert publish_until("2023-05-01") == (1, [march, april_a], [], 3, 1)
    assert publish_until("2023-05-01") == (0, [march, april_a], [], 3, 1)

    test_env.source("2023-04", [trip("2023-04-10 10:00:00", 41.0)])
    test_env.write_manifest({"2023-03": mar, "2023-04": apr})
    april_b = (APR, hashlib.sha256(apr.read_bytes()).hexdigest())
    assert publish_until("2023-05-01") == (1, sorted([march, april_b]), [april_a], 4, 2)
    test_env.restore_manifest(first_manifest, retained=("2023-04",))
    assert publish_until("2023-05-01") == (1, sorted([march, april_a]), [april_b], 5, 3)


# Metrics


def test_monthly_trips_match_a_recount_and_count_passengers_only_above_zero(spark, test_env):
    cfg = test_env.config("2023-03-01", "2023-05-01")
    app = trip("2023-03-31 23:00:00", 12.5) | APP
    mar = test_env.source("2023-03", [trip("2023-03-10 10:00:00", 30.0), trip("2023-02-28 23:59:59", 9.0)])
    april = [
        app,
        app,  # An identical trip is still a trip.
        trip("2023-03-31 23:00:00", 11.0),  # The same ride again, as an ordinary trip
        trip("2023-03-10 10:00:00", 31.0) | APP,  # Like a trip of the March file, but a provider repeats in one file.
        trip("2023-04-10 10:00:00", 40.0, passengers=0),
        trip("2023-04-10 11:00:00", 5.0, passengers=-1),  # As unusable as a missing count
        trip("2023-04-10 12:00:00", 5.0, passengers=4) | {"payment_type": None},
        trip("2023-04-10 12:00:00", -5.0, passengers=None),  # A refund of the same ride
    ]
    test_env.write_manifest({"2023-03": mar, "2023-04": test_env.source("2023-04", april)})
    run = run_locally(spark, cfg)
    assert sorted(tuple(row) for row in run.gold_monthly.collect()) == [
        # All three came in the April file. The ride of 23:00 has three records, and the first one is Flex Fare.
        ("2023-03", "flex_fare", 3, 2, Decimal("56"), 0, 0, 3, 2, Decimal("23.5")),
        ("2023-03", "other", 2, 1, Decimal("41"), 2, 2, 1, 0, 0),
        ("2023-04", "other", 4, 3, Decimal("45"), 1, 4, 0, 0, 0),
    ]
    paths = [version_path(cfg.landing, *version) for version in approved_files(cfg, load_manifest(cfg.manifest))]
    source = source_monthly_trips(spark, paths, cfg)
    assert source.dtypes == run.gold_monthly.dtypes
    assert multiset_difference(source, run.gold_monthly) == {"missing": 0, "unexpected": 0, "samples": []}


def test_source_comparison_finds_a_loss_hidden_by_a_duplicate(spark, test_env):
    """Counts and sums cannot see a $10 trip at 09:00 replaced by a copy of the $10 trip at 08:00."""
    cfg = test_env.config("2023-04-01", "2023-06-01")
    april = [
        trip("2023-04-10 08:00:00", 10.0),
        trip("2023-04-10 09:00:00", 10.0),
        trip("2023-04-10 11:00:00", 7.0, passengers=None),
        trip("2023-04-10 11:00:00", 7.0, passengers=None),  # Legitimate repetition with nulls
        trip("2023-03-31 23:59:59", 99.0),  # Before the window
    ]
    files = {
        "2023-04": test_env.source("2023-04", april),
        "2023-05": test_env.source("2023-05", [trip("2023-05-10 08:00:00", 1.0)]),
    }
    test_env.write_manifest(files)
    run = run_locally(spark, cfg)
    source = source_trips(spark, [str(path) for path in files.values()], cfg)
    assert run.gold.count() == 5
    assert compare_trips(source, run.gold) == SAME

    hour = F.hour("tpep_pickup_datetime")
    eight = run.silver.where((hour == 8) & (F.month("tpep_pickup_datetime") == 4))
    damaged = run.silver.where(hour != 9).unionByName(eight)
    validation = validate_batches(run.bronze, damaged, run.approvals, cfg.start)
    gold = build_gold(damaged, publication_gate(damaged, validation, run.approvals))

    # Every rule of the validation, the row count and the monthly totals still agree.
    assert validation.where("ok").count() == 2
    assert gold.count() == run.gold.count()
    assert monthly_totals(gold) == monthly_totals(run.gold)
    # Only the comparison of the rows reports it, and it reads again only the month that differs.
    difference = compare_trips(source, gold)
    assert [difference[name] for name in ("months", "missing", "unexpected")] == [["2023-04"], 1, 1]


def test_direct_query_reads_a_wrong_gold_before_and_after_the_comparison_fails(spark, test_env, publish, accept):
    """This records a gap for whoever queries Gold directly. The public views close it, in test_publication.py.

    Version A is published. In B, a trip is lost and another one with the same charge is there twice. The pipeline
    accepts B, so Gold has it before compare_with_files starts. That task stops the report and takes nothing back.

    This is a simulation. Views take the place of the tables, and replacing them takes the place of a refresh. The
    runs on Databricks show the same order of tasks, and none of them failed in this comparison."""
    cfg = test_env.config("2023-04-01", "2023-05-01")
    april = [trip("2023-04-10 08:00:00", 10.0), trip("2023-04-10 09:00:00", 10.0), trip("2023-04-10 11:00:00", 7.0)]
    test_env.write_manifest({"2023-04": test_env.source("2023-04", april)})
    a = run_locally(spark, cfg)
    hour = F.hour("tpep_pickup_datetime")

    def consumer(config: str) -> tuple[list[int], dict[str, Decimal]]:
        """Query Gold directly, as somebody with a SQL editor does."""
        gold = spark.table(json.loads(Path(config).read_text(encoding="utf-8"))["tables"]["gold"])
        return sorted(row[0] for row in gold.select(hour).collect()), monthly_totals(gold)

    config = publish(cfg, a)
    assert consumer(config) == ([8, 9, 11], {"2023-04": Decimal("27")})

    damaged = a.silver.where(hour != 9).unionByName(a.silver.where(hour == 8))
    validation = validate_batches(a.bronze, damaged, a.approvals, cfg.start)
    assert [row["ok"] for row in validation.collect()] == [True]  # Every rule of the pipeline accepts B.
    gate = publication_gate(damaged, validation, a.approvals)
    gold, monthly = build_gold(damaged, gate), build_monthly_trips(damaged, gate)
    config = publish(cfg, replace(a, silver=damaged, validation=validation, gold=gold, gold_monthly=monthly))
    wrong = ([8, 8, 11], {"2023-04": Decimal("27")})
    assert consumer(config) == wrong  # The number of trips and the total say nothing.

    same_rows = "Gold trips = trips of the approved files in the window, including repeated rows"
    assert accept(config)["mismatches"][0] == same_rows
    assert consumer(config) == wrong


@pytest.mark.parametrize(
    "change",
    [
        {"passenger_count": "CAST(1 AS BIGINT)"},  # Silver rejects 1.5. If it broke, this must show.
        {"payment_type": "CAST(NULL AS BIGINT)"},
        # The same two values in the opposite columns. A hash that skips NULL cannot tell them apart.
        {"PULocationID": "CAST(NULL AS BIGINT)", "DOLocationID": "CAST(7 AS BIGINT)"},
    ],
    ids=["truncated", "missing", "swapped_with_null"],
)
def test_source_comparison_finds_one_changed_value(spark, test_env, change):
    cfg = test_env.config("2023-01-01", "2023-02-01")
    row = trip("2023-01-10 08:00:00", 10.0, passengers=1.5) | {"PULocationID": 7, "DOLocationID": None}
    source = source_trips(spark, [str(test_env.source("2023-01", [row]))], cfg)
    published = source.drop("file_month")
    assert compare_trips(source, published) == SAME
    changed = published.withColumns({column: F.expr(value) for column, value in change.items()})
    difference = compare_trips(source, changed)
    assert (difference["missing"], difference["unexpected"]) == (1, 1)


# The acceptance and report jobs


def two_months(test_env) -> dict[str, Path]:
    """Write one US$ 40 trip per month, in March and April."""
    months = ("2023-03", "2023-04")
    return {month: test_env.source(month, [trip(f"{month}-10 10:00:00", 40.0)]) for month in months}


def test_acceptance_passes_an_approved_change_and_finds_lost_trips(
    spark, test_env, publish, accept, report, monkeypatch
):
    """The job must not fail because totals moved after an approved correction."""
    cfg = test_env.config("2023-03-01", "2023-05-01")
    files = two_months(test_env)
    eight, nine = trip("2023-04-10 08:00:00", 20.0), trip("2023-04-10 09:00:00", 20.0)
    app, late = trip("2023-04-10 10:00:00", 40.0) | APP, trip("2023-03-31 23:00:00", 10.0)
    again = trip("2023-04-10 10:00:00", 44.0)  # The Flex Fare ride, sent a second time as an ordinary trip
    test_env.source("2023-04", [eight, nine, app, again, late])
    test_env.write_manifest(files)
    approved = approved_files(cfg, load_manifest(cfg.manifest))
    monkeypatch.setattr(reference, "REFERENCE_VERSIONS", reference.versions_digest(approved))
    by_hand = {
        "file_rows": 6,
        "trips": 6,
        "flex_fare": 1,
        "total_amount": Decimal("174"),
        "trips_with_passenger_count": 5,
        "passengers": 5,
        "trips_from_other_files": 1,
        "rides": 5,
        "trips_recorded_twice": 1,
        "amount_recorded_twice": Decimal("44"),
    }
    monkeypatch.setattr(acceptance, "REFERENCE", by_hand)
    config = publish(cfg, run_locally(spark, cfg))
    result = accept(config)
    assert result["mismatches"] == []
    assert [item["criterion"] for item in result["inconclusive"]] == ["last load"]
    # docs/operations.md tells the operator to expect this number. There, the last load is one more.
    assert len(result["criteria"]) == 23
    assert result["details"]["files_after_the_pickup_month"] == ["+0: 5", "+1: 1"]
    # What the files hold, for the publication of Gold: two months of trips, and a row per month and type of fare
    assert {month: count for month, (count, _) in result["details"]["source_trips"].items()} == {"2023-03": "2", "2023-04": "4"}
    assert [row[:4] for row in result["details"]["source_months"]] == [
        ["2023-03", "other", "2", "2"],
        ["2023-04", "flex_fare", "1", "1"],
        ["2023-04", "other", "3", "2"],
    ]
    assert result["details"]["approved_versions"] == [list(version) for version in approved]
    text = report(config)
    assert "| 2023-04 | 4 | 3 | 25.0% | 0.0 | 40.00 | 28.00 | 75.0% | 0 | 1 |" in text
    assert "- **Low passenger coverage**: 1 of 2 months are below 90%, from 2023-04 (75.0%) on." in text
    assert "- **Probable duplicate records**: 1 records with US$ 44.00 seem to repeat a ride, in 2023-04." in text
    assert "**New file**" not in text and "**Not the reviewed manifest**" not in text

    # The correction moves the March total. The fixed values say nothing about other bytes.
    test_env.source("2023-04", [eight, nine, app, again, late | {"total_amount": 12.0}])
    test_env.write_manifest(files)
    corrected = run_locally(spark, cfg)
    result = accept(publish(cfg, corrected))
    reasons = {item["criterion"]: item["reason"] for item in result["inconclusive"]}
    assert result["mismatches"] == []
    assert "observed 176" in reasons["total amount (monthly Gold)"]

    # Replace the 09:00 trip with a copy of the 08:00 trip. Counts and totals stay the same.
    same_rows = "Gold trips = trips of the approved files in the window, including repeated rows"
    at = {hour: F.hour("tpep_pickup_datetime") == hour for hour in (8, 9)}
    swapped = corrected.gold.where(~at[9]).unionByName(corrected.gold.where(at[8]))
    assert accept(publish(cfg, replace(corrected, gold=swapped)))["mismatches"] == [same_rows]

    # Count the Flex Fare trip as an ordinary one. Every total stays the same.
    same_months = "monthly Gold rows = recount of the approved files by pickup month and type of fare"
    relabeled = corrected.gold_monthly.withColumn("fare_type", F.lit("other"))
    result = accept(publish(cfg, replace(corrected, gold_monthly=relabeled)))
    assert result["mismatches"] == [same_months]

    # A month that disappears from the monthly table stops the report.
    march = corrected.gold_monthly.where("pickup_month = '2023-03'")
    config = publish(cfg, replace(corrected, gold_monthly=march))
    assert accept(config)["mismatches"] == [same_months, "every delivered month has trips"]
    with pytest.raises(PublicationBlocked, match="month without trips in Gold: 2023-04"):
        report(config)


def test_acceptance_asks_for_every_row_of_a_file(spark, test_env, publish, accept):
    """A row can stay out of Silver, but not without a count. This is the only check that starts from all the rows."""
    cfg = test_env.config("2023-03-01", "2023-05-01")
    files = two_months(test_env)
    test_env.source("2023-03", [trip("2023-03-10 10:00:00", 40.0), trip("2023-02-28 23:59:59", 9.0)])
    test_env.write_manifest(files)
    run = run_locally(spark, cfg)
    assert accept(publish(cfg, run))["mismatches"] == []

    uncounted = run.validation.withColumn("rows_before_window", F.lit(0).cast("bigint"))
    result = accept(publish(cfg, replace(run, validation=uncounted)))
    assert [(item["criterion"], item["observed"]) for item in result["criteria"] if not item["match"]] == [
        ("every row of the approved files is published or is from before the first published day", f"['{MAR}: 1 of 2']")
    ]


def test_report_fails_when_the_gold_tables_disagree(spark, test_env, publish, report):
    """A refresh of only one of them would leave the headline and the details apart."""
    cfg = test_env.config("2023-03-01", "2023-05-01")
    test_env.write_manifest(two_months(test_env))
    run = run_locally(spark, cfg)
    stale = run.gold_monthly.withColumn("trips", F.col("trips") + 1)
    with pytest.raises(SystemExit, match="The Gold tables do not agree"):
        report(publish(cfg, replace(run, gold_monthly=stale)))


def test_both_jobs_require_the_approved_versions(spark, test_env, publish, accept, report, both_refuse):
    """Versions A and B of April give the same Gold rows. Only their hashes tell them apart."""
    cfg = test_env.config("2023-03-01", "2023-05-01")
    files = two_months(test_env)
    test_env.write_manifest(files)
    manifest_a = test_env.manifest.read_text(encoding="utf-8")
    a = dict(approved_files(cfg, load_manifest(cfg.manifest)))[APR]
    config = publish(cfg, run_locally(spark, cfg))

    test_env.source("2023-04", [trip("2023-04-10 10:00:00", 40.0) | {"tip_amount": 1.0}])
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
    assert "| 2023-04 | 1 | 1 | 0.0% | 0.0 | no trips | 40.00 |" in report(config)

    april = files.pop("2023-04")
    test_env.write_manifest(files, pending={"2023-04": april})
    _, reasons = both_refuse(config)  # April lost its approval after the refresh.
    assert "approved but not validated" not in reasons
    assert f"validated but not approved: {APR} {a}" in reasons


def test_report_dates_the_refresh_and_names_a_version_that_is_not_approved(spark, test_env, publish, report):
    """TLC republishes April. The report keeps the approved version and must say so."""
    cfg = test_env.config("2023-03-01", "2023-05-01")
    files = two_months(test_env)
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
    assert "| 2023-04 | 1 | 1 | 0.0% | 0.0 | no trips | 40.00 |" in text

    # The flag instructs the next staging run. It does not say how the last one read the file.
    test_env.restore_manifest(approved_manifest, retained=("2023-04",))
    text = report(config)
    assert f"- **Retained copy**: the current manifest tells staging to reuse its copy of `{APR}`" in text

    # The source serves the approved file again, so staging passes and the tables are refreshed.
    test_env.restore_manifest(approved_manifest)
    test_env.source("2023-04", [trip("2023-04-10 10:00:00", 40.0)])
    text = report(publish(cfg, run_locally(spark, cfg), refreshed=math.ceil(time.time())))
    assert "Changed at the source" not in text and "Retained copy" not in text


def test_report_leaves_out_a_gap_that_was_measured_in_another_file(spark, test_env, publish, report):
    """TLC can send the missing trips one day. An old estimate on top of them would count them twice."""
    cfg = test_env.config("2023-03-01", "2023-05-01")
    files = two_months(test_env)
    test_env.write_manifest(files)
    settings = Path(publish(cfg, run_locally(spark, cfg)))

    def with_gap_of(sha256: str) -> str:
        gap = {"service": "yellow", "fare_type": "other", "vendor_ids": [1], "first": "2023-04-02 00:00"}
        gap |= {"last": "2023-04-03 23:59", "evidence": "analysis/missing_days.md", "observed_on": "2027-01-02"}
        gap |= dict.fromkeys(("missing_records", "missing_rides", "missing_with_passengers"), [10, 20, 30])
        listed = test_env.base / "gaps.json"
        listed.write_text(json.dumps({"gaps": [gap | {"files": {APR: sha256}}]}), encoding="utf-8")
        path = test_env.base / "job_with_gap.json"
        path.write_text(json.dumps(json.loads(settings.read_text(encoding="utf-8")) | {"known_gaps": str(listed)}), encoding="utf-8")
        return str(path)

    text = report(with_gap_of(hashlib.sha256(files["2023-04"].read_bytes()).hexdigest()))
    assert "**Days that the files miss**" in text and "**A gap to measure again**" not in text
    text = report(with_gap_of("0" * 64))
    assert f"**A gap to measure again**: `{APR}`" in text and "**Days that the files miss**" not in text


def test_rejection_log_is_append_only(spark, test_env):
    cfg = test_env.config("2023-01-01", "2023-02-01")
    jan = test_env.source("2023-01", [trip("2023-01-05 10:00:00", 10.0)])
    test_env.write_manifest({}, pending={"2023-01": jan})
    with pytest.raises(PublicationBlocked, match="status 'pending'"):
        stage_approved_files(spark, cfg)

    properties = {r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES {cfg.rejections}").collect()}
    assert properties.get("delta.appendOnly") == "true"
    with pytest.raises(Exception, match="(?i)append"):
        spark.sql(f"DELETE FROM {cfg.rejections}").collect()
    assert spark.table(cfg.rejections).count() == 1
