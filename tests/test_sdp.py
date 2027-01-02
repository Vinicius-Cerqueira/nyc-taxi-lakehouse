"""Exercise SDP transformations locally and run dedicated end-to-end scenarios on Databricks."""

from __future__ import annotations

import contextlib
import hashlib
import json
import os
import time
from contextlib import redirect_stdout
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from io import StringIO
from pathlib import Path

import pytest
from conftest import SCHEMAS, green_trip, staged, trip
from pyspark.sql import functions as F

from sdp.approvals import APPROVALS, REPLACED, ddl, publish_approvals
from sdp.bronze import RESCUED_COLUMN, bronze_schema_ddl, normalize
from sdp.completeness import DAILY_VOLUME, build_daily_volume
from sdp.config import Config, PublicationBlocked, load_config
from sdp.contracts import CONTRACTS, contract_for
from sdp.gold import build_gold, build_monthly_trips
from sdp.landing import stage_approved_files
from sdp.quality import publication_gate, validate_batches
from sdp.services import GREEN, SERVICES, YELLOW
from sdp.silver import build_silver, whole_counts
from validation.reference import GOLD_CONTRACT, MONTHLY_CONTRACT

pytestmark = pytest.mark.spark
DEC = "yellow_tripdata_2022-12.parquet"
JAN, FEB, MAR, APR = (f"yellow_tripdata_2023-{m:02d}.parquet" for m in (1, 2, 3, 4))
VERSION = "0" * 64
START = date(2023, 1, 1)


def _sha(path: Path) -> str:
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def _rows(spark, table: str) -> list[tuple]:
    """Sort the full row multiset for before-and-after comparisons."""
    return sorted(tuple(str(v) for v in r) for r in spark.table(table).collect())


@contextlib.contextmanager
def _time_zone(spark, tz_name: str):
    previous = spark.conf.get("spark.sql.session.timeZone")
    spark.conf.set("spark.sql.session.timeZone", tz_name)
    try:
        yield
    finally:
        spark.conf.set("spark.sql.session.timeZone", previous)


# Unit tests


# 1. Every delivered schema becomes the same Bronze schema.


def read(spark, source: Path, rescued: str | None = None):
    """Store a file as staging does and read it with the schema of its contract."""
    stored = source.parent / f"sha256_{VERSION}" / source.name
    stored.parent.mkdir(exist_ok=True)
    stored.write_bytes(source.read_bytes())
    contract = contract_for(source.name)
    files = spark.read.schema(contract.ddl).parquet(str(stored))
    return normalize(files.withColumn(RESCUED_COLUMN, F.lit(rescued).cast("string")), contract)


@pytest.mark.parametrize(
    "contract", [*YELLOW.contracts, *GREEN.contracts], ids=lambda contract: f"{contract.service}-{contract.first_month}"
)
def test_every_source_value_reaches_bronze_and_silver(spark, test_env, contract):
    """The publication checks read only total_amount and pickup time. They miss a change in other columns."""
    month, service = contract.first_month, SERVICES[contract.service]
    day = datetime.fromisoformat(f"{month}-05 10:00:00")
    times = {service.pickup: day, service.dropoff: day.replace(hour=11)}
    # A different number in each column exposes a swap. Negative tenths expose a lost sign, cents or precision.
    full = {
        "airport_fee" if name == "Airport_fee" else name: -number - 0.1 if str(kind) == "double" else number
        for number, (name, kind) in enumerate(SCHEMAS[service.name][month], 1)
    }
    full |= times | {"store_and_fwd_flag": "Y"} | {name: number for number, name in enumerate(service.counts, 4)}
    if "request_source" in full:
        full["request_source"] = "HV0003"
    if contract.columns.get("ehail_fee") == "VOID":
        full["ehail_fee"] = None  # A column of this type cannot hold a value.
    empty = dict.fromkeys(full) | times
    path = test_env.source(month, [full, empty], service=service.name)
    bronze = read(spark, path)
    assert bronze.dtypes == spark.createDataFrame([], bronze_schema_ddl(service)).dtypes
    nothing_replaced = spark.createDataFrame([], ddl(REPLACED))
    for layer in (bronze, build_silver(bronze, nothing_replaced, date(2022, 12, 1), service)):
        rows = layer.orderBy(F.desc("VendorID")).collect()
        assert [{name: row[name] for name in full} for row in rows] == [full, empty]
        assert {(row["source_file"], row["sha256"]) for row in rows} == {(path.name, VERSION)}


def test_bronze_rejects_an_inexact_integer_and_rescued_data(spark, test_env):
    inexact = test_env.source("2023-02", [trip("2023-02-05 10:00:00", 1.0, passengers=2**53 + 1)])
    with pytest.raises(Exception, match="2023-02.parquet: passenger_count without an exact"):
        read(spark, inexact).collect()

    # Auto Loader adds the rescued data column. It is NULL when everything fits the contract.
    march = test_env.source("2023-03", [trip("2023-03-05 10:00:00", 1.0)])
    assert read(spark, march).count() == 1
    with pytest.raises(Exception, match="2023-03.parquet: data outside the contract"):
        read(spark, march, rescued='{"new_column": 1}').collect()


# 2. A count that is not a whole number blocks its file, and only its file.


def test_count_that_is_not_whole_blocks_the_file_until_it_is_replaced(spark, test_env):
    """Silver must not raise the error itself. On Databricks, an incremental refresh ran such a check on the rows
    of a file that had already been replaced, so the rollback failed too."""
    january = test_env.source("2023-01", [trip("2023-01-10 08:00:00", 10.0, passengers=1.5), trip("2023-01-11 08:00:00", 5.0)])
    bronze = read(spark, january)
    approved = spark.createDataFrame([(JAN, VERSION, 2)], ddl(APPROVALS))

    def verdict(replaced, approvals):
        silver = build_silver(bronze, spark.createDataFrame(replaced, ddl(REPLACED)), START)
        rows = silver.orderBy("tpep_pickup_datetime").select("passenger_count").collect()
        reasons = [list(row["reasons"]) for row in validate_batches(bronze, silver, approvals, START).collect()]
        return [row[0] for row in rows], reasons

    # The cast would turn 1.5 passengers into one. Silver leaves the value out, and Bronze keeps it.
    assert verdict([], approved) == ([None, 1], [["whole_counts"]])
    assert verdict([(JAN, VERSION)], approved.limit(0)) == ([], [])


def test_green_payment_type_that_is_not_whole_blocks_its_file(spark, test_env):
    """The oldest green files store it as a decimal. The yellow rules would not look at it."""
    january = test_env.source("2023-01", [green_trip("2023-01-10 08:00:00", 10.0, payment=1.5)], service="green")
    bronze = read(spark, january)
    silver = build_silver(bronze, spark.createDataFrame([], ddl(REPLACED)), START, GREEN)
    approved = spark.createDataFrame([(january.name, VERSION, 1)], ddl(APPROVALS))
    [verdict] = validate_batches(bronze, silver, approved, START, GREEN).collect()
    assert list(verdict["reasons"]) == ["whole_counts"]


@pytest.mark.parametrize("value", [1.5, float("nan"), float("inf"), 2.0**63, -0.5])
def test_numbers_that_do_not_fit_an_integer_are_named(spark, value):
    rows = spark.createDataFrame([(value, 1.0), (None, 2.0), (3.0, -4.0)], "passenger_count DOUBLE, RatecodeID DOUBLE")
    assert [row[0] for row in rows.select(whole_counts()).collect()] == [False, True, True]


# 3. Per-batch checks

BATCH_SCHEMA = (
    "source_file STRING, sha256 STRING, VendorID BIGINT, passenger_count BIGINT, total_amount DOUBLE, "
    "tpep_pickup_datetime TIMESTAMP_NTZ, tpep_dropoff_datetime TIMESTAMP_NTZ, ingested_at TIMESTAMP, "
    "payment_type BIGINT, PULocationID BIGINT, DOLocationID BIGINT, trip_distance DOUBLE, request_source STRING, "
    "RatecodeID BIGINT"
)
BATCH_COLUMNS = [column.split()[0] for column in BATCH_SCHEMA.split(", ")]
H1, H2, H3 = "1" * 64, "2" * 64, "3" * 64
LOAD_TIME, SECOND_LOAD_TIME = datetime(2024, 1, 1, 12, 0), datetime(2024, 1, 2, 12, 0)


def _row(file_name, sha, pickup, total, load_time=LOAD_TIME, passengers=1, payment=1):
    p = datetime.fromisoformat(pickup)
    return (file_name, sha, 1, passengers, total, p, p, load_time, payment, 1, 2, 1.5, None, 1)


BRONZE = [
    _row(JAN, H1, "2023-01-05 10:00:00", 10.0),
    _row(JAN, H1, "2023-01-06 11:00:00", 7.0),
    _row(JAN, H1, "2022-12-31 23:00:00", 100.0),  # Before the first published day
    _row(FEB, H2, "2023-02-05 10:00:00", 5.0),
]
APPROVED = [(JAN, H1, 3), (FEB, H2, 1)]
NO_PICKUP = (JAN, H1, 1, 1, 7.0, None, None, LOAD_TIME, 1, 1, 2, 1.5, None, 1)
NO_CHARGE = _row(JAN, H1, "2023-01-07 12:00:00", None)


def _window(rows):
    return [row for row in rows if row[5].date() >= START]


def _replace(rows, original_amount, new_amount):
    return [row[:4] + (new_amount,) + row[5:] if row[4] == original_amount else row for row in rows]


VALIDATION_CASES = {
    "all_valid": (BRONZE, _window(BRONZE), APPROVED, {}),
    "missing_batch": (
        BRONZE[:3],
        _window(BRONZE[:3]),
        APPROVED,
        {(FEB, H2): ["batch_in_bronze", "one_load_per_batch", "bronze_matches_parquet"]},
    ),
    "silver_with_unapproved_version": (
        BRONZE + [_row(FEB, H3, "2023-02-05 10:00:00", 6.0)],
        _window(BRONZE),
        [APPROVED[0], (FEB, H3, 1)],
        {
            (FEB, H3): ["bronze_silver_count", "bronze_silver_sum"],
            (FEB, H2): ["version_approved_in_manifest", "bronze_matches_parquet"],
        },
    ),
    "two_loads": (
        BRONZE + [_row(FEB, H2, "2023-02-05 10:00:00", 5.0, SECOND_LOAD_TIME)],
        _window(BRONZE + [_row(FEB, H2, "2023-02-05 10:00:00", 5.0, SECOND_LOAD_TIME)]),
        APPROVED,
        {(FEB, H2): ["one_load_per_batch", "bronze_matches_parquet"]},
    ),
    "only_sum_differs": (
        BRONZE,
        _replace(_window(BRONZE), 7.0, 8.0),
        APPROVED,
        {(JAN, H1): ["bronze_silver_sum"]},
    ),
    "count_differs": (
        BRONZE,
        [row for row in _window(BRONZE) if row[4] != 7.0],
        APPROVED,
        {(JAN, H1): ["bronze_silver_count", "bronze_silver_sum"]},
    ),
    # An extra row changes the count.
    "silver_without_window_filter": (
        BRONZE,
        BRONZE,
        APPROVED,
        {(JAN, H1): ["bronze_silver_count", "bronze_silver_sum", "silver_in_window"]},
    ),
    "silver_with_null_pickup": (
        BRONZE + [NO_PICKUP],
        _window(BRONZE) + [NO_PICKUP],
        [(JAN, H1, 4), APPROVED[1]],
        {(JAN, H1): ["bronze_silver_count", "bronze_silver_sum", "silver_in_window", "pickup_known"]},
    ),
    # Silver leaves the row out, as it does with the ones from before the window. No other number differs.
    "row_without_pickup_lost_in_silver": (
        BRONZE + [NO_PICKUP],
        _window(BRONZE),
        [(JAN, H1, 4), APPROVED[1]],
        {(JAN, H1): ["pickup_known"]},
    ),
    # Both sums skip it, so they stay equal.
    "missing_charge": (
        BRONZE + [NO_CHARGE],
        _window(BRONZE + [NO_CHARGE]),
        [(JAN, H1, 4), APPROVED[1]],
        {(JAN, H1): ["charge_known"]},
    ),
    # January retains the same number of rows.
    "silver_same_sum_date_outside": (
        BRONZE,
        [BRONZE[0], _row(JAN, H1, "1999-12-31 10:00:00", 7.0), BRONZE[3]],
        APPROVED,
        {(JAN, H1): ["silver_in_window"]},
    ),
    "silver_same_sum_null_date": (
        BRONZE,
        [BRONZE[0], NO_PICKUP, BRONZE[3]],
        APPROVED,
        {(JAN, H1): ["silver_in_window"]},
    ),
}


@pytest.mark.parametrize("case", list(VALIDATION_CASES))
def test_batch_validation_and_gold_gate(spark, case):
    bronze, silver, approved, failed = VALIDATION_CASES[case]
    bronze_df = spark.createDataFrame(bronze, BATCH_SCHEMA)
    silver_df = spark.createDataFrame(silver, BATCH_SCHEMA)
    approvals = spark.createDataFrame(approved, ddl(APPROVALS))
    validation = validate_batches(bronze_df, silver_df, approvals, START)
    assert "silver_window_rows" not in validation.columns

    verdicts = validation.collect()
    reasons = {(r["source_file"], r["sha256"]): list(r["reasons"]) for r in verdicts}
    assert {k: v for k, v in reasons.items() if v} == failed
    assert all(v == [] for k, v in reasons.items() if k not in failed)
    for r in verdicts:  # A row of Bronze is in Silver, or one of two numbers has it.
        counted = r["silver_rows"] + r["rows_before_window"] + r["missing_pickups"]
        assert (counted == r["bronze_rows"]) == ("bronze_silver_count" not in r["reasons"])

    gate = publication_gate(silver_df, validation, approvals)
    gold, monthly = build_gold(silver_df, gate), build_monthly_trips(silver_df, gate)
    if not failed:
        assert gold.count() == len(silver)
        assert dict(gold.dtypes) == GOLD_CONTRACT
        assert sum(row["trips"] for row in monthly.collect()) == len(silver)
        assert dict(monthly.dtypes) == MONTHLY_CONTRACT
        return
    for table in (gold, monthly):
        with pytest.raises(Exception, match="publication blocked") as error:
            table.collect()
        assert any(file_name in str(error.value) for file_name, _ in failed)


def test_the_rows_that_silver_leaves_out_are_counted_by_reason(spark):
    bronze = spark.createDataFrame(BRONZE + [NO_PICKUP, NO_PICKUP], BATCH_SCHEMA)
    silver = spark.createDataFrame(_window(BRONZE), BATCH_SCHEMA)
    approvals = spark.createDataFrame([(JAN, H1, 5), APPROVED[1]], ddl(APPROVALS))
    numbers = ("bronze_rows", "silver_rows", "rows_before_window", "missing_pickups")
    rows = validate_batches(bronze, silver, approvals, START).orderBy("source_file").select(*numbers).collect()
    assert [tuple(row) for row in rows] == [(5, 2, 1, 2), (1, 1, 0, 0)]


def test_the_checks_never_join(spark):
    """An incremental refresh computes the change of a join in parts, and runs the checks between the parts.

    On Databricks, the validation once rejected June 2026 because it saw the new file in Silver and not yet in
    Bronze. One aggregate over all the rows gives each version a single verdict."""
    bronze = spark.createDataFrame(BRONZE, BATCH_SCHEMA)
    silver = spark.createDataFrame(_window(BRONZE), BATCH_SCHEMA)
    approvals = spark.createDataFrame(APPROVED, ddl(APPROVALS))
    validation = validate_batches(bronze, silver, approvals, START)
    for check in (validation, publication_gate(silver, validation, approvals)):
        with redirect_stdout(StringIO()) as plan:  # Serverless compute has no JVM to ask for the plan.
            check.explain()
        # HashAggregate in open-source Spark, and PhotonGroupingAgg on Databricks
        assert "Agg" in plan.getvalue() and "Join" not in plan.getvalue()


STALE_CASES = {
    # The last update failed and left the verdict about BRONZE. Gold alone is refreshed after it.
    "loaded_twice": (_window(BRONZE + [BRONZE[3]]), APPROVED, FEB),
    "another_charge": (_replace(_window(BRONZE), 7.0, 8.0), APPROVED, JAN),
    "trips_lost": (_window(BRONZE[:3]), APPROVED, FEB),
    "silver_empty": ([], APPROVED, "yellow_tripdata_2023"),
    "new_approval": (_window(BRONZE), [APPROVED[0], (FEB, H3, 1)], FEB),
    "approval_removed": (_window(BRONZE), APPROVED[:1], FEB),
}


@pytest.mark.parametrize("case", STALE_CASES)
def test_an_earlier_verdict_cannot_release_other_rows(spark, case):
    """A failed validation keeps its previous result, and someone can refresh only Gold."""
    silver, approved, named = STALE_CASES[case]
    good = spark.createDataFrame(_window(BRONZE), BATCH_SCHEMA)
    bronze = spark.createDataFrame(BRONZE, BATCH_SCHEMA)
    verdict = validate_batches(bronze, good, spark.createDataFrame(APPROVED, ddl(APPROVALS)), START)
    silver_df = spark.createDataFrame(silver, BATCH_SCHEMA)
    gate = publication_gate(silver_df, verdict, spark.createDataFrame(approved, ddl(APPROVALS)))
    for build in (build_gold, build_monthly_trips):
        with pytest.raises(Exception, match=f"publication blocked: {named}"):
            build(silver_df, gate).collect()
        with pytest.raises(Exception, match=f"publication blocked: {named}"):
            build(silver_df, gate).count()


OPEN_GATE = "source_file STRING"  # A check without rows lets everything pass.


def monthly_rows(spark, silver) -> list[tuple]:
    gate = spark.createDataFrame([], OPEN_GATE)
    return sorted(tuple(row) for row in build_monthly_trips(spark.createDataFrame(silver, BATCH_SCHEMA), gate).collect())


def test_monthly_trips_separate_fares_and_count_passengers_above_zero(spark):
    silver = [
        _row(JAN, H1, "2023-01-31 23:59:59", 0.1, passengers=None, payment=0),
        _row(FEB, H2, "2023-01-31 23:59:58", 0.2, passengers=None, payment=0),  # Late delivery
        _row(JAN, H1, "2023-01-05 10:00:00", 10.0, passengers=2),
        _row(JAN, H1, "2023-01-06 10:00:00", -2.5, passengers=0),
        _row(FEB, H2, "2023-02-01 00:00:00", None, payment=None),  # Without a payment code or a charge
    ]
    # Month, fare, trips, rides, charges, counted trips, passengers, other files, recorded twice and their charges
    assert monthly_rows(spark, silver) == [
        ("2023-01", "flex_fare", 2, 2, Decimal("0.3"), 0, 0, 1, 0, 0),  # DOUBLE would give 0.30000000000000004.
        ("2023-01", "other", 2, 2, Decimal("7.5"), 1, 2, 0, 0, 0),
        ("2023-02", "other", 1, 1, None, 1, 1, 0, 0, 0),
    ]


def test_ride_counts_once_whatever_its_records(spark):
    """A refund reverses a charge. Any other record after the first one is a probable duplicate."""
    flex = {"passengers": None, "payment": 0}
    silver = [
        _row(JAN, H1, "2023-01-10 12:00:00", 30.0, **flex),
        _row(JAN, H1, "2023-01-10 12:00:00", 25.0),  # The same ride again, as an ordinary trip
        _row(JAN, H1, "2023-01-11 12:00:00", 40.0, **flex),
        _row(JAN, H1, "2023-01-11 12:00:00", 20.0, **flex),  # Twice as Flex Fare, once with the total doubled
        _row(JAN, H1, "2023-01-12 12:00:00", 9.0),
        _row(JAN, H1, "2023-01-12 12:00:00", -9.0),
        _row(JAN, H1, "2023-01-13 12:00:00", -7.0),  # A refund whose charge is not in the files
        _row(JAN, H1, "2023-01-14 12:00:00", 5.0),
        _row(JAN, H1, "2023-01-14 12:00:00", 5.0),
    ]
    assert monthly_rows(spark, silver) == [
        ("2023-01", "flex_fare", 3, 2, Decimal("90"), 0, 0, 0, 2, Decimal("65")),  # 25, and the larger of 40 and 20
        ("2023-01", "other", 6, 3, Decimal("28"), 6, 6, 0, 1, Decimal("5")),
    ]


def test_missing_fields_of_the_key_are_equal_to_each_other(spark):
    """Two records without a drop-off zone can be one ride. A join would take them as two."""
    unknown = [row[:10] + (None,) + row[11:] for row in (_row(JAN, H1, "2023-01-10 12:00:00", total) for total in (9.0, -9.0))]
    assert [(row[2], row[3], row[8]) for row in monthly_rows(spark, unknown)] == [(2, 1, 0)]


def test_another_time_zone_distance_provider_or_file_is_another_ride(spark):
    flex = _row(JAN, H1, "2023-01-10 12:00:00", 30.0, passengers=None, payment=0)
    others = {
        "source_file": FEB,
        "VendorID": 2,
        "tpep_pickup_datetime": datetime(2023, 1, 10, 12, 0, 1),
        "tpep_dropoff_datetime": datetime(2023, 1, 10, 12, 0, 1),
        "PULocationID": 3,
        "DOLocationID": 3,
        "trip_distance": 1.6,
    }
    ordinary = _row(JAN, H1, "2023-01-10 12:00:00", 25.0)
    rides = [tuple(value if name == changed else old for name, old in zip(BATCH_COLUMNS, ordinary, strict=True))
             for changed, value in others.items()]  # fmt: skip
    rows = monthly_rows(spark, [flex, *rides])
    assert [(row[1], row[2], row[3], row[8]) for row in rows] == [("flex_fare", 1, 1, 0), ("other", 7, 7, 0)]


def test_daily_volume_counts_every_trip_by_local_day_provider_and_fare(spark):
    """A trip without a payment type is not Flex Fare. It has to count, or a file without the field would look empty."""
    other_provider = _row(JAN, H1, "2023-01-05 12:00:00", 10.0)
    silver = [
        _row(JAN, H1, "2023-01-05 00:00:00", 10.0),
        _row(JAN, H1, "2023-01-05 23:59:59", -10.0),
        _row(FEB, H2, "2023-01-05 10:00:00", 10.0, payment=None),  # Late delivery
        _row(JAN, H1, "2023-01-05 11:00:00", 10.0, payment=0),
        other_provider[:2] + (2,) + other_provider[3:],
        _row(JAN, H1, "2023-01-06 00:00:00", 10.0),
    ]
    first, second = date(2023, 1, 5), date(2023, 1, 6)
    with _time_zone(spark, "America/New_York"):
        daily = build_daily_volume(spark.createDataFrame(silver, BATCH_SCHEMA), YELLOW)
        assert {name: kind.upper() for name, kind in daily.dtypes} == DAILY_VOLUME
        assert sorted(tuple(row) for row in daily.collect()) == [
            (first, 1, "flex_fare", 1),
            (first, 1, "other", 3),
            (first, 2, "other", 1),
            (second, 1, "other", 1),
        ]


# 4. Only approved files may enter landing.


def test_sdp_stages_only_approved_versions(spark, test_env):
    cfg = test_env.config("2023-01-01", "2023-04-01")
    jan = test_env.source("2023-01", [trip("2023-01-05 10:00:00", 10.0)])
    feb = test_env.source("2023-02", [trip("2023-02-05 10:00:00", 5.0)])
    mar = test_env.source("2023-03", [trip("2023-03-05 10:00:00", 3.0)])
    test_env.write_manifest({"2023-01": jan, "2023-03": mar}, pending={"2023-02": feb})
    approved_jan_hash = _sha(jan)
    test_env.source("2023-01", [trip("2023-01-05 10:00:00", 12.0)])  # Changed at the source
    received_jan_hash = _sha(jan)
    mar.unlink()  # Source unavailable

    with pytest.raises(PublicationBlocked) as error:
        stage_approved_files(spark, cfg)
    reasons = error.value.reasons
    assert any(m.startswith(f"{JAN}: received hash {received_jan_hash}") and "differs" in m for m in reasons)
    assert any(m.startswith(f"{FEB}: version with status 'pending'") for m in reasons)
    assert any(m.startswith(f"{MAR}: missing batch: unavailable at the source") for m in reasons)
    assert len(reasons) == 3

    assert staged(cfg) == []
    rejections = sorted(
        (r["file_name"], r["manifest_status"], r["expected_sha256"], r["received_sha256"])
        for r in spark.table(cfg.rejections).collect()
    )
    assert rejections == [
        (JAN, "approved", approved_jan_hash, received_jan_hash),
        (FEB, "pending", _sha(feb), _sha(feb)),
    ]
    assert not spark.catalog.tableExists(cfg.bronze)


def test_sdp_records_rejection_when_another_file_fails(spark, test_env, truncate_download):
    """Keep a rejection from an earlier file if a later download fails."""
    cfg = test_env.config("2023-01-01", "2023-03-01")
    jan = test_env.source("2023-01", [trip("2023-01-05 10:00:00", 10.0)])
    feb = test_env.source("2023-02", [trip("2023-02-05 10:00:00", 5.0)])
    test_env.write_manifest({"2023-01": jan, "2023-02": feb})
    stage_approved_files(spark, cfg)
    old_hash, feb_hash = _sha(jan), _sha(feb)
    before = staged(cfg)
    assert before == [(JAN, old_hash), (FEB, feb_hash)]

    # January differs from the approved file.
    test_env.source("2023-01", [trip("2023-01-05 10:00:00", 12.0)])
    new_hash = _sha(jan)
    truncate_download(feb)
    with pytest.raises(OSError, match="Incomplete download"):
        stage_approved_files(spark, cfg)

    rejections = [
        (r["file_name"], r["manifest_status"], r["expected_sha256"], r["received_sha256"])
        for r in spark.table(cfg.rejections).collect()
    ]
    assert rejections == [(JAN, "approved", old_hash, new_hash)]
    # Only previously staged versions remain.
    assert staged(cfg) == before
    assert os.listdir(os.path.join(cfg.landing, "_tmp")) == []  # No temporary files left


# End-to-end tests

TEST_PIPELINE_ID = os.environ.get("NYC_TAXI_SDP_TEST_PIPELINE")


@dataclass
class PipelineUpdate:
    id: str
    state: str
    flows: dict[str, str]  # Latest status for each flow
    techniques: dict[str, str]  # How Databricks refreshed each view, for example NO_OP
    errors: list[str]
    seconds: float


def _short_name(name: str | None) -> str:
    return (name or "").replace("`", "").rsplit(".", 1)[-1]


class ScenarioPipeline:
    """Update the test pipeline through the Databricks API."""

    def __init__(self, spark, pipeline_id: str):
        from databricks.sdk import WorkspaceClient

        self.spark = spark
        self.w = WorkspaceClient()  # Use the current job's identity.
        self.id = pipeline_id
        spec = self.w.pipelines.get(pipeline_id).spec
        self.config_path = spec.configuration["taxi.config"]
        self.schema = f"{spec.catalog}.{spec.schema}"
        self.events = f"{spec.event_log.catalog}.{spec.event_log.schema}.{spec.event_log.name}"

    def configure(self, test_env, **window: str) -> Config:
        """Write the test pipeline settings for the current test environment.

        The pipeline owns its tables. The test only removes the ones that staging writes."""
        names = ("approvals", "replaced", "rejections")
        staging = {name: f"{test_env.schema}.t{test_env.suffix}_sdp_{name}" for name in names}
        test_env.created_tables += staging.values()
        data = {
            "manifest": str(test_env.manifest),
            "landing": str(test_env.base / "landing_sdp"),
            "window": window,
            "tables": {
                **staging,
                "bronze": f"{self.schema}.t{test_env.suffix}_sdp_bronze",
                "silver": f"{self.schema}.t{test_env.suffix}_sdp_silver",
                "gold": f"{self.schema}.t{test_env.suffix}_sdp_gold",
                "gold_monthly": f"{self.schema}.t{test_env.suffix}_sdp_gold_monthly",
                "publications": self.events,
            },
        }
        Path(self.config_path).parent.mkdir(parents=True, exist_ok=True)
        Path(self.config_path).write_text(json.dumps(data), encoding="utf-8")
        return load_config(self.config_path)

    def refresh(self, timeout_s: int = 1800) -> PipelineUpdate:
        start = time.time()
        update_id = self.w.pipelines.start_update(self.id, full_refresh=False).update_id
        while True:
            state = self.w.pipelines.get_update(self.id, update_id).update.state.value
            if state in ("COMPLETED", "FAILED", "CANCELED"):
                break
            if time.time() - start > timeout_s:
                self.w.pipelines.stop(self.id)
                raise TimeoutError(f"update {update_id} exceeded {timeout_s} s")
            time.sleep(10)
        seconds = time.time() - start
        flows, techniques, errors = self._events(update_id)
        print(f"{state} in {seconds:.0f} s; flows {flows}; techniques {techniques}")
        for e in errors:
            print("   error:", e[:500])
        return PipelineUpdate(update_id, state, flows, techniques, errors, seconds)

    def _events(self, update_id: str) -> tuple[dict[str, str], dict[str, str], list[str]]:
        filter_expr = f"origin.update_id = '{update_id}'"
        deadline = time.time() + 180
        while time.time() < deadline:  # Events can arrive after the final update status.
            end = self.spark.sql(
                f"SELECT count(*) FROM {self.events} WHERE {filter_expr} AND event_type = 'update_progress' "
                "AND details:update_progress.state IN ('COMPLETED', 'FAILED', 'CANCELED')"
            ).first()[0]
            if end:
                break
            time.sleep(10)
        flows = {}  # Metric-only events may lack a status.
        for r in self.spark.sql(
            f"SELECT origin.flow_name AS flow_name, details:flow_progress.status AS status FROM {self.events} "
            f"WHERE {filter_expr} AND event_type = 'flow_progress' AND details:flow_progress.status IS NOT NULL "
            "ORDER BY timestamp"
        ).collect():
            flows[_short_name(r["flow_name"])] = r["status"]
        planned = self.spark.sql(
            f"SELECT origin.flow_name AS flow_name, regexp_extract(message, 'executed as ([A-Z_]+)', 1) AS technique "
            f"FROM {self.events} WHERE {filter_expr} AND event_type = 'planning_information' ORDER BY timestamp"
        ).collect()
        techniques = {_short_name(r["flow_name"]): r["technique"] for r in planned}
        errors = [
            f"{_short_name(r['flow_name'])}: {r['message']} {r['error_text']}"
            for r in self.spark.sql(
                f"SELECT origin.flow_name AS flow_name, message, CAST(error AS STRING) AS error_text FROM {self.events} "
                f"WHERE {filter_expr} AND level = 'ERROR' ORDER BY timestamp"
            ).collect()
        ]
        return flows, techniques, errors


@pytest.fixture(scope="module")
def sdp_pipeline(spark):
    if not TEST_PIPELINE_ID:
        pytest.skip("SDP test pipeline not configured (NYC_TAXI_SDP_TEST_PIPELINE)")
    return ScenarioPipeline(spark, TEST_PIPELINE_ID)


def _approve(spark, cfg) -> int:
    """Stage the files of the manifest and publish their versions, as the first task of the job does."""
    return publish_approvals(spark, cfg, stage_approved_files(spark, cfg))


# 5. Load 42 files of three schemas, replay them and add a month with a fourth one.


def test_sdp_end_to_end_replay_and_new_month(spark, test_env, sdp_pipeline):
    months = [f"{year}-{number:02d}" for year in range(2023, 2027) for number in range(1, 13)][:42]
    rows = {month: [trip(f"{month}-10 10:00:00", 10.0)] for month in months}
    rows["2022-12"] = [
        trip("2023-01-01 00:00:00", 1.0),  # The December file holds the first second of the window.
        trip("2022-12-31 23:59:59", 100.0),
    ]
    rows["2023-01"] += [
        trip("2023-01-03 10:00:00", 2.0, passengers=3.0, ratecode=99.0, airport_fee=1.25),
        trip("2023-01-03 10:00:00", 2.0, passengers=3.0, ratecode=99.0, airport_fee=1.25),  # Duplicate retained
    ]
    rows["2023-03"] += [trip("2023-03-12 02:30:00", 2.0)]  # Nonexistent local time
    rows["2023-04"] += [trip("2023-03-31 23:59:59", 3.0), trip("2023-04-04 10:00:00", -2.5)]
    rows["2025-01"] += [trip("2025-01-31 23:59:59", 1.0) | {"cbd_congestion_fee": 0.75}]
    app = {"payment_type": 0, "passenger_count": None, "request_source": "HV0003"}
    rows["2026-06"] += [
        trip("2026-06-30 23:59:59", 4.0) | app,
        trip("2026-06-30 23:59:59", 3.5),  # The same ride sent again as an ordinary trip
        trip("2026-07-01 00:00:00", 200.0),
    ]
    sources = {month: test_env.source(month, content) for month, content in sorted(rows.items())}

    # Start without June 2026, the first file of the fourth schema.
    june = sources.pop("2026-06")
    test_env.write_manifest(sources)
    cfg = sdp_pipeline.configure(test_env, start="2023-01-01", end="2026-06-01", first_delivery="2022-12-01")
    assert _approve(spark, cfg) == 42
    u1 = sdp_pipeline.refresh()
    assert u1.state == "COMPLETED", u1.errors
    # One stream per schema, not per file.
    streams = {name: status for name, status in u1.flows.items() if name.startswith("bronze_from_")}
    assert len(streams) == len(CONTRACTS) and set(streams.values()) == {"COMPLETED"}

    bronze, silver, gold = (spark.table(t) for t in (cfg.bronze, cfg.silver, cfg.gold))
    assert bronze.count() == 41 + 2 + 2 + 1 + 2 + 1
    loads = bronze.groupBy("source_file", "sha256").agg(F.countDistinct("ingested_at").alias("loads")).collect()
    assert {(row["source_file"], row["sha256"]) for row in loads} == {
        (path.name, _sha(path)) for path in sources.values()
    }
    assert {row["loads"] for row in loads} == {1}
    assert gold.count() == bronze.count() - 1 and dict(gold.dtypes) == GOLD_CONTRACT
    monthly = {row["pickup_month"]: tuple(row)[2:] for row in spark.table(cfg.gold_monthly).collect()}
    assert dict(spark.table(cfg.gold_monthly).dtypes) == MONTHLY_CONTRACT
    assert list(sorted(monthly)) == months[:-1]
    assert monthly["2023-01"] == (4, 3, Decimal("15"), 4, 8, 1, 1, Decimal("2"))  # Two records repeat each other.
    assert monthly["2023-03"] == (3, 3, Decimal("15"), 3, 3, 1, 0, 0)
    assert monthly["2023-04"] == (2, 2, Decimal("7.5"), 2, 2, 0, 0, 0)
    assert silver.where("cbd_congestion_fee IS NOT NULL").count() == 1
    with _time_zone(spark, "America/New_York"):
        march = gold.where("month(tpep_pickup_datetime) = 3 AND year(tpep_pickup_datetime) = 2023")
        hours = march.selectExpr("CAST(tpep_pickup_datetime AS STRING) AS pickup").orderBy("pickup").collect()
        assert [row["pickup"][5:16] for row in hours] == ["03-10 10:00", "03-12 02:30", "03-31 23:59"]
    verdicts = spark.table(cfg.validation).where("ok")
    assert verdicts.count() == 42
    assert verdicts.where("bronze_rows = silver_rows + rows_before_window + missing_pickups").count() == 42
    daily = spark.table(cfg.daily_volume)
    assert {name: kind.upper() for name, kind in daily.dtypes} == DAILY_VOLUME
    assert sorted(tuple(row) for row in daily.where("pickup_day < '2023-02-01'").collect()) == [
        (date(2023, 1, 1), 1, "other", 1),  # From the December file
        (date(2023, 1, 3), 1, "other", 2),
        (date(2023, 1, 10), 1, "other", 1),
    ]

    # The same files again. Nothing may be written, and no view may be computed again.
    tables = (cfg.bronze, cfg.silver, cfg.daily_volume, cfg.gold, cfg.gold_monthly)
    before = {table: _rows(spark, table) for table in tables}
    assert _approve(spark, cfg) == 0
    u2 = sdp_pipeline.refresh()
    assert u2.state == "COMPLETED", u2.errors
    assert {table: _rows(spark, table) for table in tables} == before
    views = [_short_name(table) for table in tables[1:]]
    assert {u2.techniques.get(view) for view in views} == {"NO_OP"}, u2.techniques

    # June brings another schema, a Flex Fare ride sent twice and a trip of a month that is not delivered yet.
    test_env.write_manifest(sources | {"2026-06": june})
    cfg = sdp_pipeline.configure(test_env, start="2023-01-01", end="2026-07-01", first_delivery="2022-12-01")
    assert _approve(spark, cfg) == 1
    u3 = sdp_pipeline.refresh()
    assert u3.state == "COMPLETED", u3.errors
    assert spark.table(cfg.bronze).count() == len(before[cfg.bronze]) + 4
    assert spark.table(cfg.gold).count() == len(before[cfg.gold]) + 4
    added = spark.table(cfg.gold_monthly).where("pickup_month >= '2026-06'").collect()
    assert sorted(tuple(row) for row in added) == [
        ("2026-06", "flex_fare", 1, 1, Decimal("4"), 0, 0, 0, 1, Decimal("3.5")),
        ("2026-06", "other", 2, 1, Decimal("13.5"), 2, 2, 0, 0, 0),
        ("2026-07", "other", 1, 1, Decimal("200"), 1, 1, 1, 0, 0),
    ]
    days = spark.table(cfg.daily_volume).where("pickup_day >= '2026-06-01'").collect()
    assert sorted(tuple(row) for row in days) == [
        (date(2026, 6, 10), 1, "other", 1),
        (date(2026, 6, 30), 1, "flex_fare", 1),
        (date(2026, 6, 30), 1, "other", 1),
        (date(2026, 7, 1), 1, "other", 1),
    ]
    assert spark.table(cfg.daily_volume).count() == len(before[cfg.daily_volume]) + 4
    # Silver only appends, and no view starts from zero. The checks run on the changed versions alone.
    assert u3.techniques[_short_name(cfg.silver)] == "APPEND_ONLY", u3.techniques
    assert u3.techniques[_short_name(cfg.daily_volume)] != "NO_OP", u3.techniques
    assert "COMPLETE_RECOMPUTE" not in u3.techniques.values(), u3.techniques
    assert [row[0] for row in spark.table(cfg.gold).select("request_source").distinct().collect() if row[0]] == ["HV0003"]

    # Bronze cannot be reset.
    properties = {r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES {cfg.bronze}").collect()}
    assert properties.get("delta.appendOnly") == "true"
    with pytest.raises(Exception) as error:
        spark.sql(f"DELETE FROM {cfg.bronze}").collect()
    print("DELETE on the SDP Bronze refused:", str(error.value)[:300])


# 6. Correction, missing file, invalid value and rollback


def test_sdp_correction_failures_and_rollback_preserve_gold(spark, test_env, sdp_pipeline):
    jan = test_env.source("2023-01", [trip("2023-01-10 10:00:00", 30.0)])
    feb = test_env.source("2023-02", [trip("2023-02-10 10:00:00", 40.0), trip("2023-01-31 23:00:00", 10.0)])
    test_env.write_manifest({"2023-01": jan, "2023-02": feb})
    first_manifest = test_env.manifest.read_text(encoding="utf-8")
    cfg = sdp_pipeline.configure(test_env, start="2023-01-01", end="2023-03-01")
    gold_name, monthly_name = (_short_name(t) for t in (cfg.gold, cfg.gold_monthly))

    def totals() -> dict[str, Decimal]:
        return {row["pickup_month"]: row["total_amount"] for row in spark.table(cfg.gold_monthly).collect()}

    def published() -> tuple[list, list]:
        return _rows(spark, cfg.gold), _rows(spark, cfg.gold_monthly)

    def versions(table) -> list[str]:
        february = spark.table(table).where(f"source_file = '{FEB}'")
        return sorted(row[0] for row in february.select("sha256").distinct().collect())

    assert _approve(spark, cfg) == 2
    u = sdp_pipeline.refresh()
    assert u.state == "COMPLETED", u.errors
    assert totals() == {"2023-01": Decimal("40"), "2023-02": Decimal("40")}
    first_publication, old_hash = published(), _sha(feb)

    # The source corrects a January pickup in the February file. Staging stops until someone approves it.
    test_env.source("2023-02", [trip("2023-02-10 10:00:00", 40.0), trip("2023-01-31 23:00:00", 12.0)])
    new_hash = _sha(feb)
    with pytest.raises(PublicationBlocked, match=f"{FEB}: received hash {new_hash}.*differs"):
        _approve(spark, cfg)
    assert (FEB, new_hash) not in staged(cfg)
    rejections = spark.table(cfg.rejections).select("file_name", "expected_sha256", "received_sha256").collect()
    assert [tuple(row) for row in rejections] == [(FEB, old_hash, new_hash)]

    # The approved correction affects January only.
    test_env.write_manifest({"2023-01": jan, "2023-02": feb})
    assert _approve(spark, cfg) == 1
    u = sdp_pipeline.refresh()
    assert u.state == "COMPLETED", u.errors
    assert totals() == {"2023-01": Decimal("42"), "2023-02": Decimal("40")}
    assert versions(cfg.bronze) == sorted([old_hash, new_hash]) and versions(cfg.silver) == [new_hash]
    corrected_publication = published()

    # Approve a version that is not in Bronze. Silver loses the month, and Gold must not follow.
    spark.sql(f"UPDATE {cfg.approvals} SET sha256 = '{'0' * 64}' WHERE source_file = '{FEB}'")
    u = sdp_pipeline.refresh()
    assert u.state == "FAILED"
    assert u.flows.get("batch_validation") == "FAILED", u.flows
    assert "COMPLETED" not in (u.flows.get(gold_name), u.flows.get(monthly_name)), u.flows
    assert any("batch_validation" in e and "batch_in_bronze" in e for e in u.errors), u.errors
    assert published() == corrected_publication

    # A fractional passenger count must block its file. Only the oldest schema can hold one.
    january_bytes = jan.read_bytes()
    test_env.source("2023-01", [trip("2023-01-10 10:00:00", 30.0, passengers=1.5)])
    test_env.write_manifest({"2023-01": jan, "2023-02": feb})
    assert _approve(spark, cfg) == 2
    u = sdp_pipeline.refresh()
    assert u.state == "FAILED"
    assert u.flows.get("batch_validation") == "FAILED", u.flows
    assert "COMPLETED" not in (u.flows.get(gold_name), u.flows.get(monthly_name)), u.flows
    assert any("whole_counts" in e for e in u.errors), u.errors
    assert published() == corrected_publication

    # Roll both files back, although the source still serves the corrected February.
    jan.write_bytes(january_bytes)
    test_env.restore_manifest(first_manifest, retained=("2023-02",))
    assert _approve(spark, cfg) == 2
    u = sdp_pipeline.refresh()
    assert u.state == "COMPLETED", u.errors
    assert published() == first_publication
    assert versions(cfg.silver) == [old_hash]
    # Three first rows, two corrected February rows and one January row. Eight would be a second load.
    assert spark.table(cfg.bronze).count() == 6
