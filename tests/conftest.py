"""Isolated scenario fixtures for local Spark and Databricks.

Use unique table and file names. The serverless test job sets NYC_TAXI_TEST_BASE and
NYC_TAXI_TEST_SCHEMA. Otherwise use local Delta and the pytest temporary directory."""

from __future__ import annotations

import hashlib
import io
import json
import os
import shutil
import urllib.request
import uuid
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from sdp.config import Config
from sdp.contracts import contract_for
from sdp.landing import stored_versions

ON_DATABRICKS = "NYC_TAXI_TEST_BASE" in os.environ


@pytest.fixture(autouse=True)
def retry_waits(monkeypatch):
    """Record the waits between download attempts instead of spending them."""
    waits = []
    monkeypatch.setattr("sdp.landing.sleep", waits.append)
    return waits


@pytest.fixture
def truncate_download(monkeypatch):
    """Interrupt the selected file transfer without changing its declared size."""
    original = urllib.request.urlopen

    def truncate(path):
        content = path.read_bytes()

        def open_file(request, *args, **kwargs):
            if request.full_url == path.resolve().as_uri():
                response = io.BytesIO(content[: len(content) // 2])
                response.headers = {"Content-Length": str(len(content))}
                return response
            return original(request, *args, **kwargs)

        monkeypatch.setattr(urllib.request, "urlopen", open_file)

    return truncate


@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession

    if ON_DATABRICKS:
        return SparkSession.builder.getOrCreate()
    from delta import configure_spark_with_delta_pip

    builder = (
        SparkSession.builder.master("local[2]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "2")
        # Delta reads the state of a table in 50 parts by default. These tables have a few rows.
        .config("spark.databricks.delta.snapshotPartitions", "2")
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()


# Simulated pipeline event log

EVENTS_VIEW = """
    SELECT named_struct('update_id', id, 'flow_name', flow) AS origin,
           timestamp_seconds(ts) AS timestamp, level, event_type, 'test message' AS message,
           to_json(named_struct('update_progress', named_struct('state', state),
                                'flow_progress', named_struct('status', status))) AS details
    FROM VALUES {rows} AS events(id, ts, level, event_type, state, flow, status)
"""


@pytest.fixture
def event_log(spark):
    """Expose rows of (id, ts, level, event_type, state, flow, status) as a published event log.

    ts is in seconds since 1970, in UTC."""
    name = "events_" + uuid.uuid4().hex

    def create(*rows):
        literals = ", ".join(
            "(" + ", ".join("NULL" if v is None else repr(v) for v in row) + ")" for row in rows
        )
        spark.sql(EVENTS_VIEW.format(rows=literals)).createOrReplaceTempView(name)
        return name

    yield create
    spark.catalog.dropTempView(name)


# Test data


def trip(pickup: str, total: float, passengers=1, vendor=1, ratecode=1, airport_fee=0.0) -> dict:
    start = datetime.fromisoformat(pickup)
    return {
        "VendorID": vendor,
        "tpep_pickup_datetime": start,
        "tpep_dropoff_datetime": start + timedelta(minutes=10),
        "passenger_count": passengers,
        "trip_distance": 1.5,
        "RatecodeID": ratecode,
        "PULocationID": 161,
        "DOLocationID": 236,
        "payment_type": 1,
        "total_amount": total,
        "congestion_surcharge": 2.5,
        "airport_fee": airport_fee,  # Spelling depends on the source month.
    }


def green_trip(pickup: str, total: float, passengers=1, vendor=2, payment=1, trip_type=1, **other) -> dict:
    """Write a green taxi record. A street hail by default."""
    start = datetime.fromisoformat(pickup)
    return {
        "VendorID": vendor,
        "lpep_pickup_datetime": start,
        "lpep_dropoff_datetime": start + timedelta(minutes=10),
        "RatecodeID": 1,
        "PULocationID": 74,
        "DOLocationID": 75,
        "passenger_count": passengers,
        "trip_distance": 1.5,
        "total_amount": total,
        "payment_type": payment,
        "trip_type": trip_type,
    } | other


# A green trip that someone requested comes without six fields. A yellow one comes with payment_type 0.
REQUESTED = dict.fromkeys(("passengers", "payment", "trip_type", "RatecodeID"))

# Write each contract again as Parquet types, as TLC delivers it. Two copies cannot share a mistake.

_TS = pa.timestamp("us")  # Local timestamps without time zone
_CHARGES = [
    ("fare_amount", pa.float64()),
    ("extra", pa.float64()),
    ("mta_tax", pa.float64()),
    ("tip_amount", pa.float64()),
    ("tolls_amount", pa.float64()),
    ("improvement_surcharge", pa.float64()),
    ("total_amount", pa.float64()),
    ("congestion_surcharge", pa.float64()),
]
SOURCE_SCHEMAS = {
    "2022-12": [
        ("VendorID", pa.int64()),
        ("tpep_pickup_datetime", _TS),
        ("tpep_dropoff_datetime", _TS),
        ("passenger_count", pa.float64()),
        ("trip_distance", pa.float64()),
        ("RatecodeID", pa.float64()),
        ("store_and_fwd_flag", pa.string()),
        ("PULocationID", pa.int64()),
        ("DOLocationID", pa.int64()),
        ("payment_type", pa.int64()),
        *_CHARGES,
        ("airport_fee", pa.float64()),
    ],
    "2023-02": [
        ("VendorID", pa.int32()),
        ("tpep_pickup_datetime", _TS),
        ("tpep_dropoff_datetime", _TS),
        ("passenger_count", pa.int64()),
        ("trip_distance", pa.float64()),
        ("RatecodeID", pa.int64()),
        ("store_and_fwd_flag", pa.large_string()),
        ("PULocationID", pa.int32()),
        ("DOLocationID", pa.int32()),
        ("payment_type", pa.int64()),
        *_CHARGES,
        ("Airport_fee", pa.float64()),
    ],
}
SOURCE_SCHEMAS["2025-01"] = [*SOURCE_SCHEMAS["2023-02"], ("cbd_congestion_fee", pa.float64())]
SOURCE_SCHEMAS["2026-06"] = [*SOURCE_SCHEMAS["2025-01"], ("request_source", pa.large_string())]
# Green files change in the same months, and have other columns. TLC never filled ehail_fee in, so the oldest files
# give it the null type of Parquet.
GREEN_SCHEMAS = {
    "2022-12": [
        ("VendorID", pa.int64()),
        ("lpep_pickup_datetime", _TS),
        ("lpep_dropoff_datetime", _TS),
        ("store_and_fwd_flag", pa.string()),
        ("RatecodeID", pa.float64()),
        ("PULocationID", pa.int64()),
        ("DOLocationID", pa.int64()),
        ("passenger_count", pa.float64()),
        ("trip_distance", pa.float64()),
        ("fare_amount", pa.float64()),
        ("extra", pa.float64()),
        ("mta_tax", pa.float64()),
        ("tip_amount", pa.float64()),
        ("tolls_amount", pa.float64()),
        ("ehail_fee", pa.null()),
        ("improvement_surcharge", pa.float64()),
        ("total_amount", pa.float64()),
        ("payment_type", pa.float64()),
        ("trip_type", pa.float64()),
        ("congestion_surcharge", pa.float64()),
    ],
    "2023-02": [
        ("VendorID", pa.int32()),
        ("lpep_pickup_datetime", _TS),
        ("lpep_dropoff_datetime", _TS),
        ("store_and_fwd_flag", pa.large_string()),
        ("RatecodeID", pa.int64()),
        ("PULocationID", pa.int32()),
        ("DOLocationID", pa.int32()),
        ("passenger_count", pa.int64()),
        ("trip_distance", pa.float64()),
        ("fare_amount", pa.float64()),
        ("extra", pa.float64()),
        ("mta_tax", pa.float64()),
        ("tip_amount", pa.float64()),
        ("tolls_amount", pa.float64()),
        ("ehail_fee", pa.float64()),
        ("improvement_surcharge", pa.float64()),
        ("total_amount", pa.float64()),
        ("payment_type", pa.int64()),
        ("trip_type", pa.int64()),
        ("congestion_surcharge", pa.float64()),
    ],
}
GREEN_SCHEMAS["2025-01"] = [*GREEN_SCHEMAS["2023-02"], ("cbd_congestion_fee", pa.float64())]
GREEN_SCHEMAS["2026-06"] = [*GREEN_SCHEMAS["2025-01"], ("request_source", pa.large_string())]
SCHEMAS = {"yellow": SOURCE_SCHEMAS, "green": GREEN_SCHEMAS}
# The high-volume file of October 2026. A study reads it, and the lakehouse does not.
HVFHV_SCHEMA = [
    *[(name, pa.string()) for name in ("hvfhs_license_num", "dispatching_base_num", "originating_base_num")],
    *[(f"{name}_datetime", _TS) for name in ("request", "on_scene", "pickup", "dropoff")],
    ("PULocationID", pa.int32()),
    ("DOLocationID", pa.int32()),
    ("trip_miles", pa.float64()),
    ("trip_time", pa.int64()),
    *[(name, pa.float64()) for name in ("base_passenger_fare", "tolls", "bcf", "sales_tax", "congestion_surcharge")],
    *[(name, pa.float64()) for name in ("airport_fee", "tips", "driver_pay")],
    *[(f"{name}_flag", pa.string()) for name in ("shared_request", "shared_match", "access_a_ride", "wav_request", "wav_match")],
    ("cbd_congestion_fee", pa.float64()),
]


def ride(pickup: str, seconds: int | None, company="HV0003", zone=236, **other) -> dict:
    """Write an Uber record by default, requested this many seconds before the pickup. The driver arrives at the pickup."""
    start = datetime.fromisoformat(pickup)
    return {
        "hvfhs_license_num": company,
        "request_datetime": None if seconds is None else start - timedelta(seconds=seconds),
        "on_scene_datetime": start,
        "pickup_datetime": start,
        "dropoff_datetime": start + timedelta(minutes=20),
        "PULocationID": zone,
        "DOLocationID": 237,
        "trip_miles": 3.0,
        "trip_time": 1200,
    } | dict.fromkeys(("shared_request_flag", "access_a_ride_flag", "wav_request_flag"), "N") | other


def write_rides(path: Path, rows: list[dict], schema: list[tuple] = HVFHV_SCHEMA) -> Path:
    """Write these records as TLC delivers them. Columns that ride() leaves out are present and NULL."""
    pq.write_table(pa.table({n: [row.get(n) for row in rows] for n, _ in schema}, schema=pa.schema(schema)), path)
    return path


@dataclass
class TestEnvironment:
    base: Path
    schema: str
    suffix: str
    created_tables: list[str] = field(default_factory=list)

    def __post_init__(self):
        self.source_dir = self.base / "source"
        self.source_dir.mkdir(parents=True, exist_ok=True)
        self.manifest = self.base / "manifest.json"  # Of the yellow files

    def manifest_of(self, service: str) -> Path:
        return self.manifest if service == "yellow" else self.base / f"{service}_manifest.json"

    def config(self, start: str, end: str, first_delivery: str | None = None, service: str = "yellow") -> Config:
        """Both services use one landing folder here, so that only their own folders keep them apart."""
        tables = ["approvals", "replaced", "bronze", "silver", "publications", "rejections"]
        tables += ["gold", "gold_monthly"] if service == "yellow" else []
        prefix = f"{self.schema}.t{self.suffix}_" + ("" if service == "yellow" else f"{service}_")
        names = {table: prefix + table for table in tables}
        self.created_tables += names.values()
        return Config(
            manifest=str(self.manifest_of(service)),
            landing=str(self.base / "landing"),
            file_prefix=f"{service}_tripdata_",
            start=date.fromisoformat(start),
            end=date.fromisoformat(end),
            first_delivery=date.fromisoformat(first_delivery) if first_delivery else None,
            **names,
        )

    def source(self, month: str, rows: list[dict], schema: str | None = None, service: str = "yellow") -> Path:
        """Write a synthetic monthly Parquet file with the schema that TLC used that month.

        Columns that trip() leaves out are present and NULL."""
        name = f"{service}_tripdata_{month}.parquet"
        fields = SCHEMAS[service][schema or contract_for(name).first_month]
        names = [n for n, _ in fields]
        data = {n: [row.get("airport_fee" if n == "Airport_fee" else n) for row in rows] for n in names}
        table = pa.table(data, schema=pa.schema(fields))
        path = self.source_dir / name
        pq.write_table(table, path)
        return path

    def write_manifest(
        self, approved_files: dict[str, Path], pending: dict[str, Path] | None = None, service: str = "yellow"
    ) -> None:
        """Pin the current bytes of each test input in a temporary manifest."""
        entries = []
        for status, group in (("approved", approved_files), ("pending", pending or {})):
            for month, path in group.items():
                content = Path(path).read_bytes()
                entries.append(
                    {
                        "file_name": f"{service}_tripdata_{month}.parquet",
                        "url": Path(path).resolve().as_uri(),
                        "bytes": len(content),
                        "sha256": hashlib.sha256(content).hexdigest(),
                        "status": status,
                    }
                )
        self.manifest_of(service).write_text(json.dumps({"files": entries}), encoding="utf-8")

    def restore_manifest(self, previous: str, retained: tuple[str, ...] = (), service: str = "yellow") -> None:
        """Approve an earlier manifest again without touching the source files.

        Months in retained use the copy already in landing, as a reviewed rollback does."""
        data = json.loads(previous)
        for entry in data["files"]:
            if any(month in entry["file_name"] for month in retained):
                entry["use_retained_copy"] = True
        self.manifest_of(service).write_text(json.dumps(data), encoding="utf-8")


def staged(cfg: Config) -> list[tuple[str, str]]:
    return sorted(stored_versions(Path(cfg.landing), cfg.service))


@pytest.fixture
def test_env(spark, tmp_path):
    suffix = uuid.uuid4().hex[:10]
    if ON_DATABRICKS:
        base = Path(os.environ["NYC_TAXI_TEST_BASE"]) / suffix
        schema = os.environ["NYC_TAXI_TEST_SCHEMA"]
    else:
        base, schema = tmp_path / suffix, "default"
    env = TestEnvironment(base=base, schema=schema, suffix=suffix)
    yield env
    # Drop only tables allocated by this test.
    for table in env.created_tables:
        spark.sql(f"DROP TABLE IF EXISTS {table}")
    shutil.rmtree(base, ignore_errors=True)
