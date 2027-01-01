"""Check the real TLC files: every schema against its contract, and one file per schema through the layers.

These tests run only with the local cache. File reads replace Auto Loader, and nothing is written."""

import json
from collections import defaultdict
from functools import reduce
from pathlib import Path

import pytest
from conftest import GREEN_SCHEMAS, SOURCE_SCHEMAS
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from sdp.approvals import APPROVALS, REPLACED, ddl
from sdp.bronze import RESCUED_COLUMN, normalize
from sdp.config import load_config, load_manifest
from sdp.contracts import CONTRACTS, contract_for, delivery_month
from sdp.gold import build_gold, build_monthly_trips
from sdp.landing import approved_rows
from sdp.quality import publication_gate, validate_batches
from sdp.service_months import count_by_file
from sdp.silver import build_silver
from validation.acceptance import compare_trips, multiset_difference, source_monthly_trips, source_trips

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data"
ENTRIES = {delivery_month(entry.file_name): entry for entry in load_manifest(ROOT / "config/manifest.json")}
SAMPLES = ("2022-12", "2023-02", "2025-01", "2026-06")  # The first file of each contract
needs_tlc_files = pytest.mark.skipif(
    not all((DATA / ENTRIES[month].file_name).exists() for month in SAMPLES),
    reason="Run python -m analysis.reproduce to cache the TLC files",
)
GREEN_FILES = load_manifest(ROOT / "config/green_manifest.json")
needs_green_files = pytest.mark.skipif(
    not all((DATA / entry.file_name).exists() for entry in GREEN_FILES),
    reason="Run python -m analysis.green to cache the green files",
)


@needs_green_files
def test_real_green_files_follow_the_contract_of_their_month():
    """The footers of the real files have to match the schemas that were approved for them."""
    import pyarrow.parquet as pq

    for entry in GREEN_FILES:
        path = DATA / entry.file_name
        assert approved_rows(entry, path) == entry.rows
        fields = [(field.name, field.type) for field in pq.read_schema(path)]
        assert fields == GREEN_SCHEMAS[contract_for(entry.file_name).first_month], entry.file_name


@needs_green_files
@needs_tlc_files
@pytest.mark.parametrize("service", ["yellow", "green"])
@pytest.mark.parametrize("day", ["2023-03-12", "2024-03-10", "2025-03-09", "2026-03-08"])
def test_no_trip_starts_in_the_hour_that_new_york_skips(service, day):
    """The pickup months of both services can be compared only if both clocks show local time."""
    duckdb = pytest.importorskip("duckdb")
    path = DATA / f"{service}_tripdata_{day[:7]}.parquet"
    pickup = {"yellow": "tpep_pickup_datetime", "green": "lpep_pickup_datetime"}[service]
    hours = duckdb.sql(f"SELECT DISTINCT hour({pickup}) FROM '{path}' WHERE {pickup}::DATE = DATE '{day}'").fetchall()
    assert {hour for (hour,) in hours} == set(range(24)) - {2}


@pytest.mark.spark
@needs_green_files
def test_every_real_green_file_is_counted_as_duckdb_counts_it(spark):
    """2.5 million trips of 47 files through Bronze, Silver and the validation. DuckDB reads the same files alone."""
    pytest.importorskip("duckdb")
    from validation.recount import differences, recount

    cfg = load_config(ROOT / "config/green.json")
    paths = [str(DATA / entry.file_name) for entry in GREEN_FILES]
    frames = []
    for path in paths:
        contract = contract_for(Path(path).name)
        files = spark.read.schema(contract.ddl).parquet(path)
        frames.append(normalize(files.withColumn(RESCUED_COLUMN, F.lit(None).cast("string")), contract))
    bronze = reduce(DataFrame.unionByName, frames).cache()
    approvals = spark.createDataFrame([(entry.file_name, "", entry.rows) for entry in GREEN_FILES], ddl(APPROVALS))
    silver = build_silver(bronze, spark.createDataFrame([], ddl(REPLACED)), cfg.start, cfg.service).cache()
    try:
        verdicts = validate_batches(bronze, silver, approvals, cfg.start, cfg.service).select("ok").collect()
        assert [row["ok"] for row in verdicts] == [True] * len(GREEN_FILES)
        counted = count_by_file(silver, cfg, [(entry.file_name, "") for entry in GREEN_FILES]).collect()
        assert differences(recount(paths, cfg.start), [row.asDict() for row in counted]) == []
    finally:
        silver.unpersist()
        bronze.unpersist()


@needs_tlc_files
def test_real_files_follow_the_contract_of_their_month():
    """Read only the footers. The fixtures describe the same files, with the order of the columns."""
    import pyarrow.parquet as pq

    checked = defaultdict(int)
    for entry in ENTRIES.values():
        path = DATA / entry.file_name
        if not path.exists():
            continue
        assert approved_rows(entry, path) == entry.rows
        contract = contract_for(entry.file_name)
        fields = [(field.name, field.type) for field in pq.read_schema(path)]
        assert fields == SOURCE_SCHEMAS[contract.first_month], entry.file_name
        checked[contract.first_month] += 1
    assert set(checked) == {contract.first_month for contract in CONTRACTS}


@pytest.mark.spark
@needs_tlc_files
def test_one_real_file_of_each_schema_reaches_gold(spark):
    """13.5 million trips. Both Gold tables must equal a separate reading of the same four files."""
    cfg = load_config(ROOT / "config/sdp.json")
    entries = [ENTRIES[month] for month in SAMPLES]
    paths = [str(DATA / entry.file_name) for entry in entries]
    frames = []
    for path in paths:
        contract = contract_for(Path(path).name)
        files = spark.read.schema(contract.ddl).parquet(path)
        frames.append(normalize(files.withColumn(RESCUED_COLUMN, F.lit(None).cast("string")), contract))
    bronze = reduce(DataFrame.unionByName, frames)
    # The cache has no hash in its paths.
    approvals = spark.createDataFrame([(entry.file_name, "", entry.rows) for entry in entries], ddl(APPROVALS))
    silver = build_silver(bronze, spark.createDataFrame([], ddl(REPLACED)), cfg.start)
    validation = validate_batches(bronze, silver, approvals, cfg.start)
    assert [row["ok"] for row in validation.collect()] == [True] * 4
    gate = publication_gate(silver, validation, approvals)
    source = source_trips(spark, paths, cfg)
    assert compare_trips(source, build_gold(silver, gate))["months"] == []
    recount = source_monthly_trips(spark, paths, cfg)
    monthly = build_monthly_trips(silver, gate)
    assert multiset_difference(recount, monthly) == {"missing": 0, "unexpected": 0, "samples": []}


@needs_tlc_files
def test_cached_files_are_the_approved_bytes():
    """A stale cache would make the other tests speak about other files."""
    import hashlib

    manifests = ("manifest.json", "green_manifest.json")
    for entry in [f for name in manifests for f in json.loads((ROOT / "config" / name).read_text(encoding="utf-8"))["files"]]:
        path = DATA / entry["file_name"]
        if path.exists():
            with path.open("rb") as content:
                assert hashlib.file_digest(content, "sha256").hexdigest() == entry["sha256"], path.name
