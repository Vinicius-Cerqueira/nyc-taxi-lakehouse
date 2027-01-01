"""Check the real TLC files: every schema against its contract, and one file per schema through the layers.

These tests run only with the local cache. File reads replace Auto Loader, and nothing is written."""

import json
from collections import defaultdict
from functools import reduce
from pathlib import Path

import pytest
from conftest import SOURCE_SCHEMAS
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from sdp.approvals import APPROVALS_DDL
from sdp.bronze import RESCUED_COLUMN, normalize
from sdp.config import load_config, load_manifest
from sdp.contracts import CONTRACTS, contract_for, delivery_month
from sdp.gold import build_gold, build_monthly_trips
from sdp.landing import approved_rows
from sdp.quality import publication_gate, validate_batches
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
    # The cache has no hash in its paths. December 2022 is older than the published window.
    opened = [None, *SAMPLES[1:]]
    approvals = spark.createDataFrame(
        [(entry.file_name, "", entry.rows, month) for entry, month in zip(entries, opened, strict=True)], APPROVALS_DDL
    )
    silver = build_silver(bronze, approvals)
    validation = validate_batches(bronze, silver, approvals)
    assert [row["ok"] for row in validation.collect()] == [True] * 4
    released = publication_gate(validation)
    in_months = F.substring(F.col("tpep_pickup_datetime").cast("string"), 1, 7).isin(*SAMPLES[1:])
    source = source_trips(spark, paths, cfg).where(in_months)
    assert compare_trips(source, build_gold(silver, released))["months"] == []
    recount = source_monthly_trips(spark, paths, cfg).where(F.col("pickup_month").isin(*SAMPLES[1:]))
    monthly = build_monthly_trips(silver, released)
    assert multiset_difference(recount, monthly) == {"missing": 0, "unexpected": 0, "samples": []}


@needs_tlc_files
def test_cached_files_are_the_approved_bytes():
    """A stale cache would make the other tests speak about other files."""
    import hashlib

    manifest = json.loads((ROOT / "config/manifest.json").read_text(encoding="utf-8"))["files"]
    for entry in manifest:
        path = DATA / entry["file_name"]
        if path.exists():
            with path.open("rb") as content:
                assert hashlib.file_digest(content, "sha256").hexdigest() == entry["sha256"], path.name
