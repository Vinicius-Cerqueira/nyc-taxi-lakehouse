"""Stage the five verified source files and replay the SDP transformations on them in local Spark.

Only run when the local cache is present. File reads replace Auto Loader, and two
sets of synthetic events stand in for the managed pipeline log. These tests have no network writes.
"""

import hashlib
import json
import uuid
from dataclasses import replace
from functools import reduce
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow.parquet as pq
import pytest
from pyspark.sql import DataFrame

from analysis.report import render_answers
from analysis.run_analysis import analyze
from sdp import landing
from sdp.bronze import normalize_stream
from sdp.config import approved_files, load_config, load_manifest
from sdp.gold import build_gold, build_monthly_trips
from sdp.quality import expected_batches_df, publication_gate, validate_batches
from sdp.silver import build_silver
from sdp.versions import ExpectedBatch, approved_versions
from validation.acceptance import multiset_difference, source_monthly_trips, source_trips
from validation.reference import REFERENCE

ROOT = Path(__file__).resolve().parents[1]
needs_tlc_files = pytest.mark.skipif(
    not (ROOT / "data").is_dir(), reason="Run python -m analysis.reproduce to cache TLC files"
)


@needs_tlc_files
def test_approved_files_pass_staging(monkeypatch):
    """Stage the cached copies with the hashes and sizes in the committed manifest."""
    # A stale cache must report the mismatch even without a Spark session for the audit table.
    audit = []
    monkeypatch.setattr(landing, "record_rejections", lambda spark, table, rows: audit.extend(rows))
    manifest = json.loads((ROOT / "config/manifest.json").read_text(encoding="utf-8"))
    for entry in manifest["files"]:
        entry["url"] = (ROOT / "data" / entry["file_name"]).as_uri()
    with TemporaryDirectory() as tmp:  # Remove the 264 MB that tmp_path would keep.
        local = Path(tmp) / "manifest.json"
        local.write_text(json.dumps(manifest), encoding="utf-8")
        cfg = replace(load_config(ROOT / "config/sdp.json"), manifest=str(local), landing=f"{tmp}/landing")
        staged = landing.stage_approved_files(None, cfg)
        assert len(staged) == 5 and sum(file.file_rows for file in staged) == 16_186_386
        assert landing.stage_approved_files(None, cfg) == staged
        assert not audit


@pytest.mark.spark
@needs_tlc_files
def test_sdp_snapshot(spark):
    suffix = uuid.uuid4().hex
    cfg = replace(
        load_config(ROOT / "config/sdp.json"),
        publications=f"simulated_events_{suffix}",
        gold=f"local_gold_{suffix}",
        gold_monthly=f"local_gold_monthly_{suffix}",
        silver=f"local_silver_{suffix}",
    )
    manifest = load_manifest(cfg.manifest)
    entries = {e.file_name: e for e in manifest}
    batches, frames = [], []
    for filename in cfg.expected_files():
        entry = entries[filename]
        path = ROOT / "data" / filename
        assert entry.approved and path.stat().st_size == entry.bytes
        with path.open("rb") as source:
            assert hashlib.file_digest(source, "sha256").hexdigest() == entry.sha256
        batches.append(ExpectedBatch(filename, entry.sha256, str(path), pq.read_metadata(path).num_rows))
        frames.append(normalize_stream(spark.read.parquet(str(path)), filename, entry.sha256))

    bronze = reduce(DataFrame.unionByName, frames)
    silver = build_silver(bronze, approved_versions(batches), cfg)
    validation = validate_batches(bronze, silver, expected_batches_df(spark, batches), cfg)
    checks = validation.collect()
    assert len(checks) == len(batches) == 5 and all(row.ok for row in checks), checks
    released = publication_gate(validation)
    gold, monthly = build_gold(silver, released).cache(), build_monthly_trips(silver, released).cache()
    try:
        assert gold.count() == 16_186_282
        gold.createOrReplaceTempView(cfg.gold)
        validation.createOrReplaceTempView(cfg.validation)
        source = source_trips(spark, [batch.path for batch in batches], cfg)
        assert multiset_difference(source, gold) == {"missing": 0, "unexpected": 0, "samples": []}
        monthly.createOrReplaceTempView(cfg.gold_monthly)
        recount = source_monthly_trips(spark, [batch.path for batch in batches], cfg)
        assert multiset_difference(recount, monthly) == {"missing": 0, "unexpected": 0, "samples": []}
        rows = monthly.collect()
        assert len(rows) == 10  # Five months in two channels
        assert sum(row.trips for row in rows) == REFERENCE["period_rows"]
        assert sum(row.trips for row in rows if row.channel == "flex_fare") == REFERENCE["flex_fare_trips"]
        unusable = sum(row.trips_without_passenger_count for row in rows)
        assert unusable == REFERENCE["trips_without_passenger_count"]
        spark.sql("""
            SELECT named_struct('update_id', uid, 'flow_name', flow) AS origin,
                   ts AS timestamp, level, event_type, 'test message' AS message,
                   to_json(named_struct('update_progress', named_struct('state', state),
                                        'flow_progress', named_struct('status', status))) AS details
            FROM VALUES
                ('old', 1, 'ERROR', 'update_progress', 'FAILED', 'old_flow', NULL),
                ('new', 2, 'INFO', 'flow_progress', NULL, 'batch_validation', 'COMPLETED'),
                ('new', 3, 'INFO', 'flow_progress', NULL, '{gold}', 'COMPLETED'),
                ('new', 4, 'INFO', 'flow_progress', NULL, '{gold_monthly}', 'COMPLETED'),
                ('new', 5, 'INFO', 'update_progress', 'COMPLETED', NULL, NULL)
            AS events(uid, ts, level, event_type, state, flow, status)
        """.replace("{gold}", cfg.gold).replace("{gold_monthly}", cfg.gold_monthly)).createOrReplaceTempView(
            cfg.publications
        )
        sql = (ROOT / "validation/diagnose_sdp.sql").read_text(encoding="utf-8")
        timeline = spark.sql(sql.replace("workspace.nyc_taxi.pipeline_events", cfg.publications)).collect()
        assert {row.update_id for row in timeline} == {"new"}
        results, matched, *_ = analyze(
            spark, cfg, ROOT / "analysis/answers.sql", approved_files(cfg, manifest)
        )
        assert len(matched) == 6 and all(matched.values()), matched
        expected = (ROOT / "analysis/answers.md").read_text(encoding="utf-8").splitlines()
        assert [r for r in render_answers(results) if r.startswith("|")] == [
            r for r in expected if r.startswith("|")
        ]
    finally:
        gold.unpersist()
        monthly.unpersist()
        spark.catalog.dropTempView(cfg.gold)
        spark.catalog.dropTempView(cfg.gold_monthly)
        spark.catalog.dropTempView(cfg.validation)
        spark.catalog.dropTempView(cfg.publications)
