"""Refresh the declared graph twice on open-source Spark, with Delta tables and streaming checkpoints.

This is the module that Databricks runs. Auto Loader, serverless and the event log stay untested."""

import json
import os
import re
import shutil
import subprocess
from dataclasses import replace
from datetime import date
from importlib.metadata import version
from pathlib import Path

import pytest
from conftest import ON_DATABRICKS, green_trip, trip
from pyspark.sql import functions as F

from sdp.approvals import publish_approvals
from sdp.contracts import CONTRACTS
from sdp.landing import stage_approved_files
from sdp.services import GREEN

pytestmark = pytest.mark.spark
pytest.importorskip("grpc", reason="Install the pipelines extra to run spark-pipelines")
if ON_DATABRICKS:
    pytest.skip("Databricks runs the managed version in test_sdp.py", allow_module_level=True)
ROOT = Path(__file__).resolve().parents[1]
DELTA = {
    "spark.jars.packages": f"io.delta:delta-spark_{version('pyspark')[:3]}_2.13:{version('delta-spark')}",
    "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
    "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
    "spark.sql.sources.default": "delta",
    "spark.sql.catalogImplementation": "hive",  # Keep the tables between the two refreshes.
    "spark.databricks.delta.snapshotPartitions": "2",
    "spark.sql.shuffle.partitions": "2",
    "spark.ui.enabled": "false",
}


@pytest.fixture
def refresh(test_env, tmp_path):
    """Run one pipeline update in its own process, as the job does after staging."""
    folder = tmp_path / "pipeline"
    (folder / "libraries").mkdir(parents=True)
    shutil.copy(ROOT / "tests/open_source_pipeline.py", folder / "libraries")
    # spark-pipelines ignored these settings when they came as --conf options, so write them to a file.
    # Keep what this computer already configures, such as the folder of the downloaded libraries.
    (folder / "conf").mkdir()
    if current := os.environ.get("SPARK_CONF_DIR"):
        shutil.copytree(current, folder / "conf", dirs_exist_ok=True)
    with (folder / "conf/spark-defaults.conf").open("a", encoding="utf-8") as defaults:
        defaults.writelines(f"\n{key} {value}" for key, value in DELTA.items())

    def run(cfg) -> dict[str, str]:
        name = "green.json" if cfg.service is GREEN else "sdp.json"
        settings = json.loads((ROOT / "config" / name).read_text(encoding="utf-8"))
        settings |= {"manifest": cfg.manifest, "landing": cfg.landing}
        settings["window"] = {"start": str(cfg.start), "end": str(cfg.end)}
        settings["tables"] |= {"approvals": cfg.approvals, "replaced": cfg.replaced}
        (folder / "sdp.json").write_text(json.dumps(settings), encoding="utf-8")
        spec = {
            "name": "local",
            "catalog": "spark_catalog",
            "database": "default",
            "storage": (folder / "checkpoints").as_uri(),
            "libraries": [{"glob": {"include": "libraries/**"}}],
            "configuration": {
                "taxi.root": str(ROOT),
                "taxi.config": str(folder / "sdp.json"),
                "taxi.schema": "spark_catalog.default",
            },
        }
        (folder / "spark-pipeline.yml").write_text(json.dumps(spec), encoding="utf-8")  # JSON is valid YAML.
        for _ in range(3):
            result = subprocess.run(
                ["spark-pipelines", "--remote", "local[2]", "run", "--spec", "spark-pipeline.yml"],
                cwd=folder,
                # SPARK_TESTING makes Spark Connect take a free port. Its default, 15002, may be in use.
                env=os.environ | {"SPARK_CONF_DIR": str(folder / "conf"), "SPARK_TESTING": "1"},
                check=False,
                capture_output=True,
                encoding="utf-8",
                timeout=900,
            )
            output = result.stderr + result.stdout
            if result.returncode == 0:
                break
            # This engine can start the validation before Silver is new. Gold must then refuse to publish.
            assert "publication blocked" in output or "failed expectation" in output, output[-3000:]
        assert result.returncode == 0, output[-3000:]
        return dict(re.findall(r"Flow spark_catalog\.default\.(\w+) has (\w+)", output))

    run.tables = folder / "spark-warehouse"
    return run


def test_second_refresh_loads_only_the_new_files(spark, test_env, refresh, tmp_path):
    """Correct February and add January 2025, which has another schema. Nothing else may be read again."""
    # The test and the pipeline have different catalogs, so they share these tables by their paths.
    shared = {name: f"delta.`{tmp_path}/{name}`" for name in ("approvals", "replaced")}
    cfg = replace(test_env.config("2024-12-01", "2025-01-01"), **shared)
    december = [trip("2024-12-10 10:00:00", 30.0), trip("2025-01-01 00:00:10", 7.0)]
    files = {"2024-12": test_env.source("2024-12", december)}

    def publish(cfg):
        test_env.write_manifest(files)
        changed = publish_approvals(spark, cfg, stage_approved_files(None, cfg))
        flows = refresh(cfg)
        assert set(flows.values()) == {"COMPLETED"}
        names = ("bronze_trips", "gold_trips", "gold_monthly_trips", "daily_volume")
        tables = [spark.read.format("delta").load(str(refresh.tables / name)) for name in names]
        return changed, flows, *tables

    changed, flows, bronze, gold, _, daily = publish(cfg)
    assert changed == 1
    assert sum(name.startswith("bronze_from_") for name in flows) == len(CONTRACTS)
    assert {"silver_trips", "batch_validation", "daily_volume", "gold_trips", "gold_monthly_trips"} < set(flows)
    assert bronze.count() == 2 and gold.count() == 2
    assert sorted((row.pickup_day, row.records) for row in daily.collect()) == [(date(2024, 12, 10), 1), (date(2025, 1, 1), 1)]

    files["2024-12"] = test_env.source("2024-12", [december[0] | {"total_amount": 32.0}, december[1]])
    january = trip("2025-01-10 10:00:00", 5.0) | {"cbd_congestion_fee": 0.75}
    files["2025-01"] = test_env.source("2025-01", [january])
    changed, flows, bronze, gold, monthly, daily = publish(replace(cfg, end=date(2025, 2, 1)))
    assert changed == 2
    assert sum(name.startswith("bronze_from_") for name in flows) == len(CONTRACTS)
    # The checkpoints skip the file that the first refresh loaded. Each version arrives once.
    loads = bronze.groupBy("sha256").agg(F.count("*").alias("rows"), F.countDistinct("ingested_at"))
    assert sorted(tuple(row)[1:] for row in loads.collect()) == [(1, 1), (2, 1), (2, 1)]
    assert sorted((row.pickup_month, row.trips, int(row.total_amount)) for row in monthly.collect()) == [
        ("2024-12", 1, 32),
        ("2025-01", 2, 12),  # One of them came in the December file.
    ]
    assert gold.count() == 3
    assert {(row.pickup_day, row.records) for row in daily.collect()} == {
        (day, 1) for day in (date(2024, 12, 10), date(2025, 1, 1), date(2025, 1, 10))  # The replaced file does not count.
    }


def test_green_files_run_through_the_same_module(spark, test_env, refresh, tmp_path):
    """A file of the oldest schema, where ehail_fee has the null type, and one with the sender of each request."""
    shared = {name: f"delta.`{tmp_path}/{name}`" for name in ("approvals", "replaced")}
    cfg = replace(test_env.config("2022-12-01", "2023-02-01", service="green"), **shared)
    rows = {month: [green_trip(f"{month}-10 10:00:00", 9.0, trip_type=2)] for month in ("2022-12", "2023-01")}
    files = {month: test_env.source(month, trips, service="green") for month, trips in rows.items()}
    test_env.write_manifest(files, service="green")
    assert publish_approvals(spark, cfg, stage_approved_files(None, cfg)) == 2
    flows = refresh(cfg)
    assert set(flows.values()) == {"COMPLETED"}
    assert sum(name.startswith("bronze_from_green_") for name in flows) == len(GREEN.contracts)
    views = set(flows) - {name for name in flows if name.startswith("bronze_from_")}
    assert views == {"silver_trips", "batch_validation", "daily_volume"}
    silver = spark.read.format("delta").load(str(refresh.tables / "silver_trips"))
    assert sorted(tuple(row) for row in silver.select("trip_type", "ehail_fee", "total_amount").collect()) == [(2, None, 9.0)] * 2
