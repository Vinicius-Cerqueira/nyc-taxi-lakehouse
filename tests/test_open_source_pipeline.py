"""Refresh the declared graph twice on open-source Spark, with Delta tables and streaming checkpoints.

This is the module that Databricks runs. Auto Loader, serverless and the event log stay untested."""

import json
import os
import re
import shutil
import subprocess
from importlib.metadata import version
from pathlib import Path

import pytest
from conftest import ON_DATABRICKS, trip
from pyspark.sql import functions as F

from analysis.answers import monthly_totals
from sdp.landing import stage_approved_files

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
        settings = json.loads((ROOT / "config/sdp.json").read_text(encoding="utf-8"))
        settings |= {"manifest": cfg.manifest, "landing": cfg.landing}
        settings["window"] = {"start": str(cfg.start), "end": str(cfg.end)}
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
        assert result.returncode == 0, output[-3000:]
        return dict(re.findall(r"Flow spark_catalog\.default\.(\w+) has (\w+)", output))

    run.tables = folder / "spark-warehouse"
    return run


def test_second_refresh_loads_only_the_corrected_file(spark, test_env, refresh):
    cfg = test_env.config("2023-03-01", "2023-05-01")
    mar = test_env.source("2023-03", [trip("2023-03-10 10:00:00", 30.0)])

    def publish(late_charge):
        """Approve April with this charge for a trip of March 31, then refresh."""
        april = [trip("2023-04-10 10:00:00", 40.0), trip("2023-03-31 23:00:00", late_charge)]
        test_env.write_manifest({"2023-03": mar, "2023-04": test_env.source("2023-04", april)})
        stage_approved_files(None, cfg)
        flows = refresh(cfg)
        assert set(flows.values()) == {"COMPLETED"}
        names = ("bronze_trips", "gold_trips", "gold_monthly_trips")
        tables = [spark.read.format("delta").load(str(refresh.tables / name)) for name in names]
        return flows, *tables

    flows, bronze, gold, _ = publish(10.0)
    assert sum(name.startswith("bronze_2023_") for name in flows) == 2
    assert {"silver_trips", "batch_validation", "gold_trips", "gold_monthly_trips"} < set(flows)
    assert bronze.count() == 3
    assert {month: int(total) for month, total in monthly_totals(gold, cfg).items()} == {
        "2023-03": 40,
        "2023-04": 40,
    }

    flows, bronze, gold, monthly = publish(12.0)
    assert sum(name.startswith("bronze_2023_") for name in flows) == 3
    # The checkpoints skip the two files that an earlier refresh loaded. Each version arrives once.
    loads = bronze.groupBy("sha256").agg(F.count("*").alias("rows"), F.countDistinct("ingested_at"))
    assert sorted(tuple(row)[1:] for row in loads.collect()) == [(1, 1), (2, 1), (2, 1)]
    assert sorted((row.pickup_month, row.trips, int(row.total_amount)) for row in monthly.collect()) == [
        ("2023-03", 2, 42),
        ("2023-04", 1, 40),
    ]
    assert gold.count() == 3
