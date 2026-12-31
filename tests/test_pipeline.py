"""Run src/sdp/pipeline.py, the module that connects every layer, against a recording of the pipelines API.

The recorder keeps what the module declares. A local session then answers its reads with batch reads and
with the datasets it declared, so the wiring runs without Databricks. Auto Loader, checkpoints and
refreshes stay untested here."""

import json
import runpy
import sys
import types
from collections import defaultdict
from decimal import Decimal
from functools import reduce
from pathlib import Path

import pyspark
import pytest
from conftest import TestEnvironment as Environment
from conftest import trip

from sdp.bronze import bronze_schema_ddl
from sdp.config import load_config
from sdp.landing import stage_approved_files
from sdp.quality import RULES
from sdp.versions import flow_name, staged_versions

ROOT = Path(__file__).resolve().parents[1]
TABLES = {"bronze_trips", "silver_trips", "batch_validation", "gold_trips", "gold_monthly_trips"}
WINDOW = ("2023-03-01", "2023-05-01")


class RecordedPipeline(types.ModuleType):
    """Stand in for pyspark.pipelines. Refuse a name declared twice, as the runtime does."""

    def __init__(self):
        super().__init__("pyspark.pipelines")
        self.tables, self.flows, self.queries, self.expectations = {}, {}, {}, {}

    def create_streaming_table(self, *, name, **options):
        assert name not in self.tables
        self.tables[name] = options

    def append_flow(self, *, target, name):
        def register(query):
            assert name not in self.flows and target in self.tables
            self.flows[name] = (target, query)
            return query

        return register

    def materialized_view(self, *, name, **options):
        def register(query):
            self.create_streaming_table(name=name, **options)
            self.queries[name] = query
            self.expectations[name] = getattr(query, "expectations", {})
            return query

        return register

    def expect_all_or_fail(self, expectations):
        def attach(query):
            query.expectations = expectations
            return query

        return attach


class LocalSession:
    """Answer the reads of the pipeline module and record which dataset reads which."""

    def __init__(self, spark, settings: dict, pipeline: RecordedPipeline):
        self.pipeline, self.reading, self.sources = pipeline, [], defaultdict(set)
        self.conf = types.SimpleNamespace(get=settings.__getitem__)
        self.read = types.SimpleNamespace(table=self.dataset)
        self.readStream = types.SimpleNamespace(format=lambda source: CloudFiles(spark, source))
        self.createDataFrame = spark.createDataFrame if spark else None

    def dataset(self, name):
        if self.reading:
            self.sources[self.reading[-1]].add(name)
        self.reading.append(name)
        try:
            if name in self.pipeline.queries:
                return self.pipeline.queries[name]()
            flows = [query() for target, query in self.pipeline.flows.values() if target == name]
            return reduce(lambda a, b: a.unionByName(b), flows)
        finally:
            self.reading.pop()


class CloudFiles:
    """Read an Auto Loader source as a batch, and insist on the options that select one file version."""

    def __init__(self, spark, source):
        assert source == "cloudFiles"
        self.spark, self.options = spark, {}

    def option(self, key, value):
        self.options[key] = value
        return self

    def load(self, directory):
        assert self.options["cloudFiles.format"] == "parquet"
        [path] = Path(directory).glob(self.options["pathGlobFilter"])
        return self.spark.read.parquet(str(path))


@pytest.fixture
def declare(monkeypatch, tmp_path):
    """Run the pipeline module with the tables of config/sdp.json and a temporary landing."""

    def run(env, landing, spark=None):
        settings = json.loads((ROOT / "config/sdp.json").read_text(encoding="utf-8"))
        settings |= {"manifest": str(env.manifest), "landing": landing}
        settings["window"] = dict(zip(("start", "end"), WINDOW, strict=True))
        config = tmp_path / "sdp.json"
        config.write_text(json.dumps(settings), encoding="utf-8")
        pipeline = RecordedPipeline()
        conf = {"taxi.root": str(ROOT), "taxi.config": str(config), "taxi.schema": "lab.dev_ana_nyc_taxi"}
        session = LocalSession(spark, conf, pipeline)
        with monkeypatch.context() as patch:
            patch.setattr(pyspark, "pipelines", pipeline, raising=False)
            patch.setitem(sys.modules, "pyspark.pipelines", pipeline)
            patch.setattr("pyspark.sql.SparkSession.getActiveSession", lambda: session)
            runpy.run_path(str(ROOT / "src/sdp/pipeline.py"))
        return pipeline, session, load_config(config)

    return run


def stage_corrected_april(env) -> str:
    """Stage March and April, then an approved correction of April. Landing keeps three versions."""
    cfg = env.config(*WINDOW)
    mar = env.source("2023-03", [trip("2023-03-10 10:00:00", 30.0)])
    for late_charge in (10.0, 12.0):
        april = [trip("2023-04-10 10:00:00", 40.0), trip("2023-03-31 23:00:00", late_charge)]
        apr = env.source("2023-04", april)
        env.write_manifest({"2023-03": mar, "2023-04": apr})
        stage_approved_files(None, cfg)
    return cfg.landing


def test_module_declares_one_flow_per_staged_version_and_the_checked_tables(declare, tmp_path):
    env = Environment(tmp_path / "env", "default", "local")
    pipeline, _, cfg = declare(env, stage_corrected_april(env))
    assert set(pipeline.tables) == TABLES

    versions = staged_versions(cfg)
    assert len(versions) == 3
    assert {name: target for name, (target, _) in pipeline.flows.items()} == {
        flow_name(version): "bronze_trips" for version in versions
    }
    bronze = pipeline.tables["bronze_trips"]
    assert bronze["schema"] == bronze_schema_ddl()
    assert bronze["table_properties"]["delta.appendOnly"] == "true"
    assert bronze["table_properties"]["pipelines.reset.allowed"] == "false"

    # Only the validation view carries expectations. Both Gold tables fail inside their own query.
    assert set(pipeline.expectations.pop("batch_validation")) == set(RULES)
    assert not any(pipeline.expectations.values())


@pytest.mark.spark
def test_module_connects_the_layers_and_publishes_the_correction(spark, test_env, declare):
    pipeline, session, _ = declare(test_env, stage_corrected_april(test_env), spark)
    gold = session.dataset("gold_trips")
    assert sorted(row["total_amount"] for row in gold.collect()) == [12.0, 30.0, 40.0]
    monthly = session.dataset("gold_monthly_trips")
    assert sorted(tuple(row) for row in monthly.collect()) == [
        ("2023-03", "other", 2, Decimal("42"), 0),
        ("2023-04", "other", 1, Decimal("40"), 0),
    ]
    rules = pipeline.expectations["batch_validation"].values()
    checks = session.dataset("batch_validation").selectExpr(*rules)
    assert [set(row) for row in checks.collect()] == [{True}, {True}]  # One row per approved version
    assert session.dataset("bronze_trips").count() == 5  # Both April versions stay in Bronze.
    # Gold never reads batch_validation, which can keep an older result after a failure.
    layers = {"bronze_trips", "silver_trips"}
    assert session.sources == {
        "silver_trips": {"bronze_trips"},
        "batch_validation": layers,
        "gold_trips": layers,
        "gold_monthly_trips": layers,
    }


@pytest.mark.spark
def test_module_blocks_both_gold_tables_for_a_version_that_was_not_staged(spark, test_env, declare):
    landing = stage_corrected_april(test_env)
    april = test_env.source("2023-04", [trip("2023-04-10 10:00:00", 99.0)])
    march = april.with_name("yellow_tripdata_2023-03.parquet")
    test_env.write_manifest({"2023-03": march, "2023-04": april})
    pipeline, session, _ = declare(test_env, landing, spark)
    broken = pipeline.expectations["batch_validation"]["batch_in_bronze"]
    assert session.dataset("batch_validation").where(f"NOT ({broken})").count() == 1
    for table in ("gold_trips", "gold_monthly_trips"):
        with pytest.raises(Exception, match="publication blocked by validation.*2023-04"):
            session.dataset(table).collect()
