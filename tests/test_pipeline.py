"""Run src/sdp/pipeline.py, the module that connects every layer, against a recording of the pipelines API.

The recorder keeps what the module declares. A local session then answers its reads with batch reads and
with the datasets it declared, so the wiring runs without Databricks. Auto Loader, checkpoints and
refreshes stay untested here."""

import glob
import json
import runpy
import sys
import types
from collections import defaultdict
from datetime import date
from decimal import Decimal
from functools import reduce
from pathlib import Path

import pyspark
import pytest
from conftest import TestEnvironment as Environment
from conftest import green_trip, staged, trip

from sdp.approvals import APPROVALS, REPLACED, ddl
from sdp.bronze import RESCUED_COLUMN, bronze_schema_ddl
from sdp.contracts import CONTRACTS
from sdp.landing import stage_approved_files
from sdp.quality import RULES
from sdp.services import GREEN

ROOT = Path(__file__).resolve().parents[1]
APPROVED, REPLACED_FILES = (f"lab.dev_ana_nyc_yellow_taxi.{t}" for t in ("approved_files", "replaced_files"))
TABLES = {"bronze_trips", "silver_trips", "batch_validation", "daily_volume", "gold_trips", "gold_monthly_trips"}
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

    def __init__(self, spark, settings: dict, pipeline: RecordedPipeline, approved: list, replaced: list):
        self.pipeline, self.reading, self.sources = pipeline, [], defaultdict(set)
        self.conf = types.SimpleNamespace(get=settings.__getitem__)
        self.read = types.SimpleNamespace(table=self.dataset)
        self.readStream = types.SimpleNamespace(format=lambda source: CloudFiles(spark, source))
        self.tables = {
            APPROVED: lambda: spark.createDataFrame(approved, ddl(APPROVALS)),
            REPLACED_FILES: lambda: spark.createDataFrame(replaced, ddl(REPLACED)),
        }

    def dataset(self, name):
        if self.reading:
            self.sources[self.reading[-1]].add(name)
        if name in self.tables:
            return self.tables[name]()
        self.reading.append(name)
        try:
            if name in self.pipeline.queries:
                return self.pipeline.queries[name]()
            flows = [query() for target, query in self.pipeline.flows.values() if target == name]
            return reduce(lambda a, b: a.unionByName(b), flows)
        finally:
            self.reading.pop()


class CloudFiles:
    """Read an Auto Loader source as a batch, and insist on the approved schema."""

    def __init__(self, spark, source):
        assert source == "cloudFiles"
        self.spark, self.options = spark, {}

    def option(self, key, value):
        self.options[key] = value
        return self

    def schema(self, ddl):
        self.ddl = ddl
        return self

    def load(self, pattern):
        assert self.options == {"cloudFiles.format": "parquet", "rescuedDataColumn": RESCUED_COLUMN}
        folder = Path(pattern.removesuffix("/*/*"))
        if not glob.glob(f"{pattern}/*.parquet"):  # A contract without files yet
            pattern = str(folder.parent / "_empty" / folder.name)
            self.spark.createDataFrame([], self.ddl).write.mode("ignore").parquet(pattern)
        return self.spark.read.schema(self.ddl).parquet(pattern).selectExpr(
            "*", f"CAST(NULL AS STRING) AS {RESCUED_COLUMN}"
        )


@pytest.fixture
def declare(monkeypatch, tmp_path):
    """Run the pipeline module with the tables of a service, a temporary landing and its approvals."""

    def run(env, landing, approved, replaced, spark=None, settings="sdp.json"):
        settings = json.loads((ROOT / "config" / settings).read_text(encoding="utf-8"))
        settings |= {"manifest": str(env.manifest), "landing": landing}
        settings["window"] = dict(zip(("start", "end"), WINDOW, strict=True))
        config = tmp_path / "sdp.json"
        config.write_text(json.dumps(settings), encoding="utf-8")
        pipeline = RecordedPipeline()
        conf = {"taxi.root": str(ROOT), "taxi.config": str(config), "taxi.schema": "lab.dev_ana_nyc_yellow_taxi"}
        session = LocalSession(spark, conf, pipeline, approved, replaced)
        with monkeypatch.context() as patch:
            patch.setattr(pyspark, "pipelines", pipeline, raising=False)
            patch.setitem(sys.modules, "pyspark.pipelines", pipeline)
            patch.setattr("pyspark.sql.SparkSession.getActiveSession", lambda: session)
            runpy.run_path(str(ROOT / "src/sdp/pipeline.py"))
        return pipeline, session

    return run


def stage_corrected_april(env) -> tuple[str, list[tuple], list[tuple]]:
    """Stage March and April, then an approved correction of April. Landing keeps three versions."""
    cfg = env.config(*WINDOW)
    mar = env.source("2023-03", [trip("2023-03-10 10:00:00", 30.0)])
    for late_charge in (10.0, 12.0):
        april = [trip("2023-04-10 10:00:00", 40.0), trip("2023-03-31 23:00:00", late_charge)]
        apr = env.source("2023-04", april)
        env.write_manifest({"2023-03": mar, "2023-04": apr})
        files = stage_approved_files(None, cfg)
    approved = [(file.file_name, file.sha256, file.file_rows) for file in files]
    replaced = [version for version in staged(cfg) if version not in {row[:2] for row in approved}]
    assert len(approved) == 2 and len(replaced) == 1
    return cfg.landing, approved, replaced


def test_module_declares_one_flow_per_contract_and_the_checked_tables(declare, tmp_path):
    """The number of streams follows the schemas, not the files."""
    env = Environment(tmp_path / "env", "default", "local")
    pipeline, _ = declare(env, *stage_corrected_april(env))
    assert set(pipeline.tables) == TABLES

    assert {target for target, _ in pipeline.flows.values()} == {"bronze_trips"}
    flows = [name.rsplit("_", 1)[0] for name in pipeline.flows]
    assert flows == [f"bronze_from_{c.first_month.replace('-', '_')}" for c in CONTRACTS]
    again, _ = declare(env, *stage_corrected_april(env))
    assert set(again.flows) == set(pipeline.flows)  # A stable name keeps the checkpoint.

    bronze = pipeline.tables["bronze_trips"]
    assert bronze["schema"] == bronze_schema_ddl()
    assert bronze["table_properties"]["delta.appendOnly"] == "true"
    assert bronze["table_properties"]["pipelines.reset.allowed"] == "false"
    # Without row tracking in its sources, a view has to read everything again.
    for source in ("bronze_trips", "silver_trips"):
        assert pipeline.tables[source]["table_properties"]["delta.enableRowTracking"] == "true"
    for view in ("batch_validation", "daily_volume", "gold_trips", "gold_monthly_trips"):
        assert pipeline.tables[view]["refresh_policy"] == "incremental"

    # Only the validation view carries expectations. Both Gold tables fail inside their own query. A day that the source
    # lost must not stop the pipeline, because the source may never restore it.
    assert set(pipeline.expectations.pop("batch_validation")) == set(RULES)
    assert not any(pipeline.expectations.values())


def test_deployed_streams_keep_their_names(declare, tmp_path):
    """Databricks keeps one checkpoint per name. Under another name, a stream would load every file again.

    The last part is the start of the SHA-256 of the folder. These names were not computed with the project."""
    env = Environment(tmp_path / "env", "default", "local")
    pipeline, _ = declare(env, "/Volumes/workspace/dev_ana_nyc_yellow_taxi/landing", [], [])
    assert list(pipeline.flows) == [
        "bronze_from_2022_12_5c232256",
        "bronze_from_2023_02_794a5a26",
        "bronze_from_2025_01_bfdc325c",
        "bronze_from_2026_06_411c0406",
    ]


def stage_green_april(env) -> tuple[str, list[tuple], list[tuple]]:
    cfg = env.config(*WINDOW, service="green")
    files = {month: env.source(month, [green_trip(f"{month}-10 10:00:00", 9.0)], service="green") for month in ("2023-03", "2023-04")}
    env.write_manifest(files, service="green")
    return cfg.landing, [(f.file_name, f.sha256, f.file_rows) for f in stage_approved_files(None, cfg)], []


def test_green_settings_declare_their_own_streams_and_no_gold(declare, tmp_path):
    """The same module runs both pipelines. Green has no public table until someone decides what it promises."""
    env = Environment(tmp_path / "env", "default", "local")
    yellow, _ = declare(env, *stage_corrected_april(env))
    green, _ = declare(env, *stage_green_april(env), settings="green.json")
    assert set(green.tables) == {"bronze_trips", "silver_trips", "batch_validation", "daily_volume"}
    assert green.tables["bronze_trips"]["schema"] == bronze_schema_ddl(GREEN) != yellow.tables["bronze_trips"]["schema"]
    assert [name.rsplit("_", 1)[0] for name in green.flows] == [
        f"bronze_from_green_{contract.first_month.replace('-', '_')}" for contract in GREEN.contracts
    ]
    assert not set(green.flows) & set(yellow.flows)  # Another name is another checkpoint, even in one pipeline.


@pytest.mark.spark
def test_module_loads_green_files_up_to_the_validation(spark, test_env, declare):
    pipeline, session = declare(test_env, *stage_green_april(test_env), spark, settings="green.json")
    silver = session.dataset("silver_trips")
    assert silver.where("lpep_pickup_datetime IS NOT NULL AND payment_type = 1").count() == 2
    checks = session.dataset("batch_validation").selectExpr(*pipeline.expectations["batch_validation"].values())
    assert [set(row) for row in checks.collect()] == [{True}, {True}]
    days = [(date(2023, 3, 10), 2, "other", 1), (date(2023, 4, 10), 2, "other", 1)]
    assert sorted(tuple(row) for row in session.dataset("daily_volume").collect()) == days


@pytest.mark.spark
def test_module_connects_the_layers_and_publishes_the_correction(spark, test_env, declare):
    pipeline, session = declare(test_env, *stage_corrected_april(test_env), spark)
    gold = session.dataset("gold_trips")
    assert sorted(row["total_amount"] for row in gold.collect()) == [12.0, 30.0, 40.0]
    monthly = session.dataset("gold_monthly_trips")
    assert sorted(tuple(row) for row in monthly.collect()) == [
        ("2023-03", "other", 2, 2, Decimal("42"), 2, 2, 1, 0, 0),  # One March trip came in the April file.
        ("2023-04", "other", 1, 1, Decimal("40"), 1, 1, 0, 0, 0),
    ]
    rules = pipeline.expectations["batch_validation"].values()
    checks = session.dataset("batch_validation").selectExpr(*rules)
    assert [set(row) for row in checks.collect()] == [{True}, {True}]  # One row per approved version
    assert session.dataset("bronze_trips").count() == 5  # Both April versions stay in Bronze.
    daily = session.dataset("daily_volume").collect()  # And only the corrected one counts.
    assert sorted(tuple(row) for row in daily) == [
        (day, 1, "other", 1) for day in (date(2023, 3, 10), date(2023, 3, 31), date(2023, 4, 10))
    ]
    # Every source is a table, because Databricks refreshes everything when one of them is not. Gold reads the
    # verdict and not Bronze, which only the validation has to read.
    gold_sources = {"silver_trips", "batch_validation", APPROVED}
    assert session.sources == {
        "silver_trips": {"bronze_trips", REPLACED_FILES},  # A new month changes no row of the second table.
        "batch_validation": {"bronze_trips", "silver_trips", APPROVED},
        "daily_volume": {"silver_trips"},
        "gold_trips": gold_sources,
        "gold_monthly_trips": gold_sources,
    }


@pytest.mark.spark
def test_module_blocks_both_gold_tables_for_a_version_that_is_not_in_bronze(spark, test_env, declare):
    landing, (march, (april, _, rows)), replaced = stage_corrected_april(test_env)
    pipeline, session = declare(test_env, landing, [march, (april, "0" * 64, rows)], replaced, spark)
    broken = pipeline.expectations["batch_validation"]["batch_in_bronze"]
    assert session.dataset("batch_validation").where(f"NOT ({broken})").count() == 1
    for table in ("gold_trips", "gold_monthly_trips"):
        with pytest.raises(Exception, match="publication blocked: .*2023-04"):
            session.dataset(table).collect()
