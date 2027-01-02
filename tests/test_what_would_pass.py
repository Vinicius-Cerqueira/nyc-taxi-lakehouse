"""Ask the checks of the project about a healthy world and about each fault of faults.py.

Every cell of docs/what-would-pass.md is the answer of a function of the project, run here on the faulty files or
tables. Each check is asked on its own, even when an earlier one would have stopped the job."""

from __future__ import annotations

import json
import os
import uuid
from calendar import monthrange
from dataclasses import replace
from datetime import timedelta
from functools import reduce
from pathlib import Path

import faults
import pytest
from conftest import ON_DATABRICKS, staged
from conftest import TestEnvironment as Environment

from analysis.report import charge_note, coverage_note, indicator_note, load_queries, twice_note
from sdp.completeness import build_daily_volume, quiet_days, undeclared
from sdp.config import PublicationBlocked
from sdp.landing import stage_approved_files, version_path

ROOT = faults.ROOT
MINIMUM = 3  # Trips a day that a provider has before quiet_days looks at it. The real limit is for millions a month.
TABLES = ("gold", "gold_monthly", "published", "published_monthly", "approved_publications", "public", "public_monthly")
TABLES += ("known_gap_months",)
SILENT = {"seen_by": []}
# The rows are few, so compiling and splitting the queries would take most of the time. No answer depends on these.
QUICK = {"spark.sql.shuffle.partitions": "1", "spark.sql.adaptive.enabled": "false", "spark.sql.codegen.wholeStage": "false",
         "spark.sql.codegen.factoryMode": "NO_CODEGEN", "spark.databricks.delta.stats.collect": "false"}  # fmt: skip


class World:
    """The healthy files, what the checks say about them, and what the faults reuse from them."""

    def __init__(self, spark, base: Path):
        self.spark, self.base = spark, base
        self.run, self.environments = uuid.uuid4().hex[:6], []
        self.green = self.volumes("green", self.build("healthy-green", faults.healthy(), "green"))
        self.indicators = {}  # The healthy run makes them from its own months.
        self.healthy = self.observe(faults.Fault("healthy", "source", "", ""))

    # The steps of the pipeline, as test_scenarios.py runs them, with a place for the fault between them

    def environment(self, name: str) -> Environment:
        """A rejection is written to a table of the shared schema. Its name is new in every run, as in test_env."""
        env = Environment(self.base / name, "default", f"{name.replace('-', '_')}_{self.run}")
        self.environments.append(env)
        return env

    def deliver(self, env, files: dict, fault, service: str) -> dict[str, Path]:
        paths = {month: env.source(month, rows, service=service) for month, rows in files[service].items()}
        if fault and fault.parquet:
            fault.parquet(paths[faults.FAULT_MONTH])
        env.write_manifest(paths, service=service)
        return paths

    def load(self, cfg):
        """Read every staged version into Bronze."""
        from pyspark.sql import DataFrame
        from test_scenarios import read_version

        versions = [read_version(self.spark, version_path(cfg.landing, *version)) for version in staged(cfg)]
        return reduce(DataFrame.unionByName, versions).cache()

    def silver(self, cfg, bronze, replaced: list):
        from sdp.approvals import REPLACED, ddl
        from sdp.silver import build_silver

        return build_silver(bronze, self.spark.createDataFrame(replaced, ddl(REPLACED)), cfg.start, cfg.service)

    def build(self, name: str, files: dict, service: str, fault=None):
        """Stage, load and transform the files of one service. Return None when staging stops them."""
        env = self.environment(name)
        cfg = env.config(str(faults.START), str(faults.END), service=service)
        paths = self.deliver(env, files, fault, service)
        if fault and fault.after_approval:
            fault.after_approval(paths[faults.FAULT_MONTH])
        try:
            approved = stage_approved_files(self.spark, cfg)
            if fault and fault.serves_replaced:
                corrected = faults.healthy()
                corrected[service][faults.FAULT_MONTH][0]["total_amount"] += 1
                self.deliver(env, corrected, None, service)
                approved = stage_approved_files(self.spark, cfg)
        except PublicationBlocked:
            return None
        bronze = self.load(cfg)
        rows = [(file.file_name, file.sha256, file.file_rows) for file in approved]
        replaced = [version for version in staged(cfg) if version not in {row[:2] for row in rows}]
        if fault and fault.serves_replaced:
            replaced = [row[:2] for row in rows if faults.FAULT_MONTH in row[0]]
        silver = self.silver(cfg, bronze, replaced)
        if fault and fault.tables:
            bronze, silver = fault.tables(bronze, silver)
        return cfg, rows, bronze, silver.cache()

    def volumes(self, service: str, built) -> list[dict]:
        cfg, _, _, silver = built
        return [{"service": service, **row.asDict()} for row in build_daily_volume(silver, cfg.service).collect()]

    # The checks

    def rules(self, cfg, approved, bronze, silver):
        """Run the validation and the gate that every Gold query has."""
        from sdp.approvals import APPROVALS, ddl
        from sdp.quality import publication_gate, validate_batches

        approvals = self.spark.createDataFrame(approved, ddl(APPROVALS))
        validation = validate_batches(bronze, silver, approvals, cfg.start).cache()
        try:
            publication_gate(silver, validation, approvals).count()
        except Exception as error:
            if "publication blocked" not in str(error):
                raise
            return validation, True
        return validation, False

    def store(self, cfg, silver):
        """Replace both Gold tables, without the gate, so that the later checks can be asked too.

        A cached view takes the place of each table. A write to Delta would double the time of the whole test."""
        from sdp.gold import build_gold, build_monthly_trips

        gate = self.spark.createDataFrame([], "source_file STRING")
        for table, rows in ((cfg.gold, build_gold(silver, gate)), (cfg.gold_monthly, build_monthly_trips(silver, gate))):
            rows.cache().createOrReplaceTempView(table)
        return self.spark.table(cfg.gold), self.spark.table(cfg.gold_monthly)

    def comparison(self, cfg, approved, bronze, silver, validation, gold, gold_monthly):
        """Run the comparison of the acceptance job, and the one that the job of both services makes with DuckDB."""
        from sdp.service_months import count_by_file
        from validation import check_acceptance
        from validation.acceptance import AcceptanceReport
        from validation.recount import differences, recount

        versions = [row[:2] for row in approved]
        published = check_acceptance.Published(cfg, versions, bronze, silver, gold, gold_monthly)
        report = AcceptanceReport()
        check_acceptance.check_rows(self.spark, report, published)
        # One failed check decides the cell, so the other two are asked only while all of them pass.
        if not report.mismatches():
            loaded = check_acceptance.bronze_versions(bronze)
            check_acceptance.check_counts(report, published, loaded, validation.collect())
        if not report.mismatches():
            found = [row.asDict() for row in count_by_file(silver, cfg, versions).collect()]
            expected = recount(published.paths(), cfg.start)
            report.check("Spark and DuckDB count the same records", [], differences(expected, found))
        evidence = json.loads(json.dumps(report.result | {"mismatches": report.mismatches()}, default=str))
        return bool(report.mismatches()), evidence

    def months(self, cfg) -> list[dict]:
        """Ask the monthly Gold table what the report asks it."""
        query = load_queries(ROOT / "analysis/answers.sql")["months"]
        query = query.replace("{gold_monthly}", cfg.gold_monthly)
        query = query.replace("{last_month}", faults.FAULT_MONTH)
        return [row.asDict() for row in self.spark.sql(query).collect()]

    def publisher(self, cfg, evidence: dict):
        """Run the last task of the job, and say whether one of its checks failed."""
        from validation import publish_gold
        from validation.acceptance import AcceptanceReport, ChecksStopped

        def publish(started_at: int) -> bool:
            report = AcceptanceReport()
            try:
                publish_gold.publish(self.spark, report, cfg, evidence, started_at)
            except ChecksStopped:
                pass
            return bool(report.mismatches())

        return publish

    def observe(self, fault) -> dict:
        """Say which checks see the fault, and whether they stop the job or only warn."""
        name = fault.id
        files = faults.healthy()
        if fault.rows:
            fault.rows(files)
        built = self.build(name, files, "yellow", fault)
        if built is None:
            return {"seen_by": [{"check": "staging", "how": "stops"}]}
        cfg, approved, bronze, silver = built
        slug = name.replace("-", "_")
        schema = f"w_{slug}"
        self.spark.sql(f"CREATE SCHEMA {schema} LOCATION '{(self.base / schema).as_uri()}'")
        names = {table: f"{schema}.{table}" for table in TABLES}
        cfg = replace(cfg, **names | {"gold": f"{slug}_gold", "gold_monthly": f"{slug}_gold_monthly"})
        seen, too_late = {}, []

        validation, blocked = self.rules(cfg, approved, bronze, silver)
        seen["rules"] = "stops" if blocked else None
        gold, gold_monthly = self.store(cfg, silver)
        differs, evidence = self.comparison(cfg, approved, bronze, silver, validation, gold, gold_monthly)
        seen["comparison"] = "stops" if differs else None

        months = self.months(cfg)
        notes = [
            *coverage_note(months, cfg.min_passenger_coverage),
            *charge_note(months, cfg.max_charge_change),
            *twice_note(months, cfg.max_recorded_twice),
        ]
        seen["warnings"] = "warns" if notes else None
        if not self.indicators:
            for row in months:
                days = monthrange(*map(int, row["pickup_month"].split("-")))[1]
                self.indicators["yellow", row["pickup_month"]] = row["trips"] / days
        seen["tlc"] = "warns" if indicator_note(months, self.indicators, "yellow") else None

        green = self.green
        if fault.rows:
            green_files = faults.healthy()
            fault.rows(green_files)
            if green_files["green"] != faults.healthy()["green"]:
                green = self.volumes("green", self.build(f"{name}-green", green_files, "green"))
        volumes = self.volumes("yellow", built[:3] + (silver,)) + green
        quiet = quiet_days(volumes, faults.START, faults.END - timedelta(days=1), minimum=MINIMUM)
        seen["other_service"] = "stops" if undeclared(quiet, []) else None

        # After a failed comparison, publish_gold refuses without looking at a table, which would add nothing.
        if not differs:
            publish = self.publisher(cfg, evidence)
            if fault.late_run:
                assert not publish(200)  # The newer run
            elif fault.gold:
                self.store(cfg, fault.gold(bronze, silver)[1])
            seen["publication"] = "stops" if publish(100) else None

        if fault.early_read:
            # Nothing stops the read. The reader has the rows that the comparison refuses only afterwards.
            assert differs and sorted(map(str, self.spark.table(cfg.gold).collect())) != self.healthy_gold
            seen, too_late = {}, ["comparison"]
        if name == "healthy":
            self.healthy_gold = sorted(map(str, gold.collect()))
        self.spark.sql(f"DROP SCHEMA {schema} CASCADE")
        self.spark.catalog.clearCache()
        found = [{"check": check, "how": seen[check]} for check in faults.CHECKS if seen.get(check)]
        return {"seen_by": found} | ({"too_late": too_late} if too_late else {})


@pytest.fixture(scope="module")
def world(spark, tmp_path_factory):
    if ON_DATABRICKS:
        pytest.skip("The page is computed locally")
    before = {name: spark.conf.get(name, None) for name in QUICK}
    for name, value in QUICK.items():
        spark.conf.set(name, value)
    built = World(spark, tmp_path_factory.mktemp("world"))
    yield built
    for table in (table for env in built.environments for table in env.created_tables):
        spark.sql(f"DROP TABLE IF EXISTS {table}")
    for name, value in before.items():
        spark.conf.unset(name) if value is None else spark.conf.set(name, value)
    observed = built.__dict__.get("observed", {})
    if os.environ.get("WRITE_WHAT_WOULD_PASS") and len(observed) == len(faults.FAULTS):
        faults.write(observed)


@pytest.mark.spark
def test_healthy_world_is_silent_everywhere(world):
    assert world.healthy == SILENT


@pytest.mark.spark
@pytest.mark.parametrize("fault", faults.FAULTS, ids=lambda fault: fault.id)
def test_checks_say_what_the_page_says(world, fault):
    observed = world.observe(fault)
    world.__dict__.setdefault("observed", {})[fault.id] = observed
    if os.environ.get("WRITE_WHAT_WOULD_PASS"):
        return
    [written] = [one for one in json.loads(faults.DATA.read_text(encoding="utf-8"))["faults"] if one["id"] == fault.id]
    assert observed == {name: written[name] for name in ("seen_by", "too_late") if name in written}


@pytest.mark.skipif("WRITE_WHAT_WOULD_PASS" in os.environ, reason="The page is being written")
def test_page_has_the_computed_table_and_counts():
    data = json.loads(faults.DATA.read_text(encoding="utf-8"))
    assert data == faults.result({one["id"]: {name: one[name] for name in ("seen_by", "too_late") if name in one}
                                  for one in data["faults"]})  # fmt: skip
    page = faults.PAGE.read_text(encoding="utf-8")
    assert f"{faults.MARKS[0]}\n{faults.matrix(data)}\n{faults.MARKS[1]}" in page
    passing = sum(map(faults.unseen, data["faults"]))
    assert f"{passing} of the {len(data['faults'])} faults pass every check" in page
