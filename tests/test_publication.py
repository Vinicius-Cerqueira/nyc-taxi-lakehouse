"""Publish Gold behind one approval: what a reader gets while versions come, fail, end late and go back.

The tables, the views and the job are real, in local Delta, and so is the JSON of the comparison with the files. The
files go through the transformations of the pipeline without its checks, and replacing the Gold tables stands in for a
refresh."""

from __future__ import annotations

import json
import shutil
from dataclasses import replace
from decimal import Decimal
from functools import reduce
from pathlib import Path

import pytest
from conftest import trip
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from sdp.approvals import REPLACED, ddl
from sdp.bronze import RESCUED_COLUMN, normalize
from sdp.config import approved_files, load_manifest
from sdp.contracts import contract_for
from sdp.gold import build_gold, build_monthly_trips
from sdp.landing import version_path
from sdp.silver import build_silver
from validation import check_acceptance, publish_gold
from validation.acceptance import AcceptanceReport

pytestmark = pytest.mark.spark
ROOT = Path(__file__).resolve().parents[1]
TABLES = ("gold", "gold_monthly", "published", "published_monthly", "approved_publications", "public", "public_monthly")
EIGHT, NINE, LATE = (trip(f"2023-04-10 0{hour}:00:00", 10.0) for hour in (8, 9, 7))
A, B, C, D = [EIGHT, NINE], [EIGHT, NINE, LATE], [EIGHT], [NINE]
COPIED = "copied trips = trips of the approved files"


@pytest.fixture
def lake(spark, test_env):
    """Give the yellow tables a schema of their own, and refresh Gold from files as the pipeline does."""
    catalog = test_env.schema.rpartition(".")[0]
    schema = f"{catalog + '.' if catalog else ''}t{test_env.suffix}_publication"
    spark.sql(f"CREATE SCHEMA {schema}")
    cfg = replace(test_env.config("2023-04-01", "2023-05-01"), **{name: f"{schema}.{name}" for name in TABLES})

    def refresh(rows: list[dict], damage=None) -> dict:
        """Approve a file with these trips, build Gold and return the JSON of its comparison with the file.

        damage changes Gold after the comparison."""
        path = test_env.source("2023-04", rows)
        test_env.write_manifest({"2023-04": path})
        [version] = approved = approved_files(cfg, load_manifest(cfg.manifest))
        stored = Path(version_path(cfg.landing, *version))
        stored.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(path, stored)
        files = spark.read.schema(contract_for(path.name).ddl).parquet(str(stored))
        bronze = normalize(files.withColumn(RESCUED_COLUMN, F.lit(None).cast("string")), contract_for(path.name))
        silver = build_silver(bronze, spark.createDataFrame([], ddl(REPLACED)), cfg.start)
        gate = spark.createDataFrame([], "source_file STRING")

        def store(trips: DataFrame) -> None:
            for table, gold in ((cfg.gold, build_gold(trips, gate)), (cfg.gold_monthly, build_monthly_trips(trips, gate))):
                gold.write.format("delta").mode("overwrite").saveAsTable(table)

        store(silver)
        report, saved = AcceptanceReport(), test_env.base / "comparison.json"
        tables = (spark.table(table) for table in (cfg.gold, cfg.gold_monthly))
        check_acceptance.check_rows(spark, report, check_acceptance.Published(cfg, approved, bronze, silver, *tables))
        report.finish(str(saved))
        if damage:
            store(damage(silver))
        return json.loads(saved.read_text(encoding="utf-8"))

    yield cfg, refresh
    spark.sql(f"DROP SCHEMA {schema} CASCADE")


@pytest.fixture
def run(test_env, lake):
    """Run the last task of the job, and return the names of the checks that failed."""
    cfg, _ = lake
    settings = {name: getattr(cfg, name) for name in ("manifest", "landing")}
    names = (*TABLES, "approvals", "replaced", "bronze", "silver", "publications", "rejections")
    settings |= {"tables": {name: getattr(cfg, name) for name in names}, "window": {"start": "2023-04-01", "end": "2023-05-01"}}
    config, proof, output = (test_env.base / name for name in ("gold.json", "acceptance.json", "publication.json"))
    config.write_text(json.dumps(settings), encoding="utf-8")

    def publish(started_at: int, evidence: dict | None = None, *options: str) -> list[str]:
        arguments = ["--root", str(ROOT), "--config", str(config), "--started-at", str(started_at), "--output", str(output)]
        if evidence is not None:
            proof.write_text(json.dumps(evidence), encoding="utf-8")
            arguments += ["--evidence", str(proof)]
        try:
            publish_gold.main([*arguments, *options])
        except SystemExit as error:
            assert str(error).startswith("mismatched criteria")
        return json.loads(output.read_text(encoding="utf-8"))["mismatches"]

    return publish


@pytest.fixture
def reader(spark, lake):
    """Query both public views, as a consumer does, and return their trips, totals and publication numbers."""
    cfg, _ = lake

    def query(publication: int | None = None) -> tuple[list[int], dict[str, tuple], set[int]]:
        suffix, which = ("", "true") if publication is None else ("_by_publication", f"publication = {publication}")
        trips = spark.sql(f"SELECT * FROM {cfg.public}{suffix} WHERE {which}")
        months = spark.sql(f"SELECT * FROM {cfg.public_monthly}{suffix} WHERE {which}")
        hours = sorted(row[0] for row in trips.select(F.hour("tpep_pickup_datetime")).collect())
        totals = {row["pickup_month"]: (row["trips"], int(row["total_amount"])) for row in months.collect()}
        numbers = reduce(DataFrame.unionByName, [view.select("publication") for view in (trips, months)]).distinct()
        return hours, totals, {row[0] for row in numbers.collect()}

    return query


def last_commit(spark, table: str) -> int:
    return spark.sql(f"DESCRIBE HISTORY {table}").first()["version"]


def lose_one_and_repeat_another(silver: DataFrame) -> DataFrame:
    """The trip of nine is gone, and the one of eight is there twice. Count and total stay the same."""
    hour = F.hour("tpep_pickup_datetime")
    return silver.where(hour != 9).unionByName(silver.where(hour == 8))


def test_readers_keep_the_last_approved_gold_whole(spark, test_env, lake, run, reader):
    cfg, refresh = lake
    is_a, is_b = ([8, 9], {"2023-04": (2, 20)}), ([7, 8, 9], {"2023-04": (3, 30)})

    def saved() -> dict:
        return json.loads((test_env.base / "publication.json").read_text(encoding="utf-8"))["details"]

    # First load. The comparison failed, so nothing is copied and no view exists.
    good_a = refresh(A)
    assert run(100, good_a | {"mismatches": ["Gold trips = trips of the approved files"]}) == [
        "the comparison with the files found no difference"
    ]
    assert not spark.catalog.tableExists(cfg.public)

    assert run(110, good_a) == []
    assert reader() == (*is_a, {110})
    assert saved()["publication"] == {"number": 110, "copied": True, "trips": 2, "months": 1, "monthly_rows": 1}

    # Gold becomes a wrong B after the comparison. The copies show it, and both views stay on A.
    good_b = refresh(B, lose_one_and_repeat_another)
    assert run(200, good_b) == [COPIED]
    assert spark.table(cfg.published).where("publication = 200").count() == 3  # The candidate is there. No view shows it.
    assert reader() == (*is_a, {110})
    assert run(210, None, "--approve", "200") == ["publication 200 was approved before"]  # And nobody can approve it.

    # B is corrected and appears whole, the detail and the total with one number.
    assert run(300, refresh(B)) == []
    assert reader() == (*is_b, {300})

    # A run that started before B and ends after it.
    assert run(250, refresh(A)) == ["this run is the newest approval"]
    assert reader() == (*is_b, {300})

    # Somebody goes back to A. No trip is copied again, and a reader who started with B can finish with B.
    copies = last_commit(spark, cfg.published)
    assert run(400, None, "--approve", "110") == []
    assert reader() == (*is_a, {110}) and reader(publication=300) == (*is_b, {300})
    assert last_commit(spark, cfg.published) == copies
    # The log says what was done, and not who did it. Delta keeps the account of every commit.
    reasons = [row["reason"] for row in spark.table(cfg.approved_publications).orderBy("approved_at").collect()]
    assert reasons == ["compared with the files", "compared with the files", "approved again by its number"]

    # Three publications stay. The fourth one in the order of the approvals goes, and it cannot be approved any more.
    for number, trips in ((500, C), (600, D)):
        assert run(number, refresh(trips)) == []
    assert saved()["publications that can be approved again"] == [600, 500, 110]
    assert {row[0] for row in spark.table(cfg.published).select("publication").distinct().collect()} == {110, 500, 600}
    assert run(700, None, "--approve", "300") == ["the trips of publication 300 are still there"]
    assert reader() == ([9], {"2023-04": (1, 10)}, {600})


def test_an_approved_publication_never_changes(lake, run, reader):
    """Somebody repairs a run after its approval. It keeps its number, and Gold can have other rows by then."""
    _, refresh = lake
    good, is_a = refresh(A), ([8, 9], {"2023-04": (2, 20)}, {100})
    assert run(100, good) == []
    refresh(A, lose_one_and_repeat_another)
    repaired = run(100, good)
    assert reader() == is_a and repaired == []
    # With another file by then, the repair fails. The new file needs a run of its own.
    repaired = run(100, refresh(B))
    assert reader() == is_a and repaired == [COPIED]


def test_the_same_files_again_confirm_the_publication_and_copy_nothing(spark, test_env, lake, run, reader):
    """Most runs find nothing new. If each one left another copy, three of them would push out the last other version."""
    cfg, refresh = lake
    good, is_a = refresh(A), ([8, 9], {"2023-04": (2, 20)}, {100})
    assert run(100, good) == []
    copies = last_commit(spark, cfg.published)
    assert run(200, good) == [] and reader() == is_a
    assert last_commit(spark, cfg.published) == copies
    details = json.loads((test_env.base / "publication.json").read_text(encoding="utf-8"))["details"]
    assert details["publication"] == {"number": 100, "copied": False, "trips": 2, "months": 1, "monthly_rows": 1}
    # The confirmation counts. A run that started before it and ends now is late.
    assert run(150, refresh(B)) == ["this run is the newest approval"] and reader() == is_a


def test_the_message_names_only_what_differs():
    """Somebody reads it in the log of a failed job, next to 46 months that are right."""
    files = {"2023-03": ["2", "17"], "2023-04": ["3", "25"]}
    assert publish_gold.different(files.items(), files.items()) == []
    wrong = files | {"2023-04": ["3", "99"]}
    assert publish_gold.different(files.items(), wrong.items()) == ["('2023-04', ['3', '25'])", "('2023-04', ['3', '99'])"]
    # The same row twice is a difference too.
    row = ["2023-04", "other", "3"]
    assert publish_gold.different([row], [row, row]) == [str(row)]


def test_gold_and_files_of_other_versions_are_not_published(lake, run, reader):
    """The manifest changed after the comparison, so its result speaks about another file."""
    _, refresh = lake
    assert run(100, refresh(A)) == []
    old = refresh(A)
    stale = old | {"details": old["details"] | {"approved_versions": [["yellow_tripdata_2023-04.parquet", "0" * 64]]}}
    assert run(200, stale) == ["the comparison was about the approved files"]
    assert reader() == ([8, 9], {"2023-04": (2, 20)}, {100})


def test_copied_months_are_checked_too(spark, lake, run, reader):
    """The trips can be right while the monthly table is the one of an earlier refresh."""
    cfg, refresh = lake
    good = refresh(A)
    spark.table(cfg.gold_monthly).withColumn("rides", F.col("rides") - 1).write.format("delta").mode("overwrite").saveAsTable(cfg.gold_monthly)
    assert run(100, good) == ["copied months = recount of the approved files"]
    assert reader() == ([], {}, set())  # The views exist by now, and they are empty.
    assert Decimal(good["details"]["source_months"][0][4]) == 20
