"""Compare both taxi services on small files with known answers, and publish only what DuckDB confirms.

File reads replace Auto Loader. The tables and the job are real, in local Delta, with one schema per service as on
Databricks. The expected counts were added up by hand."""

from __future__ import annotations

import json
from dataclasses import replace
from datetime import date, datetime, timedelta
from functools import partial, reduce
from pathlib import Path
from types import SimpleNamespace

import pytest
from conftest import REQUESTED, green_trip, staged, trip
from conftest import TestEnvironment as Environment

duckdb = pytest.importorskip("duckdb")
from sdp import service_months
from sdp.completeness import quiet_days
from sdp.config import PublicationBlocked, load_manifest
from sdp.gaps import KnownGap
from sdp.service_months import SERVICE_MONTHS, common_window, roll_up, usable_versions
from sdp.services import GREEN, YELLOW
from validation.recount import differences, recount

ROOT = Path(__file__).resolve().parents[1]
WINDOW = ("2026-05-01", "2026-07-01")
START = date(2026, 5, 1)
MAY, JUNE = "green_tripdata_2026-05.parquet", "green_tripdata_2026-06.parquet"
FLEX = {"payment_type": 0, "passenger_count": None}
LYFT = {"request_source": "HV0005"}

# The same two months of both services. Only the June files have the field that says who sent the request.
YELLOW_FILES = {
    "2026-05": [
        trip("2026-05-10 08:00:00", 10.0),
        trip("2026-05-10 09:00:00", 10.0, passengers=0),
        trip("2026-05-10 10:00:00", 30.0) | FLEX,
    ],
    "2026-06": [
        trip("2026-06-10 08:00:00", 10.0),
        trip("2026-06-10 09:00:00", 31.0) | FLEX | LYFT,
        trip("2026-05-31 23:50:00", 12.0),  # A May trip in the June file
    ],
}
GREEN_FILES = {
    "2026-05": [
        green_trip("2026-05-10 08:00:00", 10.0),
        green_trip("2026-05-10 09:00:00", 30.0, **REQUESTED),  # Nobody can say who sent it.
        green_trip("2026-04-30 23:59:59", 99.0),  # Before the first published month
    ],
    "2026-06": [
        green_trip("2026-06-10 08:00:00", 10.0),
        green_trip("2026-06-10 09:00:00", 10.0),  # The same charge, one hour later
        green_trip("2026-06-10 10:00:00", 31.0, **REQUESTED, **LYFT),
        green_trip("2026-06-10 11:00:00", 8.0, passengers=0, payment=7),  # No dictionary has code 7.
        green_trip("2026-06-10 12:00:00", 8.0, passengers=-1, payment=2, trip_type=2),
        green_trip("2026-05-31 23:50:00", 12.0),
    ],
}


def row(service: str, month: str, *values, days_with_gap: int = 0) -> dict:
    return dict(zip(SERVICE_MONTHS, (service, month, *values, days_with_gap), strict=True))


# records; passenger counts above zero, zero, invalid, missing; Flex Fare, other fares, unknown and missing payment
# types; files with the source field, known sources; from other files; can still change
BY_HAND = [
    row("green", "2026-05", 3, 2, 0, 0, 1, 0, 2, 0, 1, 1, 0, 1, False),
    row("green", "2026-06", 5, 2, 1, 1, 1, 0, 3, 1, 1, 5, 1, 0, True),
    row("yellow", "2026-05", 4, 2, 1, 0, 1, 1, 3, 0, 0, 1, 0, 1, True),
    row("yellow", "2026-06", 2, 1, 0, 0, 1, 1, 1, 0, 0, 2, 1, 0, True),
]


@pytest.fixture
def env(tmp_path):
    return Environment(tmp_path, "default", "local")


def write(env, service: str, deliveries: dict[str, list[dict]]) -> dict[str, Path]:
    """Write the files of one service and approve them."""
    files = {month: env.source(month, rows, service=service) for month, rows in deliveries.items()}
    env.write_manifest(files, service=service)
    return files


# The recount and the comparison of both counts. No Spark here.


def test_recount_keeps_missing_zero_unknown_and_undelivered_apart(env):
    files = [*write(env, "yellow", YELLOW_FILES).values(), *write(env, "green", GREEN_FILES).values()]
    counted = recount(files, START)
    assert roll_up(counted, ["2026-05", "2026-06"]) == BY_HAND
    # The rule for yellow Flex Fare finds nothing in the green files, where the same request has no payment type.
    lyft = {(line["service"], line["pickup_month"]): line for line in BY_HAND}
    assert lyft["yellow", "2026-06"]["payment_type_flex_fare"] == lyft["yellow", "2026-06"]["request_source_known"] == 1
    assert lyft["green", "2026-06"]["payment_type_flex_fare"] == 0 and lyft["green", "2026-06"]["payment_type_missing"] == 1


def test_recount_draws_no_progress_bar(env, monkeypatch):
    """Databricks looks like a notebook to DuckDB. In the first run, a line for each large file hid the checks in the log."""

    class Notebook:
        def __enter__(self):
            self.db = duckdb.connect()
            self.db.execute("SET enable_progress_bar = true")
            return self.db

        def __exit__(self, *_):
            [self.bar] = self.db.execute("SELECT current_setting('enable_progress_bar')").fetchone()
            self.db.close()

    notebook = Notebook()
    monkeypatch.setattr("validation.recount.duckdb", SimpleNamespace(connect=lambda: notebook))
    recount([env.source("2026-05", GREEN_FILES["2026-05"], service="green")], START)
    assert notebook.bar is False


def test_every_group_of_counts_adds_up_to_the_records():
    for line in BY_HAND:
        for field in ("passenger_count", "payment_type"):
            assert sum(count for name, count in line.items() if name.startswith(field)) == line["records"]


def test_lost_trip_hidden_by_a_duplicate_is_found_and_its_file_named(env):
    """Every count and the charges stay the same. Only the rows are others."""
    june = GREEN_FILES["2026-06"]
    good = recount([env.source("2026-06", june, service="green")], START)
    hidden = recount([env.source("2026-06", [june[0], june[0], *june[2:]], service="green")], START)
    assert [line["charges"] for line in good] == [line["charges"] for line in hidden]
    assert differences(good, good) == []
    assert differences(good, hidden) == [f"{JUNE}, pickups of 2026-06: other rows, with the same counts and charges"]


def test_differences_name_what_is_missing_and_what_changed(env):
    files = write(env, "green", GREEN_FILES)
    expected = recount(list(files.values()), START)
    assert differences(expected, recount([files["2026-06"]], START)) == [f"{MAY}, pickups of 2026-05: not in the lakehouse"]
    assert differences(recount([files["2026-06"]], START), expected) == [f"{MAY}, pickups of 2026-05: not in the files"]
    lost = recount([env.source("2026-06", GREEN_FILES["2026-06"][:4], service="green"), files["2026-05"]], START)
    june, late = differences(expected, lost)[::-1]
    assert june.startswith(f"{JUNE}, pickups of 2026-06: records 4 instead of 5, passenger_count_invalid 0 instead of 1")
    assert late == f"{JUNE}, pickups of 2026-05: not in the lakehouse"


def test_log_names_the_months_that_left_the_report_of_tlc(tmp_path):
    """The green file of May 2026 is 2 points short. Nothing else of the project looks at the green months."""
    from validation.publish_service_months import away_from_monthly_report

    days = {"2026-02": 28, "2026-03": 31, "2026-04": 30, "2026-05": 31}
    rows = [{"service": service, "pickup_month": month, "records": 1000 * number} for service in ("yellow", "green")
            for month, number in days.items()]  # fmt: skip
    rows[-1]["records"] = 980 * 31
    path = tmp_path / "indicators.csv"
    lines = [f"{month},{service},1000,2027-01-02" for service in ("yellow", "green") for month in days]
    path.write_text("\n".join(["month,service,trips_per_day,observed_on", *lines[:-1], lines[-1]]), encoding="utf-8")
    assert away_from_monthly_report(rows, str(path), "green") == ["2026-05: −2.00%, and the three months before +0.00%"]
    assert away_from_monthly_report(rows, str(path), "yellow") == ["none"]
    assert away_from_monthly_report(rows[:1], "", "yellow") == ["2026-02: TLC's number is not copied"]


def test_month_without_records_blocks_instead_of_counting_zero(env):
    files = [*write(env, "yellow", YELLOW_FILES).values(), env.source("2026-05", GREEN_FILES["2026-05"], service="green")]
    with pytest.raises(PublicationBlocked) as blocked:
        roll_up(recount(files, START), ["2026-05", "2026-06"])
    assert blocked.value.reasons == ["green: no trip record with a pickup in 2026-06"]
    with pytest.raises(PublicationBlocked, match="yellow: no trip record with a pickup in 2026-05"):
        roll_up(recount(files[-1:], START), ["2026-05"])  # A service that is absent is not a service without trips.


def test_month_says_how_many_of_its_days_the_source_lost(env):
    """The days go from noon on May 30 to the end of June 1. Each month has a gap of its own, with its own estimate."""
    counted = recount([*write(env, "yellow", YELLOW_FILES).values(), *write(env, "green", GREEN_FILES).values()], START)
    estimates, files = [(1, 2, 3)] * 3, (("yellow_tripdata_2026-05.parquet", "a" * 64),)
    may, june = (datetime(2026, 5, 30, 12), datetime(2026, 5, 31, 23, 59)), (datetime(2026, 6, 1), datetime(2026, 6, 1, 23, 59))
    gaps = [KnownGap("yellow", "other", (1,), *part, *estimates, "page.md", date(2027, 1, 2), files) for part in (may, june)]
    days = {(line["service"], line["pickup_month"]): line["days_with_gap"] for line in roll_up(counted, ["2026-05", "2026-06"], gaps)}
    assert days == {("green", "2026-05"): 0, ("green", "2026-06"): 0, ("yellow", "2026-05"): 2, ("yellow", "2026-06"): 1}


def test_both_services_are_compared_in_the_months_that_both_have(env):
    yellow = env.config("2026-01-01", "2026-08-01", first_delivery="2025-12-01")
    green = env.config("2026-05-01", "2026-07-01", service="green")
    windows = common_window(yellow, green)
    assert [(str(cfg.start), str(cfg.end)) for cfg in windows] == [("2026-05-01", "2026-07-01")] * 2
    assert [cfg.service for cfg in windows] == [YELLOW, GREEN]
    with pytest.raises(PublicationBlocked, match="no month in common"):
        common_window(yellow, replace(green, start=date(2026, 8, 1), end=date(2026, 9, 1)))


def test_file_without_approval_is_named_and_blocks_the_comparison(env):
    cfg = env.config(*WINDOW, service="green")
    files = {month: env.source(month, rows, service="green") for month, rows in GREEN_FILES.items()}
    env.write_manifest({"2026-05": files["2026-05"]}, pending={"2026-06": files["2026-06"]}, service="green")
    with pytest.raises(PublicationBlocked) as blocked:
        usable_versions(cfg)
    assert blocked.value.reasons == [f"{JUNE}: no approved version"]
    env.write_manifest(files, service="green")
    assert usable_versions(cfg) == [(entry.file_name, entry.sha256) for entry in load_manifest(cfg.manifest)]


# The job, on real tables


@pytest.fixture
def lakehouse(spark, test_env):
    """Load the approved files of a service into its own schema, as its pipeline does."""
    from pyspark.sql import DataFrame
    from pyspark.sql import functions as F

    from sdp.approvals import APPROVALS, REPLACED, ddl
    from sdp.bronze import RESCUED_COLUMN, normalize
    from sdp.completeness import build_daily_volume
    from sdp.contracts import contract_for
    from sdp.landing import stage_approved_files, version_path
    from sdp.quality import validate_batches
    from sdp.silver import build_silver

    catalog = test_env.schema.rpartition(".")[0]
    schemas = {name: f"{catalog + '.' if catalog else ''}t{test_env.suffix}_{name}" for name in ("yellow", "green")}
    for schema in schemas.values():
        spark.sql(f"CREATE SCHEMA {schema}")

    def config(service: str):
        names = {name: f"{schemas[service]}.{name}" for name in ("approvals", "replaced", "bronze", "silver", "publications", "rejections")}
        cfg = replace(test_env.config(*WINDOW, service=service), **names, gold="", gold_monthly="")
        return replace(cfg, service_months=f"{schemas[service]}.service_months") if service == "green" else cfg

    def load(service: str) -> None:
        cfg = config(service)
        files = stage_approved_files(spark, cfg)
        approved = [(file.file_name, file.sha256, file.file_rows) for file in files]
        replaced = [version for version in staged(cfg) if version not in {line[:2] for line in approved}]

        def read(version):
            contract = contract_for(version[0])
            rows = spark.read.schema(contract.ddl).parquet(version_path(cfg.landing, *version))
            return normalize(rows.withColumn(RESCUED_COLUMN, F.lit(None).cast("string")), contract)

        def store(rows: DataFrame, table: str) -> DataFrame:
            rows.write.format("delta").mode("overwrite").saveAsTable(table)
            return spark.table(table)

        bronze = store(reduce(DataFrame.unionByName, map(read, staged(cfg))), cfg.bronze)
        silver = store(build_silver(bronze, spark.createDataFrame(replaced, ddl(REPLACED)), cfg.start, cfg.service), cfg.silver)
        approvals = spark.createDataFrame(approved, ddl(APPROVALS))
        store(validate_batches(bronze, silver, approvals, cfg.start, cfg.service), cfg.validation)
        store(build_daily_volume(silver, cfg.service), cfg.daily_volume)

    yield config, load
    for schema in schemas.values():
        spark.sql(f"DROP SCHEMA {schema} CASCADE")


@pytest.fixture
def publish(test_env, lakehouse):
    """Run the job as Databricks would and return its JSON, which has to exist when it fails too."""
    from validation import publish_service_months

    config, _ = lakehouse
    output, known_gaps = (test_env.base / name for name in ("service_months.json", "known_gaps.json"))

    def settings(service: str) -> str:
        cfg = config(service)
        tables = ("approvals", "replaced", "bronze", "silver", "publications", "rejections", "service_months")
        data = {name: getattr(cfg, name) for name in ("manifest", "landing", "file_prefix")}
        data |= {"tables": {table: getattr(cfg, table) for table in tables}, "window": dict(zip(("start", "end"), WINDOW, strict=True))}
        data |= {"known_gaps": str(known_gaps)} if known_gaps.exists() else {}
        path = test_env.base / f"{service}.json"
        path.write_text(json.dumps(data), encoding="utf-8")
        return str(path)

    def run(started_at: int) -> dict:
        output.unlink(missing_ok=True)
        options = ["--root", str(ROOT), "--config", settings("yellow"), "--green-config", settings("green")]
        try:
            publish_service_months.main([*options, "--started-at", str(started_at), "--output", str(output)])
        except SystemExit as error:
            assert str(error).startswith("mismatched criteria")
        return json.loads(output.read_text(encoding="utf-8"))

    return run


@pytest.mark.spark
def test_reader_keeps_the_last_comparison_that_passed(spark, test_env, lakehouse, publish):
    """A is approved. B corrects a green file, and a trip gets lost on its way to the table. A stays until B is right."""
    config, load = lakehouse
    table = config("green").service_months
    silver = config("green").silver

    def reader(version: int | None = None) -> list[dict]:
        at = "" if version is None else f" VERSION AS OF {version}"
        return [line.asDict() for line in spark.sql(f"SELECT * FROM {table}{at} ORDER BY service, pickup_month").collect()]

    def yellow_tables() -> dict[str, int]:
        schema = config("yellow").silver.rpartition(".")[0]
        listed = spark.sql(f"SHOW TABLES IN {schema}").where("NOT isTemporary")  # Views of other tests show up too.
        names = [line["tableName"] for line in listed.collect()]
        return {name: spark.sql(f"DESCRIBE HISTORY {schema}.{name}").count() for name in names}

    write(test_env, "yellow", YELLOW_FILES)
    load("yellow")
    before = yellow_tables()

    # First load. June is not approved, so there is no table at all, and nobody can take it for a month without trips.
    files = write(test_env, "green", GREEN_FILES)
    load("green")
    approved_a = test_env.manifest_of("green").read_text(encoding="utf-8")
    test_env.write_manifest({"2026-05": files["2026-05"]}, pending={"2026-06": files["2026-06"]}, service="green")
    assert publish(100)["mismatches"] == ["green: every file of the common months is approved"]
    assert not spark.catalog.tableExists(table)

    test_env.manifest_of("green").write_text(approved_a, encoding="utf-8")
    first = publish(200)
    assert first["mismatches"] == []
    # These settings have no numbers of TLC, and the job says so for each month without stopping.
    unknown = [f"{month}: TLC's number is not copied" for month in ("2026-05", "2026-06")]
    assert [first["details"][f"{name}: months away from TLC's monthly report"] for name in ("yellow", "green")] == [unknown, unknown]
    assert reader() == BY_HAND
    assert publish(210)["mismatches"] == [] and reader() == BY_HAND  # The same files again

    # B: in the June file, the May trip has no passenger count any more. On the way to the table, one trip is lost and
    # another one with the same charge is there twice. The validation of the pipeline cannot see it.
    june = [*GREEN_FILES["2026-06"][:5], green_trip("2026-05-31 23:50:00", 12.0, passengers=None)]
    write(test_env, "green", GREEN_FILES | {"2026-06": june})
    load("green")
    good = spark.table(silver).collect()
    eight = next(line for line in good if line["lpep_pickup_datetime"].hour == 8 and line["lpep_pickup_datetime"].month == 6)
    damaged = [eight if line["lpep_pickup_datetime"].hour == 9 and line["lpep_pickup_datetime"].month == 6 else line for line in good]
    schema = spark.table(silver).schema
    spark.createDataFrame(damaged, schema).write.format("delta").mode("overwrite").saveAsTable(silver)
    rejected = publish(300)
    assert rejected["mismatches"] == ["Spark and DuckDB count the same records in every file"]
    assert f"{JUNE}, pickups of 2026-06: other rows, with the same counts and charges" in rejected["criteria"][-1]["observed"]
    assert reader() == BY_HAND

    # The table is repaired, and B appears whole. Only the green May changes.
    spark.createDataFrame(good, schema).write.format("delta").mode("overwrite").saveAsTable(silver)
    assert publish(400)["mismatches"] == []
    corrected = [row("green", "2026-05", 3, 1, 0, 0, 2, 0, 2, 0, 1, 1, 0, 1, False), *BY_HAND[1:]]
    assert reader() == corrected

    # A run that started before B and ends after it must not bring A back. An approved rollback does.
    test_env.restore_manifest(approved_a, retained=("2026-06",), service="green")
    load("green")
    late = publish(350)
    assert late["mismatches"] == ["this run is the newest publication"] and reader() == corrected
    assert publish(500)["mismatches"] == [] and reader() == BY_HAND
    assert reader(version=2) == corrected  # A reader can hold on to one version between queries.
    assert yellow_tables() == before  # Nothing of this wrote to a yellow table.


QUIET_DAY = "2026-06-10"


def every_day(make, *vendors: int, lost: dict[int, int] | None = None) -> dict[str, list[dict]]:
    """Write four trips of each provider on every day of May and June, and leave some of them out on the quiet day."""
    deliveries = {"2026-05": [], "2026-06": []}
    for day in (str(START + timedelta(days=n)) for n in range(61)):
        for vendor in vendors:
            trips = 4 - (lost or {}).get(vendor, 0) * (day == QUIET_DAY)
            deliveries[day[:7]] += [make(f"{day} {hour:02d}:00:00", 10.0, vendor=vendor) for hour in range(8, 8 + trips)]
    return deliveries


@pytest.mark.spark
def test_quiet_day_keeps_the_last_comparison_until_somebody_declares_it(spark, test_env, lakehouse, publish, monkeypatch):
    """The June file arrives short, and every table equals its file. Only the other service tells that trips are missing."""
    from validation import publish_service_months

    config, load = lakehouse
    table, daily = config("green").service_months, config("yellow").daily_volume
    monkeypatch.setattr(publish_service_months, "quiet_days", partial(quiet_days, minimum=4))

    def reader() -> dict[tuple, tuple]:
        lines = spark.table(table).collect()
        return {(line["service"], line["pickup_month"]): (line["records"], line["days_with_gap"]) for line in lines}

    def deliver(service: str, deliveries: dict[str, list[dict]]) -> None:
        write(test_env, service, deliveries)
        load(service)

    deliver("yellow", every_day(trip, 1, 2))
    deliver("green", every_day(green_trip, 2))
    whole = spark.table(daily).collect()
    assert publish(100)["mismatches"] == []
    first = {("green", "2026-05"): (124, 0), ("green", "2026-06"): (120, 0), ("yellow", "2026-05"): (248, 0), ("yellow", "2026-06"): (240, 0)}
    assert reader() == first

    # Provider 1 loses three of its four trips of one day, and green taxis one of four. Until the view is refreshed, it
    # still has all of them. It must not hide the day.
    deliver("yellow", every_day(trip, 1, 2, lost={1: 3}))
    deliver("green", every_day(green_trip, 2, lost={2: 1}))
    fresh = spark.table(daily)
    schema, short = fresh.schema, fresh.collect()
    spark.createDataFrame(whole, schema).write.format("delta").mode("overwrite").saveAsTable(daily)
    stale = publish(200)
    assert stale["mismatches"] == ["yellow: the daily volumes add up to the records of every month"]
    assert stale["criteria"][-1]["observed"] == "['2026-06: 240 in daily_volume and 237 in Silver']"
    assert reader() == first

    spark.createDataFrame(short, schema).write.format("delta").mode("overwrite").saveAsTable(daily)
    blocked = publish(300)
    assert blocked["mismatches"] == ["every day on which a provider went quiet is a declared gap"]
    line = f"yellow provider 1 on {QUIET_DAY}: 25% of its usual trips, and the other service had 75% of its own"
    assert blocked["criteria"][-1]["observed"] == str([line])
    assert blocked["details"]["quiet_days"] == [{"day": QUIET_DAY, "service": "yellow", "provider": 1, "level": 0.25, "control": 0.75}]
    assert reader() == first

    # Somebody looks at it and declares the day. The same run passes, and the month says what it misses.
    numbers = dict.fromkeys(("missing_records", "missing_rides", "missing_with_passengers"), [3, 3, 3])
    declared = {"service": "yellow", "fare_type": "other", "vendor_ids": [1], "first": f"{QUIET_DAY} 09:00", "last": f"{QUIET_DAY} 23:59"}
    june = "yellow_tripdata_2026-06.parquet"
    [measured] = [entry.sha256 for entry in load_manifest(str(test_env.manifest_of("yellow"))) if entry.file_name == june]
    declared |= numbers | {"evidence": "page.md", "observed_on": "2027-01-02", "files": {june: measured}}
    listed = test_env.base / "known_gaps.json"
    listed.write_text(json.dumps({"gaps": [declared]}), encoding="utf-8")
    passed = publish(300)
    assert passed["mismatches"] == [] and len(passed["details"]["quiet_days"]) == 1
    short = first | {("green", "2026-06"): (119, 0), ("yellow", "2026-06"): (237, 1)}
    assert reader() == short

    # TLC sends June again with every trip. The old declaration would call a whole month short, so it has to go first.
    deliver("yellow", every_day(trip, 1, 2))
    restored = publish(400)
    assert restored["mismatches"] == ["every declared gap was measured in the approved files"]
    assert restored["criteria"][-1]["observed"] == str([june]) and reader() == short
    listed.write_text(json.dumps({"gaps": []}), encoding="utf-8")
    assert publish(400)["mismatches"] == []
    assert reader() == short | {("yellow", "2026-06"): (240, 0)}


@pytest.mark.spark
def test_later_file_of_one_service_does_not_block_the_comparison(spark, test_env, lakehouse, publish, monkeypatch):
    """The yellow tables can be a month ahead. Their June file also brings a May trip, which daily_volume has too."""
    config, load = lakehouse
    for service, files in (("yellow", YELLOW_FILES), ("green", GREEN_FILES)):
        write(test_env, service, files)
        load(service)
    monkeypatch.setitem(globals(), "WINDOW", ("2026-05-01", "2026-06-01"))
    assert publish(100)["mismatches"] == []
    records = {line["service"]: line["records"] for line in spark.table(config("green").service_months).collect()}
    assert records == {"green": 2, "yellow": 3}  # Of the May files alone


@pytest.mark.spark
def test_table_with_the_earlier_columns_gets_the_new_one(spark, test_env, monkeypatch):
    """dev has a table from before days_with_gap. Its versions stay as they were, and a late run stays out."""
    table = f"{test_env.schema}.t{test_env.suffix}_service_months"
    test_env.created_tables.append(table)
    with monkeypatch.context() as earlier:
        columns = {name: kind for name, kind in SERVICE_MONTHS.items() if name != "days_with_gap"}
        earlier.setattr(service_months, "SERVICE_MONTHS", columns)
        assert service_months.publish(spark, table, BY_HAND, {}, 100)
    assert spark.table(table).columns == list(columns)

    assert service_months.publish(spark, table, BY_HAND, {}, 200)
    assert [line.asDict() for line in spark.table(table).orderBy("service", "pickup_month").collect()] == BY_HAND
    assert {name: kind.upper() for name, kind in spark.table(table).dtypes} == SERVICE_MONTHS
    assert spark.sql(f"SELECT * FROM {table} VERSION AS OF 0").columns == list(columns)
    assert not service_months.publish(spark, table, BY_HAND[:1], {}, 150)
    assert spark.table(table).count() == len(BY_HAND)


@pytest.mark.spark
def test_version_that_no_validation_accepted_is_not_compared(spark, test_env, lakehouse, publish):
    """The manifest approves another May file, and the green pipeline did not run again."""
    _, load = lakehouse
    for service, files in (("yellow", YELLOW_FILES), ("green", GREEN_FILES)):
        write(test_env, service, files)
        load(service)
    write(test_env, "green", GREEN_FILES | {"2026-05": GREEN_FILES["2026-05"][:2]})
    result = publish(100)
    assert result["mismatches"] == ["green: every approved version passed its validation"]
    assert MAY in result["criteria"][-1]["observed"]
