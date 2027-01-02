"""Keep yellow and green files apart: contracts, folders, versions, manifests and tables. No Spark session here."""

import json
from datetime import date
from pathlib import Path

import pytest
from conftest import GREEN_SCHEMAS, SCHEMAS, green_trip, staged, trip
from conftest import TestEnvironment as Environment

from sdp import landing, propose
from sdp.config import PublicationBlocked, load_config, load_manifest
from sdp.contracts import contract_for
from sdp.services import GREEN, SERVICES, YELLOW

ROOT = Path(__file__).resolve().parents[1]
WINDOW = ("2023-04-01", "2023-05-01")
SAME_MONTHS = ("2022-12", "2023-04", "2025-03", "2026-10")


@pytest.fixture
def env(tmp_path):
    return Environment(tmp_path, "default", "local")


# Contracts


@pytest.mark.parametrize("month", SAME_MONTHS)
def test_same_month_has_another_contract_in_each_service(month):
    yellow, green = (contract_for(f"{service}_tripdata_{month}.parquet") for service in ("yellow", "green"))
    assert (yellow.service, green.service) == ("yellow", "green")
    assert yellow.first_month == green.first_month  # TLC changed both on the same day. Only the columns differ.
    assert "tpep_pickup_datetime" in yellow.columns and "lpep_pickup_datetime" not in yellow.columns
    assert "lpep_pickup_datetime" in green.columns and "tpep_pickup_datetime" not in green.columns
    assert yellow.folder != green.folder


@pytest.mark.parametrize("name", ["fhvhv_tripdata_2026-10.parquet", "green_2026-10.parquet", "green_tripdata_2026-10.csv"])
def test_file_with_an_unknown_name_has_no_contract(name):
    """A default would read the file of another service with the yellow schema."""
    with pytest.raises(ValueError, match=f"{name}: nobody approved a schema for files with this name"):
        contract_for(name)


def test_month_alone_still_means_yellow():
    assert contract_for("2023-04") is contract_for("yellow_tripdata_2023-04.parquet")


@pytest.mark.parametrize("service", SERVICES.values(), ids=lambda service: service.name)
def test_contracts_mirror_the_delivered_schemas_and_bronze_keeps_every_column(service):
    """A column missing from Bronze would be dropped without a word."""
    delivered = {month: {name for name, _ in fields} for month, fields in SCHEMAS[service.name].items()}
    assert {contract.first_month: set(contract.columns) for contract in service.contracts} == delivered
    approved = {name.lower() for contract in service.contracts for name in contract.columns}
    assert approved == {name.lower() for name in service.bronze_columns}
    assert {service.pickup, service.dropoff} <= set(service.bronze_columns)


def test_numbers_that_old_files_store_as_decimals_become_whole_again():
    """The green files also had decimals in the payment and trip types."""
    assert YELLOW.counts == ("passenger_count", "RatecodeID")
    assert GREEN.counts == ("RatecodeID", "passenger_count", "payment_type", "trip_type")
    for service in SERVICES.values():
        assert {service.bronze_columns[name] for name in service.counts} == {"DOUBLE"}
        assert {service.silver_columns[name] for name in service.counts} == {"BIGINT"}


# Landing


def test_green_file_with_the_yellow_schema_is_never_stored(env):
    """A file under the wrong name would fill the green table with trips of another service."""
    cfg = env.config(*WINDOW, service="green")
    yellow = env.source("2023-04", [trip("2023-04-10 10:00:00", 10.0)])
    wrong = yellow.rename(yellow.with_name("green_tripdata_2023-04.parquet"))
    env.write_manifest({"2023-04": wrong}, service="green")
    with pytest.raises(PublicationBlocked) as blocked:
        landing.stage_approved_files(None, cfg)
    for reason in ("missing column: lpep_pickup_datetime", "unexpected column: tpep_pickup_datetime"):
        assert reason in str(blocked.value)
    assert staged(cfg) == []


def test_services_share_no_version_even_in_one_landing_folder(env):
    """Same months, same folder. The stream and the replaced files of one service must not see the other."""
    april = {
        "yellow": env.source("2023-04", [trip("2023-04-10 10:00:00", 10.0)]),
        "green": env.source("2023-04", [green_trip("2023-04-10 10:00:00", 10.0)], service="green"),
    }
    stored = {}
    for service, path in april.items():
        env.write_manifest({"2023-04": path}, service=service)
        cfg = env.config(*WINDOW, service=service)
        [stored[service]] = landing.stage_approved_files(None, cfg)
    for service, file in stored.items():
        cfg = env.config(*WINDOW, service=service)
        assert staged(cfg) == [(f"{service}_tripdata_2023-04.parquet", file.sha256)]
        folders = {landing.contract_folder(cfg.landing, contract) for contract in cfg.service.contracts}
        others = {file.path for name, file in stored.items() if name != service}
        assert not [path for path in others if any(path.startswith(f"{folder}/") for folder in folders)]
    assert "/schema_2023-02/" in stored["yellow"].path  # The yellow folders keep the names that their streams know.


def test_green_file_in_the_yellow_manifest_is_not_read(env, caplog):
    yellow = env.source("2023-04", [trip("2023-04-10 10:00:00", 10.0)])
    env.write_manifest({"2023-04": yellow})
    green = env.source("2023-04", [green_trip("2023-04-10 10:00:00", 10.0)], service="green")
    env.write_manifest({"2023-04": green}, service="green")
    both = [json.loads(env.manifest_of(name).read_text(encoding="utf-8"))["files"] for name in ("yellow", "green")]
    env.manifest.write_text(json.dumps({"files": sum(both, [])}), encoding="utf-8")
    [file] = landing.stage_approved_files(None, env.config(*WINDOW))
    assert file.file_name == "yellow_tripdata_2023-04.parquet"
    assert "outside the expected files: green_tripdata_2023-04.parquet" in caplog.text


@pytest.mark.parametrize(
    "month, delivered, reason",
    [
        ("2023-01", "2023-02", "changed type: ehail_fee is DOUBLE, approved VOID"),
        ("2023-02", "2022-12", "changed type: ehail_fee is VOID, approved DOUBLE"),
        ("2024-12", "2025-01", "unexpected column: cbd_congestion_fee"),
        ("2026-06", "2025-01", "missing column: request_source"),
    ],
)
def test_green_schema_is_approved_only_from_its_month_on(env, month, delivered, reason):
    year, number = map(int, month.split("-"))
    cfg = env.config(f"{month}-01", f"{year + number // 12}-{number % 12 + 1:02d}-01", service="green")
    rows = [green_trip(f"{month}-10 10:00:00", 10.0)]
    env.write_manifest({month: env.source(month, rows, service="green")}, service="green")
    assert landing.stage_approved_files(None, cfg)[0].file_rows == 1
    env.write_manifest({month: env.source(month, rows, schema=delivered, service="green")}, service="green")
    with pytest.raises(PublicationBlocked, match=f"{month}.parquet: .*{reason}"):
        landing.stage_approved_files(None, cfg)


# Settings and manifests


def test_green_settings_share_nothing_with_the_yellow_ones():
    """The defaults of the repository. A shared table or folder would let one service replace the other."""
    yellow, green = (load_config(ROOT / "config" / name) for name in ("sdp.json", "green.json"))
    assert (yellow.service, green.service) == (YELLOW, GREEN)
    assert yellow.manifest != green.manifest and yellow.landing != green.landing
    names = ("approvals", "replaced", "bronze", "silver", "validation", "daily_volume", "publications", "rejections")
    used = [getattr(cfg, name) for cfg in (yellow, green) for name in names] + [yellow.gold, yellow.gold_monthly]
    assert len(set(used)) == len(used)
    assert green.gold == green.gold_monthly == ""  # Green has no public Gold table yet.
    assert (yellow.start, yellow.end) == (green.start, green.end)


def test_green_manifest_describes_every_file_of_the_window():
    cfg = load_config(ROOT / "config/green.json")
    entries = load_manifest(cfg.manifest)
    assert [entry.file_name for entry in entries] == cfg.expected_files()
    assert all(entry.rows and entry.bytes and entry.etag for entry in entries)
    assert {contract_for(entry.file_name).first_month for entry in entries} == set(GREEN_SCHEMAS)


def test_new_green_file_is_proposed_for_the_green_manifest(env, monkeypatch, capsys):
    """The command used to write every file name with the yellow prefix."""
    monkeypatch.setattr(propose, "BASE_URL", env.source_dir.as_uri())
    monkeypatch.setattr(propose, "served_etag", lambda url: "v1")
    env.source("2023-04", [green_trip("2023-04-10 10:00:00", 10.0)] * 3, service="green")
    manifest = env.manifest_of("green")
    manifest.write_text('{"description": "test", "files": []}', encoding="utf-8")
    options = ["--service", "green", "--manifest", str(manifest), "--cache", str(env.base / "cache")]
    propose.main(["2023-04", *options])
    [entry] = load_manifest(manifest)
    assert (entry.file_name, entry.rows, entry.status) == ("green_tripdata_2023-04.parquet", 3, "pending")
    # The day says which version somebody looked at. TLC can replace the file before anyone approves it.
    assert json.loads(manifest.read_text(encoding="utf-8"))["files"][0]["observed_on"] == str(date.today())
    propose.main(["2023-04", *options])
    assert "2023-04: already in the manifest" in capsys.readouterr().out
    assert propose.unlisted_month(date(2023, 5, 1), [entry], GREEN) == "2023-05"
    assert propose.unlisted_month(date(2023, 4, 1), [entry], GREEN) is None
