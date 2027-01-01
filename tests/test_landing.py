"""Exercise local Parquet files and the preflight check without a JVM or cloud access."""

import json
import urllib.error
import urllib.request
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from conftest import SOURCE_SCHEMAS, staged, trip
from conftest import TestEnvironment as Environment

from sdp import landing
from sdp.bronze import BRONZE_COLUMNS
from sdp.config import PublicationBlocked, load_manifest
from sdp.contracts import CONTRACTS, contract_for

APRIL = "yellow_tripdata_2023-04.parquet"


@pytest.fixture
def april(tmp_path):
    env = Environment(tmp_path, "default", "local")
    path = env.source("2023-04", [trip("2023-03-31 23:59:00", 10.0)])
    env.write_manifest({"2023-04": path})
    return env, path


def test_replay_and_changed_bytes(april, monkeypatch):
    env, path = april
    cfg = env.config("2023-04-01", "2023-05-01")
    [first] = landing.stage_approved_files(None, cfg)
    assert first.file_rows == 1
    assert landing.stage_approved_files(None, cfg) == [first]
    original = path.read_bytes()
    env.source("2023-04", [trip("2023-03-31 23:59:00", 12.0)])
    audit = []
    monkeypatch.setattr(landing, "record_rejections", lambda spark, table, rows: audit.extend(rows))
    with pytest.raises(PublicationBlocked, match="differs"):
        landing.stage_approved_files(None, cfg)
    assert audit[0]["expected_sha256"] == first.sha256 != audit[0]["received_sha256"]
    assert Path(first.path).read_bytes() == original
    assert staged(cfg) == [(APRIL, first.sha256)]


def test_missing_month_fails_staging(april):
    env, _ = april
    cfg = env.config("2023-03-01", "2023-05-01")
    with pytest.raises(PublicationBlocked, match="2023-03.parquet: missing batch"):
        landing.stage_approved_files(None, cfg)
    assert len(staged(cfg)) == 1  # A March pickup in April cannot replace the March file.


def test_incomplete_download_leaves_no_version(april, truncate_download, retry_waits):
    env, path = april
    cfg = env.config("2023-04-01", "2023-05-01")
    truncate_download(path)
    with pytest.raises(OSError, match="Incomplete download"):
        landing.stage_approved_files(None, cfg)
    assert retry_waits == list(landing.RETRY_WAITS)
    assert not staged(cfg)
    assert not list((Path(cfg.landing) / "_tmp").iterdir())


@pytest.fixture
def fail_downloads(monkeypatch):
    """Make the next downloads fail with the given errors, then let the real ones through."""
    original, attempts = urllib.request.urlopen, []

    def install(*errors):
        pending = list(errors)

        def open_url(*args, **kwargs):
            attempts.append(args)
            if pending:
                raise pending.pop(0)
            return original(*args, **kwargs)

        monkeypatch.setattr(urllib.request, "urlopen", open_url)
        return attempts

    return install


def http_error(status):
    return urllib.error.HTTPError("url", status, "", None, None)


def test_passing_failure_is_retried_after_growing_waits(april, fail_downloads, retry_waits):
    env, _ = april
    attempts = fail_downloads(ConnectionResetError("reset"), http_error(503), TimeoutError("timed out"))
    [staged] = landing.stage_approved_files(None, env.config("2023-04-01", "2023-05-01"))
    assert staged.file_rows == 1
    assert len(attempts) == 4
    assert retry_waits == list(landing.RETRY_WAITS) == sorted(set(landing.RETRY_WAITS))


def test_retries_stop_and_name_the_source(april, fail_downloads):
    env, _ = april
    attempts = fail_downloads(*[http_error(503)] * 9)
    with pytest.raises(PublicationBlocked, match="unavailable at the source.*503"):
        landing.stage_approved_files(None, env.config("2023-04-01", "2023-05-01"))
    assert len(attempts) == 1 + len(landing.RETRY_WAITS)


@pytest.mark.parametrize("status", [403, 404])
def test_missing_file_is_not_retried(april, fail_downloads, retry_waits, status):
    env, _ = april
    attempts = fail_downloads(*[http_error(status)] * 9)
    with pytest.raises(PublicationBlocked, match=f"unavailable at the source.*{status}"):
        landing.stage_approved_files(None, env.config("2023-04-01", "2023-05-01"))
    assert len(attempts) == 1 and retry_waits == []


def test_changed_file_is_never_downloaded_again(april, fail_downloads, monkeypatch, retry_waits):
    """Another hash means another file. A second download could only hide the change."""
    env, _ = april
    cfg = env.config("2023-04-01", "2023-05-01")
    env.source("2023-04", [trip("2023-03-31 23:59:00", 12.0)])
    monkeypatch.setattr(landing, "record_rejections", lambda *args: None)
    attempts = fail_downloads()
    with pytest.raises(PublicationBlocked, match="differs from approved"):
        landing.stage_approved_files(None, cfg)
    assert len(attempts) == 1 and retry_waits == []


@pytest.mark.parametrize(
    "error",
    [
        urllib.error.HTTPError("url", 404, "Not Found", None, None),
        urllib.error.URLError("connection refused"),
    ],
    ids=["http", "network"],
)
def test_unavailable_source_fails_staging(april, monkeypatch, error):
    env, _ = april
    cfg = env.config("2023-04-01", "2023-05-01")

    def unavailable(*args, **kwargs):
        raise error

    monkeypatch.setattr(urllib.request, "urlopen", unavailable)
    with pytest.raises(PublicationBlocked, match="2023-04.parquet: missing batch: unavailable at the source"):
        landing.stage_approved_files(None, cfg)
    assert not staged(cfg)


def test_corrupted_landing_file_is_not_overwritten(april):
    env, _ = april
    cfg = env.config("2023-04-01", "2023-05-01")
    [staged] = landing.stage_approved_files(None, cfg)
    Path(staged.path).write_bytes(b"corrupted content")
    with pytest.raises(OSError, match="Corrupted file in landing"):
        landing.stage_approved_files(None, cfg)
    assert Path(staged.path).read_bytes() == b"corrupted content"
    assert not list((Path(cfg.landing) / "_tmp").iterdir())


def test_matching_hash_does_not_make_an_invalid_parquet_readable(april):
    env, path = april
    cfg = env.config("2023-04-01", "2023-05-01")
    path.write_bytes(b"not a parquet")
    env.write_manifest({"2023-04": path})
    with pytest.raises(pa.ArrowInvalid):
        landing.stage_approved_files(None, cfg)
    assert not staged(cfg)
    assert not list((Path(cfg.landing) / "_tmp").iterdir())


def test_restoring_the_manifest_recovers_from_an_incompatible_version(april):
    """The stream reads every staged version, so one with another schema must never be staged."""
    env, path = april
    cfg = env.config("2023-04-01", "2023-05-01")
    [good] = landing.stage_approved_files(None, cfg)
    good_bytes = path.read_bytes()

    table = pq.read_table(path)
    pq.write_table(table.append_column("vehicle_color", pa.array(["yellow"] * table.num_rows)), path)
    env.write_manifest({"2023-04": path})  # Approve the incompatible file by mistake.
    with pytest.raises(PublicationBlocked, match="2023-04.parquet: unexpected column: vehicle_color"):
        landing.stage_approved_files(None, cfg)
    assert staged(cfg) == [(APRIL, good.sha256)]
    assert not list((Path(cfg.landing) / "_tmp").iterdir())

    path.write_bytes(good_bytes)
    env.write_manifest({"2023-04": path})
    assert landing.stage_approved_files(None, cfg) == [good]


@pytest.mark.parametrize("column", contract_for(APRIL).columns)
def test_file_that_lost_a_column_is_never_staged(april, column):
    """Bronze would fill the column with NULL, as if TLC had recorded no value."""
    env, path = april
    cfg = env.config("2023-04-01", "2023-05-01")
    pq.write_table(pq.read_table(path).drop_columns([column]), path)
    env.write_manifest({"2023-04": path})  # Approve the incomplete file by mistake.
    with pytest.raises(PublicationBlocked, match=f"2023-04.parquet: missing column: {column};"):
        landing.stage_approved_files(None, cfg)
    assert not staged(cfg)
    assert not list((Path(cfg.landing) / "_tmp").iterdir())


@pytest.mark.parametrize(
    "month, delivered, reason",
    [
        ("2023-01", "2023-02", "changed type: VendorID is INT, approved BIGINT"),
        ("2023-02", "2022-12", "unexpected column: airport_fee"),  # TLC renamed it to Airport_fee.
        ("2024-12", "2025-01", "unexpected column: cbd_congestion_fee"),
        ("2025-01", "2023-02", "missing column: cbd_congestion_fee"),
        ("2026-05", "2026-06", "unexpected column: request_source"),
        ("2026-06", "2025-01", "missing column: request_source"),
    ],
)
def test_a_schema_is_approved_only_from_its_month_on(tmp_path, month, delivered, reason):
    """Columns come and go with the delivery. Staging stops and names what nobody has reviewed."""
    env = Environment(tmp_path, "default", "local")
    year, number = map(int, month.split("-"))
    following = f"{year + number // 12}-{number % 12 + 1:02d}"
    cfg = env.config(f"{month}-01", f"{following}-01")
    path = env.source(month, [trip(f"{month}-10 10:00:00", 10.0)])
    env.write_manifest({month: path})
    [file] = landing.stage_approved_files(None, cfg)
    assert f"/schema_{contract_for(month).first_month}/" in file.path

    path = env.source(month, [trip(f"{month}-10 10:00:00", 10.0)], schema=delivered)
    env.write_manifest({month: path})
    with pytest.raises(PublicationBlocked, match=f"{month}.parquet: .*{reason}") as blocked:
        landing.stage_approved_files(None, cfg)
    assert f"approved from {contract_for(month).first_month} on" in str(blocked.value)
    assert staged(cfg) == [(file.file_name, file.sha256)]


def test_contracts_mirror_the_delivered_schemas_and_bronze_keeps_every_column():
    """A column missing from Bronze would be dropped without a word."""
    delivered = {month: {name for name, _ in fields} for month, fields in SOURCE_SCHEMAS.items()}
    assert {contract.first_month: set(contract.columns) for contract in CONTRACTS} == delivered
    approved = {name.lower() for contract in CONTRACTS for name in contract.columns}
    assert approved == {name.lower() for name in BRONZE_COLUMNS}


def test_a_month_before_the_first_contract_has_no_schema():
    with pytest.raises(ValueError, match="2022-11.parquet: the first approved schema is from 2022-12"):
        contract_for("yellow_tripdata_2022-11.parquet")


def test_incomplete_replacement_reports_all_missing_columns_and_keeps_the_old_version(april):
    env, path = april
    cfg = env.config("2023-04-01", "2023-05-01")
    original = env.manifest.read_text(encoding="utf-8")
    [good] = landing.stage_approved_files(None, cfg)

    # A correction under the same name loses a Gold column and a Bronze-only column.
    pq.write_table(pq.read_table(path).drop_columns(["VendorID", "trip_distance"]), path)
    env.write_manifest({"2023-04": path})
    with pytest.raises(PublicationBlocked) as error:
        landing.stage_approved_files(None, cfg)
    for name in ("VendorID", "trip_distance"):
        assert f"missing column: {name}" in str(error.value)
    assert staged(cfg) == [(APRIL, good.sha256)]
    assert not list((Path(cfg.landing) / "_tmp").iterdir())

    env.restore_manifest(original, retained=("2023-04",))
    assert landing.stage_approved_files(None, cfg) == [good]


@pytest.mark.parametrize(
    "options", [{}, {"use_deprecated_int96_timestamps": True}], ids=["nanoseconds", "int96"]
)
def test_timestamp_that_bronze_cannot_load_is_never_staged(april, options):
    """A newer PyArrow keeps nanoseconds by default. Spark would fail on every later refresh."""
    env, path = april
    cfg = env.config("2023-04-01", "2023-05-01")
    table = pq.read_table(path)
    fields = [f.with_type(pa.timestamp("ns")) if pa.types.is_timestamp(f.type) else f for f in table.schema]
    pq.write_table(table.cast(pa.schema(fields)), path, **options)
    env.write_manifest({"2023-04": path})  # Approve the unreadable file by mistake.
    with pytest.raises(PublicationBlocked, match=r"type in tpep_pickup_datetime: timestamp\[ns\]"):
        landing.stage_approved_files(None, cfg)
    assert not staged(cfg)


def test_staging_does_not_rely_on_the_client_default_for_local_timestamps(april, monkeypatch):
    """PySpark clients before 4.2 read a timestamp without a time zone as TIMESTAMP by default."""
    env, _ = april
    convert = landing.from_arrow_schema

    def older_client(schema, prefer_timestamp_ntz=False):
        return convert(schema, prefer_timestamp_ntz=prefer_timestamp_ntz)

    monkeypatch.setattr(landing, "from_arrow_schema", older_client)
    [staged] = landing.stage_approved_files(None, env.config("2023-04-01", "2023-05-01"))
    assert staged.file_rows == 1


def test_manifest_rejects_the_same_bytes_for_two_months(april):
    """A copied entry would double one month, lose the other and still reconcile file by file."""
    env, path = april
    env.write_manifest({"2023-03": path, "2023-04": path})
    with pytest.raises(ValueError, match="2023-04.parquet has the same SHA-256 as .*2023-03.parquet"):
        load_manifest(env.manifest)


@pytest.fixture
def corrected_april(april):
    """Stage version A, then approve and stage B. The source keeps serving B."""
    env, _ = april
    cfg = env.config("2023-04-01", "2023-05-01")
    [first] = landing.stage_approved_files(None, cfg)
    first_manifest = env.manifest.read_text(encoding="utf-8")
    path = env.source("2023-04", [trip("2023-03-31 23:59:00", 12.0)])
    env.write_manifest({"2023-04": path})
    [second] = landing.stage_approved_files(None, cfg)
    assert first.sha256 != second.sha256
    return env, cfg, first, first_manifest


def test_rollback_uses_the_retained_version_after_the_source_moved_on(corrected_april, monkeypatch):
    env, cfg, first, first_manifest = corrected_april
    both = staged(cfg)
    env.restore_manifest(first_manifest, retained=("2023-04",))
    monkeypatch.setattr(landing, "download_with_checksum", lambda *a: pytest.fail("unexpected download"))
    assert landing.stage_approved_files(None, cfg) == [first]
    assert staged(cfg) == both and len(both) == 2


def test_rollback_without_the_explicit_flag_still_reports_the_source_change(corrected_april, monkeypatch):
    env, cfg, first, first_manifest = corrected_april
    env.restore_manifest(first_manifest)
    audit = []
    monkeypatch.setattr(landing, "record_rejections", lambda spark, table, rows: audit.extend(rows))
    with pytest.raises(PublicationBlocked, match="differs from approved"):
        landing.stage_approved_files(None, cfg)
    assert [row["expected_sha256"] for row in audit] == [first.sha256]


def test_retained_version_must_exist_and_match_its_hash(corrected_april):
    env, cfg, first, first_manifest = corrected_april
    env.restore_manifest(first_manifest, retained=("2023-04",))
    Path(first.path).write_bytes(b"corrupted content")
    with pytest.raises(OSError, match="Corrupted file in landing"):
        landing.stage_approved_files(None, cfg)
    Path(first.path).unlink()
    with pytest.raises(PublicationBlocked, match="no retained copy in landing"):
        landing.stage_approved_files(None, cfg)


def test_retained_version_must_match_the_approved_size(corrected_april):
    """A download with the wrong size is rejected, so a rollback must be rejected too."""
    env, cfg, _, first_manifest = corrected_april
    env.restore_manifest(first_manifest.replace('"bytes": ', '"bytes": 9'), retained=("2023-04",))
    with pytest.raises(PublicationBlocked, match="retained copy has .* bytes, approved"):
        landing.stage_approved_files(None, cfg)


@pytest.fixture
def source_with_etag(april, monkeypatch):
    """Serve the April file with an ETag, as TLC does, and record the methods of the requests."""
    env, path = april
    original, requests, served = urllib.request.urlopen, [], {"etag": '"v1"'}

    def open_url(request, *args, **kwargs):
        requests.append(request.get_method())
        if isinstance(served["etag"], Exception):
            raise served["etag"]
        response = original(request, *args, **kwargs)
        response.headers["ETag"] = served["etag"]
        return response

    monkeypatch.setattr(urllib.request, "urlopen", open_url)
    data = json.loads(env.manifest.read_text(encoding="utf-8"))
    data["files"][0]["etag"] = "v1"
    env.manifest.write_text(json.dumps(data), encoding="utf-8")
    return env.config("2023-04-01", "2023-05-01"), path, requests, served


def test_file_with_the_approved_etag_is_downloaded_once(source_with_etag):
    cfg, _, requests, _ = source_with_etag
    [first] = landing.stage_approved_files(None, cfg)
    assert requests == ["GET"]
    requests.clear()
    assert landing.stage_approved_files(None, cfg) == [first]
    assert requests == ["HEAD"]


def test_another_etag_is_judged_by_the_hash(source_with_etag, monkeypatch):
    """TLC may upload the same bytes again. Only another hash is a change."""
    cfg, path, requests, served = source_with_etag
    [first] = landing.stage_approved_files(None, cfg)
    served["etag"] = '"v2"'
    assert landing.stage_approved_files(None, cfg) == [first]
    assert requests[-2:] == ["HEAD", "GET"]

    path.write_bytes(path.read_bytes() + b"changed")
    monkeypatch.setattr(landing, "record_rejections", lambda *args: None)
    with pytest.raises(PublicationBlocked, match="differs from approved"):
        landing.stage_approved_files(None, cfg)


def test_stored_file_is_hashed_even_when_the_etag_matches(source_with_etag):
    cfg, *_ = source_with_etag
    [first] = landing.stage_approved_files(None, cfg)
    Path(first.path).write_bytes(b"corrupted content")
    with pytest.raises(OSError, match="Corrupted file in landing"):
        landing.stage_approved_files(None, cfg)


def test_source_that_does_not_answer_is_still_reported(source_with_etag):
    """A stored copy must not hide that TLC removed the file."""
    cfg, _, requests, served = source_with_etag
    landing.stage_approved_files(None, cfg)
    served["etag"] = http_error(404)
    with pytest.raises(PublicationBlocked, match="unavailable at the source.*404"):
        landing.stage_approved_files(None, cfg)
    assert requests[-2:] == ["HEAD", "GET"]


def test_error_in_one_file_keeps_the_evidence_of_another(april, monkeypatch, truncate_download):
    env, april_path = april
    may = env.source("2023-05", [trip("2023-05-10 10:00:00", 10.0)])
    env.write_manifest({"2023-04": april_path, "2023-05": may})
    env.source("2023-05", [trip("2023-05-10 10:00:00", 12.0)])  # Changed at the source
    truncate_download(april_path)
    audit = []
    monkeypatch.setattr(landing, "record_rejections", lambda spark, table, rows: audit.extend(rows))
    with pytest.raises(OSError, match="Incomplete download"):
        landing.stage_approved_files(None, env.config("2023-04-01", "2023-06-01"))
    assert [row["file_name"] for row in audit] == ["yellow_tripdata_2023-05.parquet"]


def test_first_delivery_can_be_older_than_the_published_months(tmp_path):
    """The December file holds the first minutes of January."""
    env = Environment(tmp_path, "default", "local")
    cfg = env.config("2023-01-01", "2023-03-01", first_delivery="2022-12-01")
    assert cfg.months() == ["2023-01", "2023-02"]
    assert [name[-15:-8] for name in cfg.expected_files()] == ["2022-12", "2023-01", "2023-02"]
    with pytest.raises(ValueError, match="first_delivery"):
        env.config("2023-01-01", "2023-03-01", first_delivery="2023-02-01")
