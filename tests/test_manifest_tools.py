"""Check the two commands that write a manifest: new files for a review, and the recovery drill."""

import hashlib
import json
from datetime import date

import pyarrow.parquet as pq
import pytest
from conftest import TestEnvironment as Environment
from conftest import trip

from sdp import propose
from sdp.config import PublicationBlocked, load_manifest
from validation import drill


@pytest.fixture
def source(tmp_path, monkeypatch):
    """Serve files from a folder instead of TLC's server."""
    env = Environment(tmp_path, "default", "local")
    monkeypatch.setattr(propose, "BASE_URL", env.source_dir.as_uri())
    monkeypatch.setattr(propose, "served_etag", lambda url: "v1")
    manifest = tmp_path / "manifest.json"
    manifest.write_text('{"description": "test", "files": []}', encoding="utf-8")
    return env, manifest


def run(env, manifest, *months):
    propose.main([*months, "--manifest", str(manifest), "--cache", str(env.base / "cache")])


def test_new_files_enter_the_manifest_as_pending_and_once(source, capsys):
    env, manifest = source
    for month in ("2024-12", "2025-01"):
        env.source(month, [trip(f"{month}-10 10:00:00", 10.0)] * 2)
    run(env, manifest, "2024-12", "2025-01")
    first = manifest.read_text(encoding="utf-8")
    entries = load_manifest(manifest)
    assert [entry.file_name[-15:-8] for entry in entries] == ["2024-12", "2025-01"]
    for entry in entries:
        content = (env.source_dir / entry.file_name).read_bytes()
        assert (entry.bytes, entry.rows, entry.etag) == (len(content), 2, "v1")
        assert entry.sha256 == hashlib.sha256(content).hexdigest()
        assert not entry.approved  # Only a person approves.
    assert sum(line.startswith('    {"file_name"') for line in first.splitlines()) == 2  # One line per file
    run(env, manifest, "2025-01")
    assert manifest.read_text(encoding="utf-8") == first
    assert "2025-01: already in the manifest" in capsys.readouterr().out


def test_file_with_an_unreviewed_schema_is_named_and_left_out(source):
    env, manifest = source
    env.source("2026-05", [trip("2026-05-10 10:00:00", 10.0)], schema="2026-06")
    with pytest.raises(PublicationBlocked, match="2026-05.parquet: unexpected column: request_source"):
        run(env, manifest, "2026-05")
    assert json.loads(manifest.read_text(encoding="utf-8"))["files"] == []


def test_month_that_is_published_and_not_listed_is_named(source, monkeypatch):
    """The monthly schedule would otherwise never notice a new file."""
    env, manifest = source
    october, end = env.source("2026-10", [trip("2026-10-10 10:00:00", 10.0)]), date(2026, 11, 1)
    env.write_manifest({"2026-10": october})
    entries = load_manifest(env.manifest)
    asked = []
    monkeypatch.setattr(propose, "served_etag", lambda url: asked.append(url) or "v1")
    assert propose.unlisted_month(end, entries) == "2026-11"
    assert [url.rsplit("/", 1)[1] for url in asked] == ["yellow_tripdata_2026-11.parquet"]
    assert propose.unlisted_month(date(2026, 10, 1), entries) is None  # Somebody is already looking at it.
    monkeypatch.setattr(propose, "served_etag", lambda url: None)  # TLC answers 403 until it publishes a month.
    assert propose.unlisted_month(end, entries) is None


def test_drill_changes_one_march_charge_and_only_the_april_entry(tmp_path):
    env = Environment(tmp_path, "default", "local")
    april = env.source(
        "2023-04",
        [trip("2023-04-01 00:00:00", 40.0), trip("2023-03-31 22:00:00", 9.0), trip("2023-03-31 23:58:00", 10.5)],
    )
    march = env.source("2023-03", [trip("2023-03-10 10:00:00", 30.0)])
    env.write_manifest({"2023-03": march, "2023-04": april})
    copy = tmp_path / april.name
    assert drill.change_one_march_trip(april, copy) == {
        "pickup": "2023-03-31 23:58:00",
        "before": 10.5,
        "after": 12.5,
    }
    original, changed = pq.read_table(april), pq.read_table(copy)
    assert changed.schema.equals(original.schema)
    assert changed["total_amount"].to_pylist() == [40.0, 9.0, 12.5]
    assert changed.drop_columns(["total_amount"]).equals(original.drop_columns(["total_amount"]))

    manifest = json.loads(env.manifest.read_text(encoding="utf-8"))
    before = {entry["file_name"]: entry for entry in manifest["files"]}
    after = {entry["file_name"]: entry for entry in drill.drill_manifest(manifest, copy, "/Volumes/x/drill")["files"]}
    assert after[march.name] == before[march.name]
    assert after[april.name]["url"] == f"file:///Volumes/x/drill/{april.name}"
    assert after[april.name]["sha256"] == hashlib.sha256(copy.read_bytes()).hexdigest()
    assert after[april.name]["status"] == "approved"
