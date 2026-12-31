"""Exercise the current staging contract against two pinned TLC files outside the Gold window."""

from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow.parquet as pq
import pytest
from conftest import SOURCE_SCHEMAS

from sdp.config import ManifestEntry
from sdp.landing import Rejection, StagedFile, stage_file_version, version_path

CACHE = Path(__file__).resolve().parents[1] / "artifacts/schema-pilot"


def sample(month: str, size: int, digest: str) -> ManifestEntry:
    # Simulate approval only for this test. Neither file belongs in config/manifest.json.
    path = CACHE / f"yellow_tripdata_{month}.parquet"
    return ManifestEntry(path.name, path.as_uri(), size, digest, "approved")


@pytest.mark.skipif(not CACHE.exists(), reason="See docs/operations.md#reproduce-the-schema-change")
def test_real_schema_change_stops_january_and_keeps_december():
    import duckdb

    december = sample("2024-12", 61_524_085, "41ebf7db80bebde60c58e5143c14cdf38ad04a0f3e3ff44215b3e240d55f6c78")
    january = sample("2025-01", 59_158_238, "9af277e4c0d3f9deb30644da822981e1e7df6af58313170fd3aa8a474485488a")
    for entry in (december, january):
        assert (CACHE / entry.file_name).is_file(), f"Incomplete pilot cache: {entry.file_name}"

    with TemporaryDirectory() as landing:
        stored = stage_file_version(december, landing)
        assert isinstance(stored, StagedFile) and stored.file_rows == 3_668_371, stored
        assert stage_file_version(january, landing) == Rejection(
            f"{january.file_name}: unexpected column: cbd_congestion_fee"
        )
        assert not Path(version_path(landing, january.file_name, january.sha256)).exists()
        assert stage_file_version(december, landing) == stored

    # The synthetic boundary test must describe the physical files, including capitalization.
    for entry, style in ((december, "standard"), (january, "2025")):
        schema = pq.read_schema(CACHE / entry.file_name)
        assert [(field.name, field.type) for field in schema] == SOURCE_SCHEMAS[style]

    # A file's schema follows its delivery month. A trip can belong to the other month.
    with duckdb.connect() as db:
        rows = db.execute(
            """
            SELECT parse_filename(filename), count(*),
                   countif(tpep_pickup_datetime >= '2024-12-01' AND tpep_pickup_datetime < '2025-01-01'),
                   countif(tpep_pickup_datetime >= '2025-01-01' AND tpep_pickup_datetime < '2025-02-01'),
                   countif(tpep_pickup_datetime < '2024-12-01' OR tpep_pickup_datetime >= '2025-02-01'),
                   countif(tpep_pickup_datetime IS NULL)
            FROM read_parquet(?, filename=true, union_by_name=true)
            GROUP BY 1 ORDER BY 1
            """,
            [[str(CACHE / entry.file_name) for entry in (december, january)]],
        ).fetchall()
    assert rows == [
        (december.file_name, 3_668_371, 3_668_337, 2, 32, 0),
        (january.file_name, 3_475_226, 21, 3_475_204, 1, 0),
    ]
