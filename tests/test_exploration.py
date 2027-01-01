"""Check the profile of the files on small examples, and the published page on the cached ones."""

from pathlib import Path

import pytest
from conftest import TestEnvironment as Environment
from conftest import trip

pytest.importorskip("duckdb")
from analysis import exploration
from analysis.report import load_queries

ROOT = Path(__file__).resolve().parents[1]
QUERIES = load_queries(ROOT / "analysis/exploration.sql")
PAGE = (ROOT / "analysis/exploration.md").read_text(encoding="utf-8").splitlines()


@pytest.fixture
def env(tmp_path):
    return Environment(tmp_path, "default", "local")


def test_lateness_compares_the_month_of_the_file_with_the_pickup(env):
    january = trip("2023-01-31 23:59:59", 10.0)
    files = [
        env.source("2023-01", [january, january, trip("2023-02-01 00:00:00", 2.0), trip("2023-06-01 00:00:00", 6.0)]),
        env.source("2023-02", [january | {"total_amount": 1.1}, trip("2009-01-01 00:00:00", 99.0)]),
        env.source("2023-03", [january | {"total_amount": -5.0}]),
    ]
    with exploration.connect(files) as db:
        assert exploration.table(db, QUERIES["lateness"])[2:] == [
            "| 2 months later | 1 | -5.00 |",
            "| 1 month later | 1 | 1.10 |",
            "| The file of the pickup month | 2 | 20.00 |",
            "| 1 month earlier | 1 | 2.00 |",
            "| More than 1 month earlier | 1 | 6.00 |",  # The trip of 2009 is before the first published month.
        ]


def test_distinct_deletes_more_rows_when_it_sees_fewer_columns(env):
    ride = trip("2026-06-10 10:00:00", 30.0)
    rows = [ride, ride, ride | {"tip_amount": 9.0}, ride | {"PULocationID": 9}, ride | {"request_source": "HV0003"}]
    assert exploration.identity_table([env.source("2026-06", rows)])[2:] == [
        "| Five columns | 4 | 120.00 |",
        "| The Gold columns | 2 | 60.00 |",
        "| Every source column | 1 | 30.00 |",
    ]


def test_page_describes_the_schemas_of_the_manifest():
    assert [line for line in exploration.schema_table() if line not in PAGE] == []


def test_cached_files_give_the_published_tables():
    """Every table but the one about DISTINCT, in about two minutes."""
    if not all((ROOT / "data" / entry.file_name).exists() for entry in exploration.ENTRIES):
        pytest.skip("Run python -m analysis.reproduce to cache the TLC files")
    exploration.main([])
