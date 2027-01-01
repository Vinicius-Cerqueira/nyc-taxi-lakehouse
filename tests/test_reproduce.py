"""Check the report SQL against hand-calculated values with DuckDB, without a JVM.

The expected values come from the written rules, so an error made in both engines still shows up here."""

import json
import os
import subprocess
import sys
from decimal import Decimal
from pathlib import Path

import pytest
from conftest import TestEnvironment as Environment
from conftest import trip

pytest.importorskip("duckdb")
from analysis import reproduce
from analysis.report import check_results, months_from_january, render_answers
from sdp.config import load_config, load_manifest
from validation.reference import REFERENCE, REFERENCE_VERSIONS, versions_digest

ROOT = Path(__file__).resolve().parents[1]
APP = {"payment_type": 0, "passenger_count": None}  # Flex Fare arrives without a passenger count.


def test_published_results_need_duckdb_only():
    """A reader who installs the base package has no Spark. Importing it anywhere would stop the runners."""
    code = (
        "import sys; sys.modules.update(pyspark=None, pyarrow=None); "
        "import analysis.app_trips, analysis.midtown, analysis.reproduce"
    )
    environment = dict(os.environ, PYTHONPATH=os.pathsep.join([str(ROOT), str(ROOT / "src")]))
    subprocess.run([sys.executable, "-c", code], env=environment, check=True)


@pytest.fixture
def results(tmp_path):
    """Three files for two published months. December only brings the first minutes of January."""
    env = Environment(tmp_path, "default", "local")
    cfg = env.config("2023-01-01", "2023-03-01", first_delivery="2022-12-01")
    files = [
        env.source("2022-12", [trip("2022-12-31 23:59:59", 500.0), trip("2023-01-01 00:00:51", 10.1)]),
        env.source(
            "2023-01",
            [
                trip("2023-01-05 08:10:00", 1.0, passengers=2),
                trip("2023-01-05 08:20:00", 2.0, passengers=0),
                trip("2023-01-05 08:30:00", 3.0) | APP,
                trip("2023-01-05 08:30:00", 3.0) | APP,  # An identical trip is still a trip.
                trip("2023-01-06 08:40:00", 4.0, passengers=4) | {"payment_type": None},
                trip("2023-02-01 00:00:00", -5.0, passengers=1),  # February pickup in the January file
            ],
        ),
        env.source(
            "2023-02",
            [trip("2023-02-10 10:00:00", 20.2), trip("2023-03-01 00:00:00", 900.0)],  # March is not delivered.
        ),
    ]
    return reproduce.run_queries(files, cfg)


def test_months_follow_the_pickup_and_occupancy_needs_a_count_above_zero(results):
    columns = ("pickup_month", "trips", "flex_fare", "total_amount", "flex_fare_amount")
    columns += ("with_passenger_count", "passengers", "from_other_files")
    assert [tuple(row[column] for column in columns) for row in results["months"]] == [
        # 10.1 from the December file, then 1 + 2 + 3 + 3 + 4. Counts of 1, 2 and 4 passengers.
        ("2023-01", 6, 2, Decimal("23.1"), Decimal(6), 3, 7, 1),
        ("2023-02", 2, 0, Decimal("15.2"), None, 2, 2, 1),
    ]
    assert all(check_results(results).values())
    page = render_answers(results)
    assert "| 2023-01 | 6 | 33.3% | 23.10 | 3.00 | 4.28 | 50.0% | 2.333 | 1 |" in page
    assert not any("January–" in line for line in page)  # A single year has nothing to be compared with.


def test_tables_that_disagree_or_skip_a_month_are_named(results):
    both, gap = check_results(results)
    lost = results | {"recount": results["recount"][:1]}
    assert check_results(lost) == {both: False, gap: True}
    later = [results["months"][0], results["months"][1] | {"pickup_month": "2023-04"}]
    assert check_results(results | {"months": later, "recount": later}) == {both: True, gap: False}


def test_years_are_compared_on_the_same_months_and_in_three_populations(tmp_path):
    env = Environment(tmp_path, "default", "local")
    cfg = env.config("2023-02-01", "2025-04-01")
    metered, app = (lambda m: trip(f"{m}-10 10:00:00", 10.0)), (lambda m: trip(f"{m}-10 10:00:00", 9.0) | APP)
    unknown = lambda m: trip(f"{m}-10 10:00:00", 8.0, passengers=0)  # noqa: E731
    # In 2025 every month loses one counted trip and gains two others. 2023 has no January to compare.
    rows = {m: [metered(m)] * 4 if m < "2025" else [metered(m)] * 3 + [app(m), unknown(m)] for m in cfg.months()}
    results = reproduce.run_queries([env.source(month, rows[month]) for month in rows], cfg)
    page = render_answers(results)
    assert page[4:10] == [
        "| January–March | 2024 | 2025 | 2024 to 2025 |",
        "| --- | ---: | ---: | ---: |",
        "| All trips | 12 | 15 | **+25.0%** |",
        "| Outside Flex Fare | 12 | 12 | **+0.0%** |",
        "| With a passenger count | 12 | 9 | **−25.0%** |",
        "| Passenger coverage | 100.00% | 60.00% | |",
    ]
    assert "recorded trips rose 25.0%" in page[2] and "say that trips fell 25.0%" in page[2]


# The published page and the fixed totals. These checks need no TLC file.


def published_months() -> list[list[str]]:
    lines = (ROOT / "analysis/answers.md").read_text(encoding="utf-8").splitlines()
    rows = [[cell.strip() for cell in line[1:-1].split("|")] for line in lines if line.startswith("| 20")]
    return [[row[0], *(cell.replace(",", "") for cell in row[1:])] for row in rows]


def test_fixed_totals_add_up_the_published_page_and_name_the_approved_files():
    cfg = load_config(ROOT / "config/sdp.json")
    entries = load_manifest(cfg.manifest)
    months = published_months()
    assert [row[0] for row in months] == cfg.months()
    assert sum(int(row[1]) for row in months) == REFERENCE["trips"]
    assert sum(Decimal(row[3]) for row in months) == REFERENCE["total_amount"]
    assert sum(int(row[8]) for row in months) == REFERENCE["trips_from_other_files"]
    assert sum(entry.rows for entry in entries) == REFERENCE["file_rows"]
    assert [entry.file_name for entry in entries] == cfg.expected_files()
    assert versions_digest((entry.file_name, entry.sha256) for entry in entries) == REFERENCE_VERSIONS


def test_years_of_the_page_add_up_its_months():
    lines = (ROOT / "analysis/answers.md").read_text(encoding="utf-8").splitlines()
    months = published_months()
    last = months[-1][0]
    [header] = [line for line in lines if line.startswith(f"| {months_from_january(last)} |")]
    years = [cell.strip() for cell in header.split("|")[2:-2]]
    assert years == ["2023", "2024", "2025", "2026"]
    [total] = [line for line in lines if line.startswith("| All trips |")]
    trips = dict.fromkeys(years, 0)
    for month, count, *_ in months:
        if month[5:] <= last[5:]:
            trips[month[:4]] += int(count)
    assert [cell.strip() for cell in total.split("|")[2:-2]] == [f"{trips[year]:,}" for year in years]


def test_command_recomputes_the_page_from_the_cached_files():
    """Every line of the page, from 2.9 GB of files, in about a minute."""
    names = [f["file_name"] for f in json.loads((ROOT / "config/manifest.json").read_text(encoding="utf-8"))["files"]]
    if not all((ROOT / "data" / name).exists() for name in names):
        pytest.skip("Run python -m analysis.reproduce to cache the TLC files")
    reproduce.main([])
