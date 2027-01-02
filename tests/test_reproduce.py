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
        "import analysis.app_trips, analysis.green, analysis.midtown, analysis.missing_days, analysis.reproduce, "
        "analysis.ride_key, validation.recount"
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
                trip("2023-01-07 08:50:00", 5.0) | APP,
                trip("2023-01-07 08:50:00", 5.5),  # The same ride sent again as an ordinary trip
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
    columns = ("pickup_month", "trips", "rides", "flex_fare", "total_amount", "flex_fare_amount")
    columns += ("with_passenger_count", "passengers", "from_other_files", "recorded_twice", "amount_recorded_twice")
    assert [tuple(row[column] for column in columns) for row in results["months"]] == [
        # 10.1 from the December file, then 1 + 2 + 3 + 3 + 4 + 5 + 5.5. Counts of 1, 2, 4 and 1 passengers.
        # The two rides of 08:30 and 08:50 have a second record, of 3 and 5.5.
        ("2023-01", 8, 6, 3, Decimal("33.6"), Decimal(11), 4, 8, 1, 2, Decimal("8.5")),
        ("2023-02", 2, 2, 0, Decimal("15.2"), None, 2, 2, 1, 0, 0),
    ]
    assert all(check_results(results).values())
    page = render_answers(results)
    assert "| 2023-01 | 8 | 6 | 37.5% | 0.0 | 3.67 | 4.52 | 50.0% | 1 | 2 |" in page
    assert not any("January–" in line for line in page)  # A single year has nothing to be compared with.


def test_tables_that_disagree_or_skip_a_month_are_named(results):
    both, gap, parts = check_results(results)
    lost = results | {"recount": results["recount"][:1]}
    assert check_results(lost) == {both: False, gap: True, parts: True}
    later = [results["months"][0], results["months"][1] | {"pickup_month": "2023-04"}]
    assert check_results(results | {"months": later, "recount": later}) == {both: True, gap: False, parts: True}


def test_years_are_compared_on_the_same_months_and_in_three_populations(tmp_path):
    env = Environment(tmp_path, "default", "local")
    cfg = env.config("2023-02-01", "2025-04-01")
    def deliver(month, *rows):
        """Write trips of this month as (day, charge, other fields)."""
        return env.source(month, [trip(f"{month}-{day} 10:00:00", charge) | changes for day, charge, changes in rows])

    before = [(day, 10.0, {}) for day in (10, 11, 12, 13)]
    # Later, every month has two ordinary rides, one of them with a refund, a Flex Fare ride with a second record
    # and a ride without a usable passenger count. 2023 has no January to compare.
    after = [(10, 10.0, {}), (11, 10.0, {}), (11, -10.0, {}), (12, 9.0, APP), (12, 9.5, {}), (13, 8.0, {"passenger_count": 0})]
    files = [deliver(month, *(before if month < "2025" else after)) for month in cfg.months()]
    page = render_answers(reproduce.run_queries(files, cfg))
    assert page[4:11] == [
        "| January–March | 2024 | 2025 | 2024 to 2025 |",
        "| --- | ---: | ---: | ---: |",
        "| Trip records | 12 | 18 | **+50.0%** |",
        "| Estimated rides | 12 | 12 | **+0.0%** |",
        "| Estimated rides outside Flex Fare | 12 | 9 | **−25.0%** |",
        "| Records with a passenger count above zero | 12 | 12 | **+0.0%** |",
        "| Passenger coverage | 100.00% | 66.67% | |",
    ]
    assert "records rose 50.0%." in page[2] and "outside Flex Fare they fell 25.0%" in page[2]
    # Each of the three months has one Flex Fare ride more and one other ride less, out of four.
    assert "| Flex Fare | 0 | 3 | +3 | n/a |" in page and "| All | 12 | 12 | **+0** | **+0.0%** |" in page
    assert "| Zero or less | 0 | 3 | +3 |" in page and "| Missing | 0 | 3 | +3 |" in page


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
    columns = ((1, "trips"), (2, "rides"), (8, "trips_from_other_files"), (9, "trips_recorded_twice"))
    for column, name in columns:
        assert sum(int(row[column]) for row in months) == REFERENCE[name]
    millions = sum(Decimal(row[4]) for row in months)  # Each month is rounded to 0.1 million.
    assert abs(millions * 1_000_000 - REFERENCE["total_amount"]) < 50_000 * len(months)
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
    for column, name in ((1, "Trip records"), (2, "Estimated rides")):
        totals = dict.fromkeys(years, 0)
        for row in months:
            if row[0][5:] <= last[5:]:
                totals[row[0][:4]] += int(row[column])
        line = next(line for line in lines if line.startswith(f"| {name} |"))  # The first table with that row
        assert [cell.strip() for cell in line.split("|")[2:-2]] == [f"{totals[year]:,}" for year in years]


def test_command_recomputes_the_page_and_the_fixed_totals_from_the_cached_files(capsys):
    """Every line of the page, from 2.9 GB of files, in about three minutes."""
    names = [f["file_name"] for f in json.loads((ROOT / "config/manifest.json").read_text(encoding="utf-8"))["files"]]
    if not all((ROOT / "data" / name).exists() for name in names):
        pytest.skip("Run python -m analysis.reproduce to cache the TLC files")
    reproduce.main(["--references"])
    printed = capsys.readouterr().out.splitlines()
    assert [line for line in printed if line.startswith('"')] == [f'"{k}": {v!r}' for k, v in REFERENCE.items()]
    assert f"versions: {REFERENCE_VERSIONS}" in printed
