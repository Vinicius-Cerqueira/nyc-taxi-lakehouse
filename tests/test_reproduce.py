"""Check the report SQL against hand-calculated values with DuckDB, without a JVM.

The SQL and PySpark reports share the same metric definitions. These expected values come
from the written rules, so an error made in both implementations still shows up here."""

import os
import subprocess
import sys
from decimal import Decimal
from pathlib import Path

import pytest
from conftest import TestEnvironment as Environment
from conftest import trip

pytest.importorskip("duckdb")
from analysis.report import render_answers
from analysis.reproduce import run_queries


def test_published_results_need_duckdb_only():
    """A reader who installs the base package has no Spark. Importing it anywhere would stop the runners."""
    code = (
        "import sys; sys.modules.update(pyspark=None, pyarrow=None); "
        "import analysis.app_trips, analysis.midtown, analysis.reproduce"
    )
    root = Path(__file__).resolve().parents[1]
    environment = dict(os.environ, PYTHONPATH=os.pathsep.join([str(root), str(root / "src")]))
    subprocess.run([sys.executable, "-c", code], env=environment, check=True)


@pytest.fixture
def results(tmp_path):
    env = Environment(tmp_path, "default", "local")
    files = [
        env.source(
            "2023-01",
            [trip("2023-01-01 00:00:00", 10.1), trip("2022-12-31 23:59:59", 500.0)],  # Start is included.
            style="january",
        ),
        env.source("2023-02", [trip("2023-02-10 10:00:00", 20.2)]),
        env.source("2023-03", [trip("2023-03-10 10:00:00", 30.0)]),
        env.source("2023-04", [trip("2023-04-10 10:00:00", -5.0), trip("2023-03-31 23:00:00", 10.0)]),
        env.source(
            "2023-05",
            [
                trip("2023-05-01 08:10:00", 1.0, passengers=2),
                trip("2023-05-02 08:20:00", 2.0, passengers=0),
                trip("2023-05-03 08:30:00", 3.0, passengers=None) | {"payment_type": 0},  # Flex Fare
                trip("2023-05-04 08:40:00", 4.0, passengers=4),
                trip("2023-05-05 09:00:00", 5.0, passengers=0),
                trip("2023-05-31 23:59:59", 6.0, passengers=1),
                trip("2023-06-01 00:00:00", 900.0, passengers=9),  # End is excluded.
            ],
        ),
    ]
    return run_queries(files)


def test_monthly_totals_use_the_pickup_month_and_a_half_open_window(results):
    totals = {r["pickup_month"]: (r["trips"], r["total_amount"]) for r in results["q1_monthly_totals"]}
    assert totals == {
        "2023-01": (1, Decimal("10.1")),
        "2023-02": (1, Decimal("20.2")),
        "2023-03": (2, Decimal("40")),  # 30 from the March file and 10 from the April file
        "2023-04": (1, Decimal("-5")),
        "2023-05": (6, Decimal("21")),
    }
    [average] = results["q1_average"]
    # (10.1 + 20.2 + 40 - 5 + 21) / 5 months, then the same sum over 11 trips
    assert average["amount_sum"] == Decimal("86.3")
    assert float(average["monthly_average"]) == pytest.approx(17.26)
    assert float(average["average_per_trip"]) == pytest.approx(86.3 / 11)


def test_hourly_volume_occupancy_and_coverage_use_different_denominators(results):
    hours = {r["pickup_hour"]: r for r in results["q2_by_hour"]}
    eight = hours[8]
    assert [eight[c] for c in ("trips", "nulls", "zeros", "eligible", "passengers")] == [4, 1, 1, 2, 6]
    assert eight["avg_passengers"] == pytest.approx(6 / 2)  # Eligible trips
    assert eight["recorded_passengers_per_day"] == pytest.approx(6 / 31)  # Calendar days
    assert eight["coverage"] == pytest.approx(2 / 4)  # All trips
    # Only a zero count was recorded at 09:00. The mean is unknown rather than zero.
    assert hours[9]["trips"] == 1 and hours[9]["avg_passengers"] is None
    # An hour without trips has no row, so a missing hour means zero recorded trips.
    assert sorted(hours) == [8, 9, 23]


def test_app_trips_and_passenger_coverage_by_pickup_month(results):
    columns = ("pickup_month", "trips", "total_amount", "flex_fare", "flex_fare_amount", "eligible")
    assert [tuple(row[c] for c in columns) for row in results["q3_channels"]] == [
        ("2023-01", 1, Decimal("10.1"), 0, 0, 1),
        ("2023-02", 1, Decimal("20.2"), 0, 0, 1),
        ("2023-03", 2, Decimal("40"), 0, 0, 2),
        ("2023-04", 1, Decimal("-5"), 0, 0, 1),
        ("2023-05", 6, Decimal("21"), 1, Decimal("3"), 3),  # Two zeros and one missing count
    ]
    assert "| 2023-05 | 6 | 1 | 16.67% | 3.00 | 3 | 50.00% |" in render_answers(results)


def test_missing_charge_is_counted_and_named_in_the_report(tmp_path, results):
    """US$ 40 and an unknown charge give US$ 20 per trip. The reader must see why."""
    env = Environment(tmp_path / "missing", "default", "local")
    months = [f"2023-{month:02d}" for month in range(1, 6)]
    rows = {month: [trip(f"{month}-10 10:00:00", 40.0)] for month in months}
    rows["2023-04"].append(trip("2023-04-11 10:00:00", None))
    answers = run_queries([env.source(month, rows[month]) for month in months])

    april = answers["q1_monthly_totals"][3]
    assert (april["trips"], april["total_amount"], april["missing_amounts"]) == (2, Decimal("40"), 1)
    assert "Trips without a recorded charge: 1 in 2023-04." in "\n".join(render_answers(answers))
    assert "without a recorded charge" not in "\n".join(render_answers(results))
