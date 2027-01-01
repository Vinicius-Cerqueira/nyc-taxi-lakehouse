"""Check what the report says, how it rounds and when it warns."""

from __future__ import annotations

import time
import uuid
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import pytest

from analysis import report
from analysis.run_analysis import run_queries, utc
from sdp.config import Config, load_config
from validation.reference import MONTHLY_CONTRACT

ROOT = Path(__file__).resolve().parents[1]
CFG = load_config(ROOT / "config/sdp.json")


def month(name, trips, counted, **other):
    """Write one row of the months query."""
    row = {"rides": trips, "flex_fare": trips - counted, "total_amount": Decimal(10), "flex_fare_amount": None}
    row |= {"passengers": counted, "from_other_files": 0, "recorded_twice": 0, "amount_recorded_twice": 0}
    return {"pickup_month": name, "trips": trips, "with_passenger_count": counted, **row, **other}


@pytest.mark.spark
def test_report_queries_run_on_spark_and_both_gold_tables_agree(spark):
    """The expected values of this SQL are in test_reproduce.py. Here the same text has to run on Spark."""
    view = f"gold_{uuid.uuid4().hex[:8]}"
    trips = [
        (datetime(2023, 1, 31, 23, 59, 59), 2, 10.1),
        (datetime(2023, 1, 31, 23, 59, 59), None, 0.2),
        (datetime(2023, 2, 1), 0, -5.0),
        (datetime(2023, 3, 1), 1, 99.0),  # March is not delivered yet.
    ]
    spark.createDataFrame(
        trips, "tpep_pickup_datetime TIMESTAMP_NTZ, passenger_count BIGINT, total_amount DOUBLE"
    ).createOrReplaceTempView(view)
    monthly = [
        ("2023-01", "flex_fare", 1, 1, Decimal("0.2"), 0, 0, 1, 1, Decimal("10.1")),
        ("2023-01", "other", 1, 0, Decimal("10.1"), 1, 2, 0, 0, Decimal(0)),
        ("2023-02", "other", 1, 1, Decimal("-5"), 0, 0, 0, 0, Decimal(0)),
        ("2023-03", "other", 1, 1, Decimal("99"), 1, 1, 1, 0, Decimal(0)),
    ]
    spark.createDataFrame(
        monthly,
        ", ".join(f"{name} {kind}" for name, kind in MONTHLY_CONTRACT.items()),
    ).createOrReplaceTempView(f"{view}_monthly")
    try:
        results = run_queries(spark, ROOT / "analysis" / "answers.sql", view, f"{view}_monthly", "2023-02")
    finally:
        spark.catalog.dropTempView(view)
        spark.catalog.dropTempView(f"{view}_monthly")

    assert all(report.check_results(results).values())
    page = report.render(results, report.check_results(results))
    assert "| 2023-01 | 2 | 1 | 50.0% | 0.0 | 0.20 | 10.10 | 50.0% | 1 | 1 |" in page
    assert "| 2023-02 | 1 | 1 | 0.0% | 0.0 | no trips | -5.00 | 0.0% | 0 | 0 |" in page
    assert "\n".join(page).count("[OK]") == 2 and "2023-03" not in "\n".join(page)


def test_low_passenger_coverage_names_the_first_month_and_the_worst():
    months = [
        month("2024-02", 1000, 927),
        month("2024-03", 1000, 870),
        month("2024-04", 1000, 900),  # Exactly at the limit
        month("2026-02", 1000, 695),
        month("2026-06", 1000, 733),
    ]
    [note] = report.coverage_note(months, CFG.min_passenger_coverage)
    assert "3 of 5 months are below 90%, from 2024-03 (87.0%) on" in note
    assert "The lowest is 2026-02 (69.5%)" in note
    assert report.coverage_note(months, 0.6) == []


def test_a_jump_in_the_average_charge_names_the_fare_and_both_values():
    """In December 2025 the recorded charge of a Flex Fare trip more than doubled, in files with the same schema."""

    def charges(name, flex, other):
        """Write ten Flex Fare trips and 20 others with these average charges."""
        flex_amount = 10 * Decimal(flex)
        total = flex_amount + 20 * Decimal(other)
        return month(name, 30, 20, flex_fare=10, flex_fare_amount=flex_amount, total_amount=total)

    months = [charges("2025-10", "20", "29"), charges("2025-11", "15", "29"), charges("2025-12", "34.16", "30")]
    [note] = report.charge_note(months, CFG.max_charge_change)
    assert "Flex Fare from US$ 15.00 to US$ 34.16 in 2025-12" in note
    assert "2025-11" not in note  # A fall of exactly 25% is within the limit.
    assert "Other fares" not in note
    assert report.charge_note(months[:2], CFG.max_charge_change) == []
    assert report.charge_note([month("2023-01", 9, 9), months[0]], 0.25) != []  # Only one fare has an average.


def test_rides_recorded_twice_are_reported_above_a_share_of_the_month():
    """One provider sends some Flex Fare rides twice since July 13, 2026. Nothing else in the files says so."""
    months = [
        month("2026-06", 1_000_000, 700_000, recorded_twice=1000, amount_recorded_twice=Decimal("9")),  # The limit
        month("2026-07", 3_530_109, 2_551_780, recorded_twice=58_380, amount_recorded_twice=Decimal("1457753.4")),
        month("2026-08", 3_336_716, 2_408_057, recorded_twice=86_858, amount_recorded_twice=Decimal("2147386.22")),
    ]
    [note] = report.twice_note(months, CFG.max_recorded_twice)
    assert "145,238 records with US$ 3,605,139.62 repeat a ride, in 2026-07, 2026-08." in note
    assert "The highest share is 2.6%, in 2026-08" in note
    assert report.twice_note(months[:1], CFG.max_recorded_twice) == []


def test_late_trips_keep_the_last_two_months_open():
    page = "\n".join(report.render_answers({"same_months": [], "months": [month(f"2023-0{m}", 9, 9) for m in range(1, 6)]}))
    assert "so 2023-04 and 2023-05 can still change" in page


def test_changes_are_rounded_once_and_said_in_words():
    assert report.change(1000, 1171) == "+17.1%"
    assert report.change(1000, 897) == "−10.3%"
    assert report.change(20_000, 23_430) == "+17.2%"  # 17.15 rounds away from zero, as readers expect.
    assert report.movement(1000, 909) == "fell 9.1%" and report.movement(1000, 1171) == "rose 17.1%"


@pytest.mark.parametrize("name", ["min_passenger_coverage", "max_charge_change", "max_recorded_twice"])
@pytest.mark.parametrize("limit", [90, -0.1])
def test_warning_limits_are_shares_between_zero_and_one(name, limit):
    """90 instead of 0.9 would make every report warn, or none."""
    names = ("approvals", "replaced", "bronze", "silver", "gold", "gold_monthly", "publications", "rejections")
    with pytest.raises(ValueError, match=name):
        Config(
            manifest="",
            landing="",
            start=date(2023, 1, 1),
            end=date(2023, 6, 1),
            **{name: limit},
            **dict.fromkeys(names, ""),
        )


@pytest.mark.skipif(not hasattr(time, "tzset"), reason="Windows cannot change the time zone of a process")
def test_report_times_are_converted_to_utc(monkeypatch):
    """A machine in UTC, such as a CI runner, would hide a missing conversion."""
    monkeypatch.setenv("TZ", "America/New_York")
    time.tzset()
    try:
        assert utc(datetime(2026, 12, 18, 5, 3)) == "2026-12-18 10:03 UTC"
    finally:
        monkeypatch.undo()
        time.tzset()
