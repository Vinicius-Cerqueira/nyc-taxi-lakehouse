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
from sdp.gaps import KnownGap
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
    assert "\n".join(page).count("[OK]") == 3 and "2023-03" not in "\n".join(page)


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


def test_probable_duplicates_are_reported_above_a_share_of_the_month():
    """One provider sends some Flex Fare rides twice since July 13, 2026. Nothing else in the files says so."""
    months = [
        month("2026-06", 1_000_000, 700_000, recorded_twice=1000, amount_recorded_twice=Decimal("9")),  # The limit
        month("2026-07", 3_530_109, 2_551_780, recorded_twice=58_380, amount_recorded_twice=Decimal("1457753.4")),
        month("2026-08", 3_336_716, 2_408_057, recorded_twice=86_858, amount_recorded_twice=Decimal("2147386.22")),
    ]
    [note] = report.twice_note(months, CFG.max_recorded_twice)
    assert note.startswith("- **Probable duplicate records**: 145,238 records with US$ 3,605,139.62 seem to repeat a ride")
    assert "in 2026-07, 2026-08." in note
    assert "The highest share is 2.6%, in 2026-08" in note
    assert report.twice_note(months[:1], CFG.max_recorded_twice) == []


def test_late_trips_keep_the_last_two_months_open():
    page = "\n".join(report.render_answers({"same_months": [], "months": [month(f"2023-0{m}", 9, 9) for m in range(1, 6)]}))
    assert "so 2023-04 and 2023-05 can still change" in page


def answers(rides: dict[str, tuple[int, int]], recount=()) -> list[str]:
    """Render the page for January to March of these years, given their Flex Fare and other rides."""
    years = [
        {"year": name, "trips": flex + other, "rides": flex + other, "flex_rides": flex, "other_rides": other}
        | {"with_passenger_count": other}
        for name, (flex, other) in rides.items()
    ]
    months = [month(f"{max(rides)}-0{number}", 9, 9) for number in (1, 2, 3)]
    return report.render_answers({"same_months": years, "months": months, "recount": recount})


def test_last_year_is_split_between_flex_fare_and_the_other_rides():
    """Growth since the first year can hide a fall in the last one."""
    page = answers({"2023": (10, 70), "2025": (40, 60), "2026": (50, 45)})
    start = page.index("| Estimated rides, January–March | 2025 | 2026 | Change | Change in % |")
    assert page[start + 2 : start + 5] == [
        "| Flex Fare | 40 | 50 | +10 | +25.0% |",
        "| Other fares | 60 | 45 | −15 | −25.0% |",
        "| All | 100 | 95 | **−5** | **−5.0%** |",
    ]
    [text] = [line for line in page if line.startswith("**In the last year")]
    assert "estimated rides fell 5.0%" in text and "Flex Fare rides rose 25.0% and the others fell 25.0%" in text
    assert "From January–March 2025 to January–March 2026" in text


def test_year_before_that_is_incomplete_is_not_replaced_by_an_older_one():
    """The query leaves out a year without all the months. 2024 to 2026 would not be the last year."""
    page = "\n".join(answers({"2023": (10, 70), "2024": (40, 60), "2026": (50, 45)}))
    assert "Estimated rides, January–March" not in page
    assert "There is no comparison with 2025, because not all of its months from January–March are here." in page


def test_change_from_zero_has_no_percentage():
    assert report.change(0, 5) == "n/a" and report.movement(0, 5) == "went from 0 to 5"
    page = answers({"2025": (0, 60), "2026": (5, 60)})
    assert "| Flex Fare | 0 | 5 | +5 | n/a |" in page
    assert "| Other fares | 60 | 60 | +0 | +0.0% |" in page


def test_rides_of_an_unknown_fare_type_fail_the_report():
    """The change of the year is explained by two parts. A third one would leave the explanation short."""
    good = {"year": "2026", "rides": 100, "flex_rides": 40, "other_rides": 60}
    results = {"same_months": [good], "months": [month("2026-01", 9, 9)], "recount": [month("2026-01", 9, 9)]}
    name = "Flex Fare and the other rides add up to all rides in every year"
    assert report.check_results(results)[name] is True
    assert report.check_results(results | {"same_months": [good | {"other_rides": 59}]})[name] is False


def test_filter_on_the_passenger_count_is_explained_by_what_it_drops():
    """The rows that the filter keeps fell. The ones without a count, which it drops, grew more."""

    def counted(name, above, zero, missing):
        return {"pickup_month": name, "trips": above + zero + missing, "with_passenger_count": above} | {
            "zero_count": zero,
            "missing_count": missing,
        }

    recount = [
        counted("2023-01", 50, 6, 1),
        counted("2023-03", 30, 2, 1),
        counted("2023-04", 999, 999, 999),  # The last year does not have this month yet.
        counted("2024-01", 999, 999, 999),
        counted("2026-02", 72, 1, 30),
    ]
    page = answers({"2023": (2, 88), "2024": (9, 99), "2026": (30, 73)}, recount)
    start = page.index("| Passenger count, January–March | 2023 | 2026 | Change |")
    assert page[start + 2 : start + 6] == [
        "| Above zero | 80 | 72 | −8 |",
        "| Zero or less | 8 | 1 | −7 |",
        "| Missing | 2 | 30 | +28 |",
        "| All trip records | 90 | 103 | **+13** |",
    ]


def test_changes_are_rounded_once_and_said_in_words():
    assert report.change(1000, 1171) == "+17.1%"
    assert report.change(1000, 897) == "−10.3%"
    assert report.change(20_000, 23_430) == "+17.2%"  # 17.15 rounds away from zero, as readers expect.
    assert report.movement(1000, 909) == "fell 9.1%" and report.movement(1000, 1171) == "rose 17.1%"


@pytest.mark.parametrize(
    "before, after, expected",
    [
        ((10, 20, 30), (0, 0, 0), ("+0.0%", "−7.7% to +9.1%")),  # From 100 to 120, or from 120, 130 and 110
        ((0, 0, 0), (10, 20, 30), ("+40.0%", "+30.0% to +50.0%")),
        ((10, 20, 30), (10, 20, 30), ("+16.7%", "+0.0% to +36.4%")),  # 140 of 120. The ends are 130 of 130 and 150 of 110
    ],
)
def test_trips_that_are_missing_from_the_base_make_a_change_smaller(before, after, expected):
    """The lowest change has the most trips in the first year and the fewest in the last one."""
    assert report.filled_changes(100, 120, before, after) == expected


def test_estimates_are_said_with_three_digits():
    counts = (391_694, 1_172, 1_175, 999, 20)
    assert [report.about(count) for count in counts] == ["392,000", "1,170", "1,180", "999", "20"]


@pytest.mark.parametrize(
    "first, last, said",
    [
        ((2023, 9, 21), (2023, 9, 24), "September 21 to 24, 2023"),
        ((2023, 9, 29), (2023, 10, 2), "September 29 to October 2, 2023"),
        ((2023, 12, 30), (2024, 1, 2), "December 30, 2023 to January 2, 2024"),
        ((2023, 9, 21), (2023, 9, 21), "September 21, 2023"),
    ],
)
def test_range_of_days_names_each_month_and_year_once(first, last, said):
    assert report.day_range(date(*first), date(*last)) == said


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


def known_gap(first: str, last: str, service: str = "yellow", with_passengers=(5, 10, 20)) -> KnownGap:
    return KnownGap(
        service,
        "other",
        (1, 2),
        datetime.fromisoformat(first),
        datetime.fromisoformat(last),
        (10, 20, 30),
        (10, 20, 30),
        with_passengers,
        "analysis/missing_days.md",
        date(2027, 1, 2),
        (("yellow_tripdata_2023-09.parquet", "a" * 64),),
    )


def test_a_gap_in_a_compared_period_follows_the_first_answer():
    years = [
        {"year": "2023", "trips": 80, "rides": 80, "flex_rides": 10, "other_rides": 70, "with_passenger_count": 70},
        {"year": "2026", "trips": 95, "rides": 95, "flex_rides": 50, "other_rides": 45, "with_passenger_count": 45},
    ]
    months = [month(f"2026-0{number}", 9, 9) for number in (1, 2, 3)]
    results = {"same_months": years, "months": months, "recount": []}
    plain = report.render_answers(results)
    page = report.render_answers(results, [known_gap("2023-02-27 13:00", "2023-02-28 23:59")])
    [start] = [number for number, line in enumerate(page) if line.startswith("**The files of")]
    assert "**The files of February 2023 are short.** About 20 records are missing." in page[start]
    assert page[:start] + page[start + 8 :] == plain
    # 95 against 80 as published. Against 80 + 20 with the middle estimate, and 80 + 30 and 80 + 10 around it.
    assert page[start + 2 : start + 7] == [
        "| January–March, 2023 to 2026 | Published | Gap filled | Lowest and highest |",
        "| --- | ---: | ---: | ---: |",
        "| Trip records | +18.8% | **−5.0%** | −13.6% to +5.6% |",
        "| Estimated rides | +18.8% | **−5.0%** | −13.6% to +5.6% |",
        "| Records with a passenger count above zero | −35.7% | **−43.8%** | −50.0% to −40.0% |",
    ]
    assert start < page.index("## What changed in the last year?")
    assert start > next(n for n, line in enumerate(page) if line.startswith("| Passenger count,"))
    # Outside January to March, in a year that is not compared, or of green taxis.
    for first, service in (("2023-04-01", "yellow"), ("2024-02-01", "yellow"), ("2023-02-01", "green")):
        assert report.render_answers(results, [known_gap(f"{first} 00:00", f"{first} 23:59", service)]) == plain


def test_the_head_of_the_report_names_the_gaps_of_the_published_months():
    months = [month("2023-08", 9, 9), month("2023-09", 9, 9)]
    gaps = [
        known_gap("2023-09-21 13:07", "2023-09-24 23:59"),
        known_gap("2023-10-01 00:00", "2023-10-01 23:59"),  # Not published
        known_gap("2023-08-01 00:00", "2023-08-01 23:59", "green"),
    ]
    [note] = report.gap_note(gaps, months)
    assert "from September 21, 2023 at 13:07 to September 24, 2023 at 23:59" in note
    assert "About 20 records of providers 1 and 2" in note
    assert report.gap_note(gaps, months[:1]) == []
    [note] = report.changed_gap_note(gaps[:1])
    assert "`yellow_tripdata_2023-09.parquet`" in note and "adds no estimate" in note


def test_a_month_that_leaves_the_official_trips_per_day_is_named():
    """April has 30 days. Its 29,520 records are 984 a day, against 1,000, 1.6 points under the three months before."""
    per_day = {"2023-01": 100, "2023-02": 100, "2023-03": 100, "2023-04": Decimal("98.4"), "2023-05": Decimal("101.5")}
    days = {"2023-01": 31, "2023-02": 28, "2023-03": 31, "2023-04": 30, "2023-05": 31}
    months = [month(name, int(count * days[name] * 10), 0) for name, count in per_day.items()]
    official = {("yellow", name): 1000.0 for name in per_day} | {("green", "2023-05"): 1.0}
    [note] = report.indicator_note(months, official, "yellow")
    assert "more than 1.5 points" in note and "2023-04 (−1.60% against +0.00%)" in note
    assert "2023-05" not in note  # 1.5 points are within the limit.
    del official["yellow", "2023-05"]
    assert report.indicator_note(months[:3], official, "yellow") == []
    _, missing = report.indicator_note(months, official, "yellow")
    assert "2023-05" in missing and "2023-04" not in missing and "cannot be compared" not in missing
    del official["yellow", "2023-03"]
    [missing] = report.indicator_note(months, official, "yellow")
    assert "not copied for 2023-03, 2023-05" in missing and "2023-04 cannot be compared" in missing
