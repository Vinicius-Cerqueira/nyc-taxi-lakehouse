"""The days that a source lost: the reviewed list, the months they touch and TLC's own trips per day."""

from __future__ import annotations

import csv
import json
from datetime import date
from pathlib import Path

import pytest

from sdp.config import approved_files, load_config, load_manifest
from sdp.gaps import compare_with_indicator, days_with_gap, load_indicators, load_known_gaps, split_by_version

ROOT = Path(__file__).resolve().parents[1]
SEPTEMBER = "yellow_tripdata_2023-09.parquet"
GAP = {
    "service": "yellow",
    "fare_type": "other",
    "vendor_ids": [1, 2],
    "first": "2023-09-29 13:07",
    "last": "2023-09-30 23:59",
    "missing_records": [10, 20, 30],
    "missing_rides": [9, 19, 29],
    "missing_with_passengers": [8, 18, 28],
    "evidence": "analysis/missing_days.md",
    "observed_on": "2027-01-02",
    "files": {SEPTEMBER: "a" * 64},
}


@pytest.fixture
def listed(tmp_path):
    def write(*gaps: dict) -> Path:
        path = tmp_path / "gaps.json"
        path.write_text(json.dumps({"description": "Test", "gaps": gaps}), encoding="utf-8")
        return path

    return write


def test_a_gap_counts_its_days_in_its_month(listed):
    gaps = load_known_gaps(listed(GAP))
    assert [str(day) for day in gaps[0].days()] == ["2023-09-29", "2023-09-30"]
    assert days_with_gap(gaps, "yellow", "2023-09") == days_with_gap(gaps, "yellow", "2023-09", "other") == 2
    # The other fare, the other service and the other months lost nothing.
    assert days_with_gap(gaps, "yellow", "2023-09", "flex_fare") == 0
    assert days_with_gap(gaps, "green", "2023-09") == days_with_gap(gaps, "yellow", "2023-10") == 0


def test_a_day_in_two_gaps_counts_once(listed):
    """One provider can go quiet before the other."""
    first = GAP | {"vendor_ids": [1]}
    second = GAP | {"vendor_ids": [2], "first": "2023-09-30 00:00"}
    assert days_with_gap(load_known_gaps(listed(first, second)), "yellow", "2023-09") == 2


@pytest.mark.parametrize(
    "change, message",
    [
        ({"service": "blue"}, "unknown service"),
        ({"fare_type": "street"}, "unknown type of fare"),
        ({"vendor_ids": []}, "names no provider"),
        ({"last": "2023-09-28 00:00"}, "ends before it starts"),
        ({"last": "2023-10-02 23:59"}, "inside one month"),  # Its estimate could not be split between two months.
        ({"files": {}}, "names no file"),
        ({"missing_records": [20, 10, 30]}, "lowest, the middle and the highest"),
        ({"missing_rides": [1, 2]}, "lowest, the middle and the highest"),
    ],
)
def test_a_malformed_gap_is_refused(listed, change, message):
    with pytest.raises(ValueError, match=message):
        load_known_gaps(listed(GAP | change))


def test_a_gap_belongs_to_the_version_of_the_file_in_which_it_was_measured(listed):
    """A corrected file can bring the trips, and the estimate would then count them twice."""
    gaps = load_known_gaps(listed(GAP))
    august, november = ("yellow_tripdata_2023-08.parquet", "c" * 64), ("yellow_tripdata_2026-11.parquet", "d" * 64)
    original, correction = (SEPTEMBER, "a" * 64), (SEPTEMBER, "b" * 64)
    assert split_by_version(gaps, [august, original]) == (gaps, [])
    assert split_by_version(gaps, [august, correction]) == ([], gaps)
    assert split_by_version(gaps, [august, original, november]) == (gaps, [])  # A new month changes nothing here.
    assert split_by_version(gaps, [august]) == (gaps, [])  # A run that ends before it has no such month.


def test_a_month_is_judged_by_what_was_measured_and_not_by_what_is_shown():
    """April has 30,451 trips in 30 days, 1.5033 points above 1,000 a day. Rounded, it would be within the limit."""
    days = {"2023-01": 31, "2023-02": 28, "2023-03": 31}
    trips = {month: 1000 * number for month, number in days.items()} | {"2023-04": 30_451}
    indicators = {("yellow", month): 1000.0 for month in trips}
    [(month, here, usual)], without, unjudged = compare_with_indicator(trips, indicators, "yellow")
    assert (month, round(float(here), 4), usual, without, unjudged) == ("2023-04", 1.5033, 0, [], [])
    assert compare_with_indicator(trips | {"2023-04": 30_450}, indicators, "yellow") == ([], [], [])  # Exactly 1.5


def test_a_month_without_its_three_months_before_is_not_judged():
    """Without the number of April, May would be compared with January to March, and nobody would know."""
    trips = {f"2023-{number:02}": 1000 * days for number, days in enumerate((31, 28, 31, 30, 31, 30, 31, 31), start=1)}
    indicators = {("yellow", month): 1000.0 for month in trips if month != "2023-04"}
    assert compare_with_indicator(trips, indicators, "yellow") == ([], ["2023-04"], ["2023-05", "2023-06", "2023-07"])


def test_the_limit_names_three_yellow_months_and_one_green_month():
    """The published counts of every month, against TLC's own trips per day."""
    with (ROOT / "docs/missing-days/months.csv").open(encoding="utf-8", newline="") as lines:
        rows = list(csv.DictReader(lines))
    indicators = load_indicators(load_config(ROOT / "config/sdp.json").indicators)
    for service, expected in (("yellow", ["2023-09", "2026-06", "2026-07"]), ("green", ["2026-05"])):
        trips = {row["month"]: int(row["records"]) for row in rows if row["service"] == service}
        away, without, unjudged = compare_with_indicator(trips, indicators, service)
        assert ([month for month, _, _ in away], without, unjudged) == (expected, [], [])


def test_settings_without_these_files_have_no_gap_and_no_indicator():
    """The end-to-end tests and the drills write their own settings."""
    assert load_known_gaps("") == [] and load_indicators("") == {}


@pytest.mark.parametrize("settings", ["sdp.json", "green.json"])
def test_the_repository_declares_the_gap_of_2023_and_has_an_indicator_for_every_month(settings):
    """A change that approves another version of a file with a gap has to measure the gap again, or this fails."""
    cfg = load_config(ROOT / "config" / settings)
    gaps = load_known_gaps(cfg.known_gaps)
    [gap] = [gap for gap in gaps if (gap.service, gap.first.year) == ("yellow", 2023)]
    assert (gap.fare_type, gap.vendor_ids) == ("other", (1, 2))
    assert (gap.days()[0], gap.days()[-1]) == (date(2023, 9, 21), date(2023, 9, 24))
    assert all((ROOT / one.evidence).suffix == ".md" for one in gaps)
    assert split_by_version(gaps, approved_files(cfg, load_manifest(cfg.manifest))) == (gaps, [])
    mine = {name for one in gaps if one.service == cfg.service.name for name, _ in one.files}
    assert mine <= set(cfg.expected_files())
    indicators = load_indicators(cfg.indicators)
    assert {(cfg.service.name, month) for month in cfg.months()} <= indicators.keys()
    assert indicators["yellow", "2023-09"] == 104_100
