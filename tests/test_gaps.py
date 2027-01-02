"""The days that a source lost: the reviewed list, the months they touch and TLC's own trips per day."""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import pytest

from sdp.config import load_config
from sdp.gaps import days_with_gap, load_indicators, load_known_gaps

ROOT = Path(__file__).resolve().parents[1]
GAP = {
    "service": "yellow",
    "fare_type": "other",
    "vendor_ids": [1, 2],
    "first": "2023-09-29 13:07",
    "last": "2023-10-02 23:59",
    "missing_records": [10, 20, 30],
    "missing_rides": [9, 19, 29],
    "missing_with_passengers": [8, 18, 28],
    "evidence": "analysis/missing_days.md",
    "observed_on": "2027-01-02",
}


@pytest.fixture
def listed(tmp_path):
    def write(*gaps: dict) -> Path:
        path = tmp_path / "gaps.json"
        path.write_text(json.dumps({"description": "Test", "gaps": gaps}), encoding="utf-8")
        return path

    return write


def test_a_gap_counts_its_days_in_each_month_that_it_touches(listed):
    gaps = load_known_gaps(listed(GAP))
    assert [str(day) for day in gaps[0].days()] == ["2023-09-29", "2023-09-30", "2023-10-01", "2023-10-02"]
    assert days_with_gap(gaps, "yellow", "2023-09") == days_with_gap(gaps, "yellow", "2023-10") == 2
    assert days_with_gap(gaps, "yellow", "2023-09", "other") == 2
    # The other fare, the other service and the other months lost nothing.
    assert days_with_gap(gaps, "yellow", "2023-09", "flex_fare") == 0
    assert days_with_gap(gaps, "green", "2023-09") == days_with_gap(gaps, "yellow", "2023-11") == 0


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
        ({"missing_records": [20, 10, 30]}, "lowest, the middle and the highest"),
        ({"missing_rides": [1, 2]}, "lowest, the middle and the highest"),
    ],
)
def test_a_malformed_gap_is_refused(listed, change, message):
    with pytest.raises(ValueError, match=message):
        load_known_gaps(listed(GAP | change))


def test_settings_without_these_files_have_no_gap_and_no_indicator():
    """The end-to-end tests and the drills write their own settings."""
    assert load_known_gaps("") == [] and load_indicators("") == {}


@pytest.mark.parametrize("settings", ["sdp.json", "green.json"])
def test_the_repository_declares_the_gap_of_2023_and_has_an_indicator_for_every_month(settings):
    cfg = load_config(ROOT / "config" / settings)
    [gap] = load_known_gaps(cfg.known_gaps)
    assert (gap.service, gap.fare_type, gap.vendor_ids) == ("yellow", "other", (1, 2))
    assert (gap.days()[0], gap.days()[-1]) == (date(2023, 9, 21), date(2023, 9, 24))
    assert (ROOT / gap.evidence).suffix == ".md"
    indicators = load_indicators(cfg.indicators)
    assert {(cfg.service.name, month) for month in cfg.months()} <= indicators.keys()
    assert indicators["yellow", "2023-09"] == 104_100
