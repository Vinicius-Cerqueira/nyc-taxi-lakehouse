"""Tell a day that the source lost from a day on which the city stopped, in series made by hand. No Spark here.

The last test counts the trips of each day in the real files, with DuckDB."""

from __future__ import annotations

from datetime import date, datetime, timedelta
from pathlib import Path

import pytest

from sdp.completeness import QuietDay, quiet_days, undeclared
from sdp.config import load_config, load_manifest
from sdp.gaps import KnownGap, load_known_gaps

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data"
FIRST, LAST = date(2023, 7, 1), date(2023, 11, 30)
FRIDAY = date(2023, 9, 22)
WEEK = timedelta(days=7)


def days_from(first: date, last: date) -> list[date]:
    return [first + timedelta(days=n) for n in range((last - first).days + 1)]


def series(service: str, provider: int, trips: int, changed: dict | None = None, fare_type: str = "other") -> list[dict]:
    """Give a provider the same trips every day, and other counts on the changed days. None is a day without a row."""
    counts = dict.fromkeys(days_from(FIRST, LAST), trips) | (changed or {})
    names = {"service": service, "VendorID": provider, "fare_type": fare_type}
    return [names | {"pickup_day": day, "records": count} for day, count in counts.items() if count is not None]


YELLOW, GREEN = series("yellow", 1, 10_000), series("green", 2, 2_000)


def found(*providers: list[dict]) -> list[tuple]:
    """Name the quiet days of these providers, without the levels."""
    quiet = quiet_days([row for rows in providers for row in rows], FIRST, LAST)
    return [(str(one.day), one.service, one.provider) for one in quiet]


# The rule


def test_provider_that_stops_while_the_other_service_goes_on_is_found_with_both_levels():
    volumes = [*series("yellow", 1, 10_000, {FRIDAY: 100}), *series("yellow", 2, 50_000), *series("green", 2, 2_000, {FRIDAY: 1_900})]
    assert quiet_days(volumes, FIRST, LAST) == [QuietDay(FRIDAY, "yellow", 1, level=0.01, control=0.95)]


def test_either_service_can_be_the_one_that_is_short():
    assert found(YELLOW, series("green", 2, 2_000, {FRIDAY: 0})) == [("2023-09-22", "green", 2)]


def test_day_without_any_row_counts_as_zero():
    """Provider 2 has no record at all on September 22 and 23, 2023, so the view has no row to look at."""
    assert found(series("yellow", 2, 50_000, {FRIDAY: None}), GREEN) == [("2023-09-22", "yellow", 2)]


@pytest.mark.parametrize("yellow, green", [(700, 200), (3_900, 920)], ids=["blizzard", "christmas"])
def test_day_on_which_both_services_fall_is_not_a_gap(yellow, green):
    """A blizzard leaves a tenth of the trips, and Christmas less than half. Yellow alone would look like a gap."""
    assert found(series("yellow", 1, 10_000, {FRIDAY: yellow}), series("green", 2, 2_000, {FRIDAY: green})) == []


def test_weekdays_are_compared_with_the_same_weekday():
    """This provider has three tenths of its trips on Sundays. The other service makes no difference between days."""
    sundays = {day: 3_000 for day in days_from(FIRST, LAST) if day.weekday() == 6}
    assert found(series("yellow", 1, 10_000, sundays), GREEN) == []


@pytest.mark.parametrize(
    "usual, trips, control, quiet",
    [
        (1_000, 399, 1_500, True),
        (1_000, 400, 1_500, False),  # 40% is not under 40%.
        (1_000, 399, 1_499, False),  # The other service is under 75% of its own.
        (999, 0, 2_000, False),  # Too small to say anything
    ],
)
def test_limits(usual, trips, control, quiet):
    days = found(series("yellow", 1, usual, {FRIDAY: trips}), series("green", 2, 2_000, {FRIDAY: control}))
    assert days == ([("2023-09-22", "yellow", 1)] if quiet else [])


def test_other_service_is_judged_by_all_its_providers_together():
    """One of its small providers can stop on the same day. Without the large one, there is nothing to compare with."""
    silent = series("yellow", 1, 10_000, {FRIDAY: 0})
    small, large = (series("green", provider, trips, {FRIDAY: 0}) for provider, trips in ((1, 200), (2, 1_800)))
    assert found(silent, small, series("green", 2, 1_800)) == [("2023-09-22", "yellow", 1)]
    assert found(silent, large, series("green", 1, 200)) == []
    assert found(silent) == []


def test_only_trips_outside_flex_fare_count():
    """In September 2023 the Flex Fare trips of both providers went on."""
    going_on, silent = (series("yellow", 1, 90_000, changed, "flex_fare") for changed in ({}, {FRIDAY: 0}))
    assert found(series("yellow", 1, 10_000, {FRIDAY: 0}), going_on, GREEN) == [("2023-09-22", "yellow", 1)]
    assert found(YELLOW, silent, GREEN) == []


@pytest.mark.parametrize("day", [FIRST, FIRST + WEEK, LAST - WEEK, LAST], ids=str)
def test_ends_of_the_window_are_compared_with_the_weeks_that_they_have(day):
    """As zeros, the weeks outside would halve the usual level, and 30% of the trips would pass for 60%.

    The last file always brings a few trips of the next month. Those days are not days of the window."""
    early = {LAST + n * WEEK: 1 for n in range(1, 5)}
    assert found(series("yellow", 1, 10_000, {day: 3_000} | early), GREEN) == [(str(day), "yellow", 1)]


def test_long_silence_is_found_at_its_ends():
    """This records a limit. In the middle of seven weeks without trips, most of the weeks around have none either."""
    silent = days_from(date(2023, 8, 15), date(2023, 10, 2))
    days = found(series("yellow", 1, 10_000, dict.fromkeys(silent)), GREEN)
    assert [day for day, _, _ in days] == [str(day) for day in (*silent[:7], *silent[-7:])]


def test_provider_that_closes_or_passes_its_taxis_on_is_named_too():
    """This records another limit. No trip is missing here, and only a person can know that. See docs/operations.md.

    To ask for normal weeks on both sides would leave these days out, and also a provider that is lost for a month."""
    before, after = days_from(FIRST, FRIDAY - timedelta(days=1)), days_from(FRIDAY, LAST)
    closes = series("yellow", 1, 10_000, dict.fromkeys(after, 0))
    takes_over = series("yellow", 7, 10_000, dict.fromkeys(before, 0))
    first_week = [(str(day), "yellow", 1) for day in after[:7]]
    assert found(closes, GREEN) == first_week
    assert found(closes, takes_over, GREEN) == [*((str(day), "yellow", 7) for day in before[-7:]), *first_week]


# What the reviewed list declares


def gap(service="yellow", providers=(1, 2), fare_type="other", last="2023-09-24 23:59") -> KnownGap:
    estimate = (1, 2, 3)
    first, last = datetime(2023, 9, 21, 13, 7), datetime.fromisoformat(last)
    files = (("yellow_tripdata_2023-09.parquet", "a" * 64),)
    return KnownGap(service, fare_type, providers, first, last, estimate, estimate, estimate, "page.md", date(2027, 1, 2), files)


QUIET = [QuietDay(FRIDAY, "yellow", 1, level=0.001, control=0.971), QuietDay(FRIDAY, "yellow", 2, level=0.0, control=0.971)]


def test_declared_day_is_not_reported():
    assert undeclared(QUIET, [gap()]) == []


@pytest.mark.parametrize(
    "gaps, providers",
    [
        ([], [1, 2]),
        ([gap(providers=(2,))], [1]),
        ([gap(service="green")], [1, 2]),
        ([gap(fare_type="flex_fare")], [1, 2]),
        ([gap(last="2023-09-21 23:59")], [1, 2]),
    ],
    ids=["nothing", "another_provider", "another_service", "another_fare", "another_day"],
)
def test_gap_declares_only_its_own_provider_service_fare_and_days(gaps, providers):
    assert undeclared(QUIET, gaps) == [
        f"yellow provider {provider} on 2023-09-22: 0% of its usual trips, and the other service had 97% of its own"
        for provider in providers
    ]


# The real files

SETTINGS = [load_config(ROOT / "config" / name) for name in ("sdp.json", "green.json")]
FILES = {cfg.service.name: [str(DATA / entry.file_name) for entry in load_manifest(cfg.manifest)] for cfg in SETTINGS}


@pytest.fixture(scope="module")
def real_volumes() -> list[dict]:
    """Count the trips of each day without any code of the pipeline."""
    if not all(Path(path).exists() for paths in FILES.values() for path in paths):
        pytest.skip("Run python -m analysis.reproduce and python -m analysis.green to cache the TLC files")
    duckdb = pytest.importorskip("duckdb")
    volumes = []
    with duckdb.connect(config={"threads": 3}) as db:
        for service, pickup in (("yellow", "tpep_pickup_datetime"), ("green", "lpep_pickup_datetime")):
            counted = db.execute(
                f"""
                SELECT '{service}' AS service, {pickup}::DATE AS pickup_day, VendorID,
                       CASE WHEN payment_type = 0 THEN 'flex_fare' ELSE 'other' END AS fare_type, count(*) AS records
                FROM read_parquet(?, union_by_name = true)
                GROUP BY ALL
                """,
                [FILES[service]],
            )
            names = [column[0] for column in counted.description]
            volumes += [dict(zip(names, row, strict=True)) for row in counted.fetchall()]
    return volumes


@pytest.mark.parametrize("low", [0.4, 0.5])
def test_real_files_miss_four_days_of_both_yellow_providers_and_nothing_else(real_volumes, low):
    """1,400 days of both services, in both directions. The list of the repository declares every day that is found."""
    yellow, green = SETTINGS
    first, last = yellow.start, yellow.end - timedelta(days=1)
    assert len(days_from(first, last)) == 1_400
    quiet = quiet_days(real_volumes, first, last, low=low)
    assert [(one.day, one.service, one.provider) for one in quiet] == [
        (date(2023, 9, day), "yellow", provider) for day in (21, 22, 23, 24) for provider in (1, 2)
    ]
    assert undeclared(quiet, load_known_gaps(yellow.known_gaps)) == undeclared(quiet, load_known_gaps(green.known_gaps)) == []
