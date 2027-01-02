"""The study of the missing days on small files with known answers, on its published page and on the cached files."""

from __future__ import annotations

import io
import json
import xml.etree.ElementTree as ET
from datetime import date, datetime, timedelta
from pathlib import Path
from statistics import median

import pytest
from conftest import TestEnvironment as Environment
from conftest import green_trip, trip

duckdb = pytest.importorskip("duckdb")
from analysis import missing_days
from sdp.gaps import KnownGap, load_indicators, load_known_gaps

ROOT = Path(__file__).resolve().parents[1]
START, END = date(2023, 8, 1), date(2023, 11, 1)
SILENT = date(2023, 9, 21)
WEEKS = (-4, -3, -2, -1, 1, 2, 3, 4)
USUAL = {"yellow 1": 10, "yellow 2": 20, "flex 1": 3, "green 2": 10}
APP = {"payment_type": 0, "passenger_count": None}  # Flex Fare arrives without a passenger count.


def trips_of(channel: str, day: date, count: int) -> list[dict]:
    """Write this many trips of a provider, one per minute from midnight on. flex 1 is the Flex Fare of provider 1."""
    kind, vendor = channel.split()
    make = green_trip if kind == "green" else trip
    rows = [make(f"{day} {n // 60:02d}:{n % 60:02d}:00", 9.0, vendor=int(vendor)) for n in range(count)]
    return [row | APP for row in rows] if kind == "flex" else rows


@pytest.fixture
def study(tmp_path):
    """Write three months of trips of both services and count them. changes has the trips of a channel on a day, in
    place of the usual number, and extra has more records by service and file."""
    env, connections = Environment(tmp_path, "default", "local"), []

    def run(changes: dict[tuple[str, date], int] | None = None, extra: dict[tuple[str, str], list[dict]] | None = None):
        changes, files = changes or {}, {key: list(rows) for key, rows in (extra or {}).items()}
        for day in (START + timedelta(days=n) for n in range((END - START).days)):
            for channel, usual in USUAL.items():
                service = "green" if channel.startswith("green") else "yellow"
                rows = trips_of(channel, day, changes.get((channel, day), usual))
                files.setdefault((service, f"{day:%Y-%m}"), []).extend(rows)
        paths = {"yellow": [], "green": []}
        for (service, month), rows in sorted(files.items()):
            paths[service].append(env.source(month, rows, service=service))
        connections.append(duckdb.connect())
        missing_days.study(connections[-1], paths, START, END)
        return connections[-1]

    yield run
    for connection in connections:
        connection.close()


def quiet(db, **limits) -> list[str]:
    """Find the quiet days with a minimum for small files."""
    return [f"{day} {service} {provider}" for day, service, provider in missing_days.quiet_days(db, **{"minimum": 10} | limits)]


# The rule


def test_provider_that_goes_silent_alone_is_found(study):
    assert quiet(study({("yellow 1", SILENT): 0})) == ["2023-09-21 yellow 1"]


def test_rule_works_in_both_directions(study):
    assert quiet(study({("green 2", SILENT): 0})) == ["2023-09-21 green 2"]


def test_day_on_which_every_channel_falls_is_not_found(study):
    """A blizzard empties the streets for both services. The rule cannot tell it from a loss of everything."""
    assert quiet(study({(channel, SILENT): 0 for channel in USUAL})) == []


def test_small_provider_is_left_out(study):
    db = study({("yellow 1", SILENT): 0})
    assert quiet(db, minimum=11) == []
    assert missing_days.quiet_days(db) == [] and missing_days.MINIMUM == 1000


@pytest.mark.parametrize("trips, green, found", [(3, 10, True), (4, 10, False), (3, 8, True), (3, 7, False)])
def test_limits_are_the_ones_of_the_page(study, trips, green, found):
    """Under 40% of the usual level, while the other service has 75% or more."""
    db = study({("yellow 1", SILENT): trips, ("green 2", SILENT): green})
    assert quiet(db) == (["2023-09-21 yellow 1"] if found else [])


def test_provider_at_its_limit_did_not_fall_and_the_other_service_at_its_limit_stayed(study):
    db = study({("yellow 1", SILENT): 3, ("green 2", SILENT): 8})
    assert quiet(db, low=30) == [] and quiet(db, low=31, keep=80) == ["2023-09-21 yellow 1"]
    assert quiet(db, low=31, keep=81) == []


def test_flex_fare_hides_no_silence_and_is_not_one(study):
    """Its volume moves too much from one week to the next. So the rule looks only at the other trips."""
    db = study({("yellow 1", SILENT): 0, ("flex 1", SILENT): 50, ("flex 1", date(2023, 9, 28)): 0})
    assert quiet(db, minimum=3) == ["2023-09-21 yellow 1"]


def test_trip_without_a_payment_type_is_outside_flex_fare(study):
    unknown = [row | {"payment_type": None} for row in trips_of("yellow 1", SILENT, 10)]
    assert quiet(study({("yellow 1", SILENT): 0}, {("yellow", "2023-09"): unknown})) == []


@pytest.mark.parametrize("day", [START, END - timedelta(days=1)])
def test_first_and_last_days_are_compared_with_the_weeks_that_exist(study, day):
    assert quiet(study({("yellow 1", day): 0})) == [f"{day} yellow 1"]


def test_level_of_a_day_is_its_share_of_the_median_of_eight_weeks(study):
    """6, 7, 8, 9, 11, 12, 13 and 14 have a median of 10, and without the two fourth weeks it would be 8.5. The next day
    and the fifth week do not count."""
    around = dict(zip(WEEKS, (13, 6, 7, 8, 9, 11, 12, 14), strict=True))
    changes = {("yellow 1", SILENT + timedelta(weeks=week)): trips for week, trips in around.items()}
    changes |= {("yellow 1", SILENT + timedelta(days=1)): 90, ("yellow 1", SILENT + timedelta(weeks=5)): 90}
    db = study(changes | {("yellow 1", SILENT): 5, ("yellow 2", SILENT): 0, ("green 2", SILENT): 9})
    [row] = [row for row in missing_days.day_rows(db) if row["day"] == "2023-09-21"]
    assert list(row) == missing_days.DAY_COLUMNS
    # Both providers together have 5 trips, and a median of 30 in the eight weeks.
    assert list(map(str, row.values())) == ["2023-09-21", "5", "0", "3", "9", "0.167", "0.500", "0.000", "1.000", "0.900"]


# The estimate


def filled(db, quiet_days) -> dict[str, tuple[int, int, int]]:
    missing_days.look_around(db, quiet_days)
    return missing_days.estimate(db)


def test_estimate_equals_a_count_by_hand(study):
    """Two trips are left on the day. The eight weeks have 6, 7, 8, 9, 11, 12, 13 and 14 trips, and four records more.

    Records: 7, 7, 8, 10, 12, 12, 13 and 15, less 2. Rides: a refund is no ride, so 7, 7, 8, 10, 11, 12, 13 and 14.
    With passengers: a count of zero is none, so 6, 7, 8, 9, 12, 12, 13 and 15. Half a trip is cut from a median."""
    weeks = {week: SILENT + timedelta(weeks=week) for week in WEEKS}
    changes = {("yellow 1", day): 10 + week for week, day in weeks.items()} | {("yellow 1", SILENT): 2}
    extra = {("yellow", "2023-08"): [trip(f"{weeks[-4]} 12:00:00", 9.0, passengers=0)]}
    extra |= {("yellow", "2023-09"): [trip(f"{weeks[-1]} 12:00:00", 9.0, passengers=0), trip(f"{weeks[1]} 00:00:00", -9.0)]}
    extra |= {("yellow", "2023-10"): [trip(f"{weeks[4]} 00:00:00", -9.0)]}
    db = study(changes, extra)
    assert filled(db, missing_days.quiet_days(db, minimum=10)) == {
        "missing_records": (5, 9, 13),
        "missing_rides": (5, 8, 12),
        "missing_with_passengers": (4, 8, 13),
    }


def test_every_total_takes_all_providers_from_the_same_week(study):
    """One provider has more trips where the other one has fewer, so every week has 30 in all. Taken apart, the lowest
    and the highest week of each one would give 22 and 38."""
    changes = {("yellow 1", SILENT + timedelta(weeks=week)): 10 + week for week in WEEKS}
    changes |= {("yellow 2", SILENT + timedelta(weeks=week)): 20 - week for week in WEEKS}
    db = study(changes | {("yellow 1", SILENT): 0, ("yellow 2", SILENT): 0})
    assert filled(db, missing_days.quiet_days(db, minimum=10))["missing_records"] == (30, 30, 30)


def test_week_that_is_not_whole_in_the_window_gives_no_total(study):
    """A week before August 7 and 8, the files have only August 1. It would give 10, and an empty week would give zero."""
    early = [date(2023, 8, 7), date(2023, 8, 8)]
    db = study({("yellow 1", day): 0 for day in early})
    assert filled(db, [(day, "yellow", 1) for day in early])["missing_records"] == (20, 20, 20)


def test_trip_of_an_older_file_is_in_its_day_and_not_in_the_estimate(study):
    """Three trips of the July 2023 file claim to be from September 3. Their clock is wrong, and a day keeps its count."""
    late = SILENT - timedelta(weeks=4)
    db = study({("yellow 1", SILENT): 0}, {("yellow", "2023-07"): [trip(f"{late} 12:00:00", 9.0)]})
    [row] = [row for row in missing_days.day_rows(db) if row["day"] == str(late)]
    assert row["provider_1"] == 11
    assert filled(db, [(SILENT, "yellow", 1)])["missing_records"] == (10, 10, 10)


# The tables and the sentences


def a_gap(first: str, last: str, vendors: tuple[int, ...] = (1, 2)) -> KnownGap:
    return KnownGap(
        service="yellow",
        fare_type="other",
        vendor_ids=vendors,
        first=datetime.fromisoformat(first),
        last=datetime.fromisoformat(last),
        missing_records=(5, 9, 13),
        missing_rides=(5, 8, 12),
        missing_with_passengers=(4, 8, 13),
        evidence="analysis/missing_days.md",
        observed_on=date(2027, 1, 2),
        files=(("yellow_tripdata_2023-09.parquet", "a" * 64),),
    )


GAP = a_gap("2023-09-21 00:05", "2023-09-21 23:59")


def test_ends_of_the_gap_are_counted_for_each_provider(study):
    """The trips start every minute from midnight on and take ten minutes. Five had begun when the gap starts at 00:05,
    and none of them had ended. On the other Thursdays there are five of each provider, or none. Three more trips do not
    count: one that had ended, one before the last hour of the day and one after the first hour of the next day."""
    other = ("yellow 2", SILENT + timedelta(weeks=1))
    ended = trip(f"{SILENT} 00:01:00", 9.0) | {"tpep_dropoff_datetime": datetime(2023, 9, 21, 0, 3)}
    far = [trip("2023-09-21 22:59:00", 9.0), trip("2023-09-22 01:00:00", 9.0)]
    db = study({("yellow 1", SILENT): 5, ("yellow 2", SILENT): 5, other: 0}, {("yellow", "2023-09"): [ended, *far]})
    missing_days.look_around(db, [(SILENT, "yellow", 1), (SILENT, "yellow", 2)])
    assert missing_days.edges_line(db, GAP) == (
        "At 00:04 they have 1 and 1 pickups, and at 00:05 none. In the last hour of September 21 they have none, and in the "
        "next one 10 and 20."
    )
    assert missing_days.under_way_line(db, GAP) == (
        "10 trips that began before 00:05 ended after it, and they are in the file. On the eight Thursdays around, 5 to 10 did."
    )


def test_first_sentence_counts_what_is_left_and_rounds_what_is_missing(study):
    """Five trips of each provider began before the gap. Three of provider 1 are inside it."""
    db = study({("yellow 1", SILENT): 8, ("yellow 2", SILENT): 5})
    missing_days.look_around(db, [(SILENT, "yellow", 1), (SILENT, "yellow", 2)])
    assert missing_days.lead_line(db, GAP, {"missing_records": (1, 1_176, 9_999)}) == (
        "From September 21, 2023 at 00:05 to the end of that day, TLC's files have 3 yellow trips outside Flex Fare. About "
        "1,180 are missing."
    )
    longer = a_gap("2023-09-21 00:05", "2023-09-22 23:59")
    assert " at 00:05 to the end of September 22, TLC's files have 33 yellow trips " in missing_days.lead_line(
        db, longer, {"missing_records": (1, 2, 3)}
    )


def test_rule_table_counts_days_and_the_ones_of_another_month(study):
    """Provider 1 is silent on one day. On two more it has half of its trips and the green taxis have 70%, and one of
    these is in September too."""
    half = [date(2023, 9, 4), date(2023, 10, 5)]
    changes = {("yellow 1", day): 5 for day in half} | {("green 2", day): 7 for day in half}
    db = study(changes | {("yellow 1", SILENT): 0})
    assert missing_days.rule_table(db, GAP, minimum=10)[2:] == [
        "| 30% | 75% | 1 | 0 |",
        "| **40%** | **75%** | **1** | **0** |",
        "| 50% | 75% | 1 | 0 |",
        "| 60% | 75% | 1 | 0 |",
        "| 30% | 60% | 1 | 0 |",
        "| 40% | 60% | 1 | 0 |",
        "| 50% | 60% | 1 | 0 |",
        "| 60% | 60% | 3 | 1 |",
    ]


def test_month_of_the_gap_is_shown_with_and_without_its_whole_days(study):
    """33 trips a day, and 23 on the two days without provider 1. September is at 970 of 990, and at 924 in 28 days."""
    db = study({("yellow 1", SILENT): 0, ("yellow 1", date(2023, 9, 22)): 0})
    months = missing_days.month_rows(db, {("yellow", f"2023-{month:02}"): 33.0 for month in (8, 9, 10)})
    gap = a_gap("2023-09-21 00:00", "2023-09-22 23:59", (1,))
    assert missing_days.official_table(db, months, gap) == [
        "| Yellow trips per day, 2023 | TLC's report | The files | Difference | Without September 21 and 22 | Difference |",
        "| --- | ---: | ---: | ---: | ---: | ---: |",
        "| August | 33 | 33 | +0.00% | | |",
        "| September | 33 | 32 | −2.02% | 33 | +0.00% |",
        "| October | 33 | 33 | +0.00% | | |",
    ]
    assert missing_days.official_line(db, months, gap) == (
        "It gives 33 trips per day. The files have 32 over the 30 days of the month and 33 over the 28 days that are not "
        "September 21 or 22."
    )


def test_change_of_each_month_shows_the_short_one():
    trips = {"2023-01": 100, "2023-02": 200, "2023-03": 300, "2024-01": 1, "2026-01": 90, "2026-02": 199, "2026-03": 240}
    gap = a_gap("2023-02-21 13:07", "2023-02-24 23:59")
    assert missing_days.clue_table(trips, "2026-03") == [
        "| Outside Flex Fare | January | February | March |",
        "| --- | ---: | ---: | ---: |",
        "| 2023 to 2026 | −10.0% | −0.5% | −20.0% |",
    ]
    assert missing_days.clue_line(trips, "2026-03", gap) == "February fell 0.5%. The other two months fell 10.0% to 20.0%."
    with pytest.raises(ValueError, match="March did not fall"):
        missing_days.clue_line(trips | {"2026-03": 300}, "2026-03", gap)


def test_estimates_fill_every_published_change():
    """100 to 120 records are +20.0%, and with 9 more in the first year 120 of 109."""
    first = {"year": "2023", "trips": 100, "rides": 90, "other_rides": 80, "with_passenger_count": 70}
    last = {"year": "2026", "trips": 120, "rides": 99, "other_rides": 40, "with_passenger_count": 35}
    missing = {name: getattr(GAP, name) for name in missing_days.ESTIMATES}
    assert missing_days.change_table(first, last, missing, "2026-03") == [
        "| January–March, 2023 to 2026 | Missing in 2023 | Lowest and highest | Published | Gap filled | Lowest and highest |",
        "| --- | ---: | ---: | ---: | ---: | ---: |",
        "| Trip records | 9 | 5 to 13 | +20.0% | **+10.1%** | +6.2% to +14.3% |",
        "| Estimated rides | 8 | 5 to 12 | +10.0% | **+1.0%** | −2.9% to +4.2% |",
        "| Estimated rides outside Flex Fare | 8 | 5 to 12 | −50.0% | **−54.5%** | −56.5% to −52.9% |",
        "| Records with a passenger count above zero | 8 | 4 to 13 | −50.0% | **−55.1%** | −57.8% to −52.7% |",
    ]


def test_report_is_compared_with_records_and_rides_by_period():
    """Against 10 trips a day, 31 days have 310 trips. The month of the gap is left out."""
    records = {"2023-01": 310, "2023-02": 283, "2023-09": 1, "2023-10": 313, "2023-11": 303}
    days = {"2023-01": 31, "2023-02": 28, "2023-09": 30, "2023-10": 31, "2023-11": 30}
    months = [
        {"service": "yellow", "month": month, "records": count, "days": days[month], "tlc_per_day": 10}
        for month, count in records.items()
    ]
    rides = {"2023-01": 307, "2023-02": 280, "2023-09": 1, "2023-10": 310, "2023-11": 300}
    gap, periods = a_gap("2023-09-21 13:07", "2023-09-24 23:59"), (("2023-01", "2023-10"), ("2023-11", "2023-11"))
    assert missing_days.period_table(months, rides, gap, periods)[2:] == [
        "| January to October 2023, without September 2023 | +0.00% | +1.07% | −0.97% | +0.00% |",
        "| November 2023 | +1.00% | +1.00% | +0.00% | +0.00% |",
    ]


def test_silence_of_a_provider_is_shown_between_the_same_weekdays_around(study):
    """Three days with 10 green trips and 20 yellow ones each, a week before and a week after the silence."""
    days = [SILENT + timedelta(days=number) for number in range(3)]
    changes = {("green 2", day): 0 for day in days} | {("yellow 2", day): 1 for day in days}
    silence = missing_days.silence_of(study(changes), 2, days[0], days[-1])
    assert silence == {"green": [30, 0, 30], "yellow": [60, 3, 60]}
    assert missing_days.silence_table(silence, 2, days[0], days[-1]) == [
        "| Trips of provider 2 | September 14 to 16, 2023 | September 21 to 23, 2023 | September 28 to 30, 2023 |",
        "| --- | ---: | ---: | ---: |",
        "| Green | 30 | 0 | 30 |",
        "| Yellow | 60 | 3 | 60 |",
    ]


def test_weeks_with_the_lowest_totals_are_named(study):
    """The two weeks before Labor Day have the fewest trips. They make the range wide, and the median stays."""
    db = study({("yellow 1", SILENT + timedelta(weeks=week)): 10 + week for week in WEEKS} | {("yellow 1", SILENT): 0})
    missing_days.look_around(db, [(SILENT, "yellow", 1)])
    assert missing_days.weeks_line(db, GAP) == (
        "The two lowest totals come from the weeks of August 24 and August 31. The other six are between 8 and 14 records."
    )


def test_days_before_the_gap_say_if_the_estimate_may_be_high(study):
    """Providers 1 and 2 have 30 trips a day together. 27 and 24 are 90% and 80%."""
    changes = {("yellow 1", SILENT - timedelta(days=2)): 7, ("yellow 1", SILENT - timedelta(days=1)): 4}
    days = missing_days.day_rows(study(changes))
    assert missing_days.before_line(days, GAP) == (
        "On September 19 and 20 the same trips were at 90% and 80% of their usual level."
    )


def test_days_that_looser_limits_add_are_named(study):
    """Provider 1 falls to 40% on two days on which the green taxis have 70%."""
    half = [date(2023, 9, 4), date(2023, 10, 9)]
    changes = {("yellow 1", day): 4 for day in half} | {("green 2", day): 7 for day in half}
    db = study(changes | {("yellow 1", SILENT): 0})
    assert missing_days.holiday_line(db, GAP, minimum=10) == "At 50% and 60% it also finds September 4, 2023 and October 9, 2023."


def test_days_on_which_flex_fare_falls_by_half_are_counted(study):
    """Three trips a day are usual. One is under half of them, and two are not. The day of the gap counts for nobody."""
    days = [SILENT + timedelta(days=number) for number in range(4)]
    changes = {("flex 1", days[1]): 1, ("flex 1", days[2]): 1, ("flex 1", days[3]): 2, ("flex 1", SILENT): 0}
    changes |= {("yellow 1", SILENT): 0, ("yellow 2", SILENT): 0, ("yellow 1", days[1]): 0, ("yellow 2", days[1]): 14}
    assert missing_days.steady_line(missing_days.day_rows(study(changes)), GAP) == (
        "Flex Fare is under half of its usual level on 2 days, and the other trips of the same providers on 1, without the "
        "days of the gap."
    )


def test_silence_would_change_what_is_published_about_green_taxis():
    """1,000 to 900 trips are −10%. With the 50 of the week before in place of none, they are −5%."""
    months = [{"service": "green", "month": month, "records": trips} for month, trips in (("2025-01", 1000), ("2026-01", 900))]
    months += [{"service": "green", "month": "2025-02", "records": 9999}, {"service": "yellow", "month": "2026-01", "records": 1}]
    assert missing_days.small_line(months, {"green": [51, 1, 60], "yellow": [9, 9, 9]}, "2026-01") == (
        "If it lost them, green taxis fell 5.0% in the last year, and not 10.0%."
    )


def test_months_that_equal_the_report_have_to_follow_each_other():
    """The sentence names the first and the last one. A month in between with another number would make it false."""
    months = [
        {"service": "yellow", "month": f"2026-0{number}", "records": 300 + extra, "days": 30, "tlc_per_day": 10}
        for number, extra in ((5, 99), (6, 14), (7, 0), (8, 0))
    ]
    assert missing_days.equal_line(months) == "From June to August 2026 it equals the records per day, to the trip."
    with pytest.raises(ValueError, match="2026-07"):
        missing_days.equal_line([row | {"tlc_per_day": 11} if row["month"] == "2026-07" else row for row in months])


def test_declared_gap_has_to_be_the_one_in_the_files():
    missing = {name: getattr(GAP, name) for name in missing_days.ESTIMATES}
    found = [(SILENT, "yellow", 1), (SILENT, "yellow", 2)]
    missing_days.check_declared(GAP, found, missing)
    with pytest.raises(ValueError, match="2023-09-22 yellow 1.*known_gaps.json"):
        missing_days.check_declared(GAP, [*found, (date(2023, 9, 22), "yellow", 1)], missing)
    with pytest.raises(ValueError, match=r"missing_rides.*\(5, 8, 11\).*known_gaps.json has \(5, 8, 12\)"):
        missing_days.check_declared(GAP, found, missing | {"missing_rides": (5, 8, 11)})


# The published files and the command


def test_running_again_writes_the_same_bytes(study, tmp_path):
    outputs = []
    for folder in (tmp_path / "once", tmp_path / "twice"):
        db = study({("yellow 1", SILENT): 0})
        missing_days.write_tables(folder, missing_days.day_rows(db), missing_days.month_rows(db, {("yellow", "2023-09"): 30.0}))
        outputs.append({path.name: path.read_bytes() for path in folder.iterdir()})
    assert outputs[0] == outputs[1]
    assert {name: len(content.splitlines()) for name, content in outputs[0].items()} == {"days.csv": 93, "months.csv": 7}


def test_month_is_compared_with_the_official_trips_per_day(study):
    """September has 30 days of 33 yellow trips, less the ten of the silent one. Against 32 a day that is +2.08%."""
    db = study({("yellow 1", SILENT): 0})
    rows = missing_days.month_rows(db, {("yellow", "2023-09"): 32.0, ("green", "2023-09"): 10.0})
    shown = {(row["service"], row["month"]): [str(cell) for cell in row.values()][2:] for row in rows}
    assert shown["yellow", "2023-09"] == ["980", "30", "32.7", "32", "2.08"]
    assert shown["green", "2023-09"] == ["300", "30", "10.0", "10", "0.00"]
    assert shown["yellow", "2023-10"] == ["1023", "31", "33.0", "None", "None"]  # Empty in the file


def test_trip_outside_the_window_is_in_no_day_and_no_month(study):
    """Some clocks say 2009. The last file already has trips of a month that is not delivered yet."""
    outside = {("yellow", "2023-08"): [trip("2009-01-01 10:00:00", 9.0)], ("yellow", "2023-10"): [trip("2023-11-01 00:00:00", 9.0)]}
    db = study(extra=outside)
    assert {row["month"] for row in missing_days.month_rows(db, {})} == {"2023-08", "2023-09", "2023-10"}
    assert len(missing_days.day_rows(db)) == 92
    # 30 trips a day outside Flex Fare. The three of Flex Fare are only in the records.
    assert missing_days.other_fares(db) == {"2023-08": 930, "2023-09": 900, "2023-10": 930}


def test_results_of_other_files_stop_the_command():
    """The estimated rides come from the results. They have to be about the records that were counted here."""
    january = {"service": "yellow", "month": "2023-01", "records": 3_066_731}
    assert missing_days.published_rides([january])["2023-01"] == 3_044_745
    with pytest.raises(ValueError, match="answers.md has 3,066,731 records in 2023-01, not 3,066,730"):
        missing_days.published_rides([january | {"records": 3_066_730}])


def open_data(counts: dict[str, int]):
    """Answer as NYC Open Data does, with these trips by day."""

    def answer(url, timeout):
        [day] = [day for day in counts if f"{day}T00" in url]
        return io.BytesIO(json.dumps([{"trips": str(counts[day])}]).encode())

    return answer


def test_open_data_is_compared_day_by_day(study, monkeypatch):
    """Every yellow trip of the day counts, Flex Fare included."""
    db, days = study({("yellow 1", SILENT): 0}), [SILENT, date(2023, 9, 22)]
    monkeypatch.setattr(missing_days, "urlopen", open_data({"2023-09-21": 23, "2023-09-22": 33}))
    assert missing_days.compare_open_data(db, days) == [
        "NYC Open Data has the trips of the files: 23 on September 21, 2023 and 33 on September 22, 2023."
    ]
    monkeypatch.setattr(missing_days, "urlopen", open_data({"2023-09-21": 23, "2023-09-22": 34}))
    with pytest.raises(ValueError, match="NYC Open Data has 34 trips on September 22, 2023, and the files have 33"):
        missing_days.compare_open_data(db, days)


def test_without_network_the_command_says_that_nothing_was_compared(study, monkeypatch):
    def refuse(*_, **__):
        raise OSError("no route to host")

    monkeypatch.setattr(missing_days, "urlopen", refuse)
    [line] = missing_days.compare_open_data(study(), [SILENT])
    assert line == "NYC Open Data did not answer, so nothing was compared with it: no route to host"


# What is published. These checks need no TLC file.


DECLARED = missing_days.studied_gap(load_known_gaps(ROOT / "config/known_gaps.json"))
DAYS, MONTHS = (missing_days.read_table(missing_days.TABLES / f"{name}.csv") for name in ("days", "months"))
LAST_MONTH = MONTHS[-1]["month"]


def count(cell: str) -> int:
    return int(cell.replace(",", ""))


def test_published_files_have_every_day_and_every_month_once():
    first = date(2023, 1, 1)
    assert [row["day"] for row in DAYS] == [str(first + timedelta(days=number)) for number in range(1400)]
    assert DAYS[-1]["day"] == "2026-10-31" and list(DAYS[0]) == missing_days.DAY_COLUMNS
    months = [f"{year}-{number:02}" for year in range(2023, 2027) for number in range(1, 13)][:46]
    assert [(row["service"], row["month"]) for row in MONTHS] == [(name, month) for name in ("green", "yellow") for month in months]
    assert list(MONTHS[0]) == missing_days.MONTH_COLUMNS


def test_tables_and_sentences_of_the_page_come_from_the_published_files():
    page = missing_days.PAGE.read_text(encoding="utf-8")
    rides, years = missing_days.published_rides(MONTHS), missing_days.published_years()
    missing = {name: getattr(DECLARED, name) for name in missing_days.ESTIMATES}
    tables = [missing_days.day_table(DAYS, DECLARED), missing_days.storm_table(DAYS, DECLARED)]
    tables += [missing_days.change_table(*years, missing, LAST_MONTH), missing_days.period_table(MONTHS, rides, DECLARED)]
    said = [missing_days.change_line(*years, missing), missing_days.before_line(DAYS, DECLARED)]
    said += [missing_days.rule_line(DAYS, DECLARED), missing_days.steady_line(DAYS, DECLARED), missing_days.green_line(MONTHS)]
    said += [missing_days.rides_line(MONTHS, rides, DECLARED), missing_days.equal_line(MONTHS)]
    assert [line for table in tables for line in table if line not in page.splitlines()] == []
    assert [line for line in said if line not in page] == []


def test_published_days_give_the_gap_and_its_estimate_to_anyone():
    """Written again from the page, with the two columns of providers 1 and 2. Three trips with a wrong clock are in the
    week of the lowest total, and the page says so."""
    rows = {date.fromisoformat(row["day"]): row for row in DAYS}
    found = [
        day for day, row in rows.items()
        if row["green_level"] >= 0.75 and min(row["provider_1_level"], row["provider_2_level"]) < 0.4
    ]  # fmt: skip
    assert found == DECLARED.days()
    assert not [day for day, row in rows.items() if row["street_level"] >= 0.75 and row["green_level"] < 0.4]
    trips = {day: row["provider_1"] + row["provider_2"] for day, row in rows.items()}
    totals = [sum(trips[day + timedelta(weeks=week)] - trips[day] for day in found) for week in WEEKS]
    assert (min(totals) - 3, int(median(totals)), max(totals)) == DECLARED.missing_records


def test_published_months_are_the_ones_of_the_other_pages():
    """The yellow records are in the results and the green ones in their study. Another command computed each of them."""
    for service, page in (("yellow", "answers.md"), ("green", "green.md")):
        table = missing_days.published(ROOT / "analysis" / page, "| Pickup month |")
        records = {row["month"]: row["records"] for row in MONTHS if row["service"] == service}
        assert records == {month: count(cells[0]) for month, cells in table.items() if month.startswith("20")}
    official = load_indicators(ROOT / "config/tlc_indicators.csv")
    assert {(row["service"], row["month"]): float(row["tlc_per_day"]) for row in MONTHS} == official


def test_clue_was_in_the_flex_fare_study():
    """That page counts by file and this one by pickup. The rounded changes are the same."""
    table = missing_days.published(ROOT / "analysis/app_trips.md", "| File | All trips |")
    trips = {month: count(cells[3]) for month, cells in table.items() if month.startswith("20")}
    page = missing_days.PAGE.read_text(encoding="utf-8")
    assert missing_days.clue_table(trips, LAST_MONTH)[2] in page.splitlines()
    assert missing_days.clue_line(trips, LAST_MONTH, DECLARED) in page


# The picture


def test_picture_draws_the_published_days_to_one_scale():
    svg = {"svg": "http://www.w3.org/2000/svg"}
    text = (ROOT / "docs/missing-days.svg").read_text(encoding="utf-8")
    assert text == missing_days.picture(DAYS)
    root, levels, scales = ET.fromstring(text), {row["day"]: row for row in DAYS}, set()
    for name, first in (("2023", date(2023, 9, 17)), ("2026", date(2026, 2, 17))):
        for line, column in (("yellow", "street_level"), ("green", "green_level")):
            [drawn] = root.findall(f".//svg:path[@id='{line}-{name}']", svg)
            values = [levels[str(first + timedelta(days=n))][column] for n in range(13)]
            assert drawn.attrib["data-values"] == " ".join(map(str, values))
            heights = [float(point.split()[1]) for point in drawn.attrib["d"][1:].split(" L")]
            zero = float(root.find(".//svg:path[@id='zero']", svg).attrib["d"].split()[1])
            scales |= {round((zero - y) / float(value)) for y, value in zip(heights, values, strict=True) if value > 0.5}
    assert len(scales) == 1
    description = root.findtext("svg:desc", namespaces=svg)
    for value in ("September 23, 2023", "0%", "93%", "February 23, 2026", "11%", "10%"):
        assert value in description
    assert "(../docs/missing-days.svg)" in missing_days.PAGE.read_text(encoding="utf-8")


# The real files


def cached() -> bool:
    names = [name for cfg in missing_days.CONFIGS.values() for name in cfg.expected_files()]
    return all((ROOT / "data" / name).exists() for name in names)


needs_tlc_files = pytest.mark.skipif(not cached(), reason="Run python -m analysis.missing_days to cache the TLC files")


@pytest.fixture(scope="module")
def real():
    cfg = missing_days.CONFIGS["yellow"]
    with duckdb.connect() as db:
        files = {service: missing_days.source_files(service, ROOT / "data") for service in missing_days.CONFIGS}
        missing_days.study(db, files, cfg.start, cfg.end)
        yield db


@needs_tlc_files
def test_rule_finds_the_four_days_and_nothing_else(real):
    days = [date(2023, 9, day) for day in (21, 22, 23, 24)]
    assert missing_days.quiet_days(real) == [(day, "yellow", provider) for day in days for provider in (1, 2)]


@needs_tlc_files
def test_estimate_of_the_real_files_is_the_declared_one(real):
    """These values were worked out with other queries, before this study was written."""
    assert filled(real, missing_days.quiet_days(real)) == {
        "missing_records": (291_352, 391_694, 424_966),
        "missing_rides": (287_941, 387_750, 420_916),
        "missing_with_passengers": (286_880, 386_129, 419_097),
    }
    assert {name: getattr(DECLARED, name) for name in missing_days.ESTIMATES} == missing_days.estimate(real)


@needs_tlc_files
def test_both_providers_go_on_everywhere_else(real):
    """Their Flex Fare trips and their green taxis, one by one. The table of the page adds them up."""
    for service, flex_fare in (("yellow", True), ("green", False)):
        query = "SELECT provider, day, records FROM days WHERE service = ? AND flex_fare = ? AND provider IN (1, 2)"
        trips = {(provider, day): records for provider, day, records in real.execute(query, [service, flex_fare]).fetchall()}
        for provider in (1, 2):
            for day in DECLARED.days():
                usual = median(trips[provider, day + timedelta(weeks=week)] for week in WEEKS)
                assert trips[provider, day] > usual / 2, (service, provider, day)


@needs_tlc_files
def test_command_recomputes_the_page_and_the_files(capsys):
    """Every table, every sentence with a number and both files, in about half a minute."""
    missing_days.main([])
    said = capsys.readouterr().out
    assert "Every file is the published one." in said and "Every line matches missing_days.md." in said
