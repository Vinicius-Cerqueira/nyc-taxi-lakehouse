"""Check the other ways to count rides on small files with known answers, and the published page on the cached ones."""

from datetime import date
from pathlib import Path

import pytest
from conftest import REQUESTED, green_trip, trip
from conftest import TestEnvironment as Environment

duckdb = pytest.importorskip("duckdb")
from analysis import ride_key
from sdp.services import GREEN

ROOT = Path(__file__).resolve().parents[1]
APP = {"payment_type": 0, "passenger_count": None}  # Flex Fare arrives without a passenger count.
PUBLISHED, ANY_FILE, WITH_CHARGE, EVERY_CHARGE, RECORDS = ride_key.RULES


@pytest.fixture
def count(tmp_path):
    """Write each month as a file and count its rides with every rule."""
    env = Environment(tmp_path, "default", "local")

    def run(deliveries: dict[str, list[dict]], times: int = 1) -> duckdb.DuckDBPyConnection:
        files = [env.source(month, rows) for month, rows in deliveries.items()]
        db = duckdb.connect()
        for _ in range(times):
            ride_key.study(db, files, date(2023, 1, 1))
        return db

    return run


def rides(db, month: str) -> dict[str, int]:
    return {rule: ride_key.rides_by_month(db, rule).get(month, 0) for rule in ride_key.RULES}


def test_refund_in_the_next_file_is_a_second_ride_only_when_the_file_is_in_the_key(count):
    """Five rides of the last seconds of a month have their refund in the next file. The published count has ten."""
    late = trip("2023-01-31 23:59:57", 17.1)
    db = count({"2023-01": [late, trip("2023-01-10 10:00:00", 5.0)], "2023-02": [late | {"total_amount": -17.1}]})
    found = rides(db, "2023-01")
    assert (found[PUBLISHED], found[ANY_FILE], found[RECORDS]) == (3, 2, 3)
    assert ride_key.two_files_table(db)[2:] == ["| 2023-01-31 23:59:57 | 2023-01 | 17.10 | 2023-02 | -17.10 |"]


def test_same_time_in_two_files_is_not_enough(count):
    """A record of the other file with another distance is another ride, whatever the rule."""
    late = trip("2023-01-31 23:59:57", 17.1)
    db = count({"2023-01": [late], "2023-02": [late | {"trip_distance": 9.9}]})
    assert rides(db, "2023-01")[ANY_FILE] == 2 and len(ride_key.two_files_table(db)) == 2


def test_refund_without_its_charge_counts_as_a_ride_until_someone_leaves_it_out(count):
    """No field links a refund to its charge. This one may belong to a ride that the files do not have."""
    found = rides(count({"2023-01": [trip("2023-01-10 10:00:00", -2.49) | APP, trip("2023-01-11 10:00:00", 9.0)]}), "2023-01")
    assert (found[PUBLISHED], found[WITH_CHARGE]) == (2, 1)


def test_group_with_more_than_two_records_is_one_ride(count):
    ride = trip("2023-01-10 10:00:00", 20.0)
    db = count({"2023-01": [ride | APP, ride, ride | {"total_amount": -20.0}, ride | {"total_amount": 21.0}]})
    found = rides(db, "2023-01")
    assert (found[PUBLISHED], found[WITH_CHARGE], found[EVERY_CHARGE], found[RECORDS]) == (1, 1, 3, 4)
    assert ride_key.size_table(db)[2:] == ["| 4 | 1 | 1 | 1 |"]


def test_two_rides_that_agree_in_the_whole_key_are_counted_as_one(count):
    """Two taxis of one provider can start and stop in the same seconds and zones. Only other fields tell them apart,
    so no rule here can say whether this is one ride or two. The published one counts too few."""
    first = trip("2023-01-10 10:00:00", 20.0, passengers=1)
    second = first | {"passenger_count": 4, "payment_type": 2, "fare_amount": 12.0, "total_amount": 15.5}
    found = rides(count({"2023-01": [first, second]}), "2023-01")
    assert (found[PUBLISHED], found[EVERY_CHARGE]) == (1, 2)


def test_missing_values_of_the_key_are_equal_to_each_other(count):
    """A join would take two missing zones as different, and each record would become a ride."""
    unknown = trip("2023-01-31 23:59:57", 20.0) | {"DOLocationID": None}
    db = count({"2023-01": [unknown, unknown], "2023-02": [unknown | {"total_amount": -20.0}]})
    found = rides(db, "2023-01")
    assert (found[PUBLISHED], found[ANY_FILE]) == (2, 1)
    assert ride_key.field_table(db)[2:] == ["| 3 | 3 | 0 |"]


def test_reading_the_same_version_again_changes_nothing(count):
    january = {"2023-01": [trip("2023-01-10 10:00:00", 20.0), trip("2023-01-10 10:00:00", -20.0)]}
    once, twice = count(january), count(january, times=2)
    assert rides(once, "2023-01") == rides(twice, "2023-01")
    assert ride_key.size_table(once) == ride_key.size_table(twice)
    with pytest.raises(ValueError, match="2023-01.parquet is listed twice"):
        ride_key.study(once, [Path("yellow_tripdata_2023-01.parquet")] * 2, date(2023, 1, 1))


def test_pairs_are_added_up_only_when_each_side_has_one_record(count):
    """A join of both sides would repeat a charge for every record of the other side."""
    one, two = trip("2026-07-13 10:00:00", 20.0), trip("2026-07-13 11:00:00", 30.0)
    fare = {"fare_amount": 11.0}
    db = count({"2026-07": [one | APP | fare, one | fare | {"total_amount": 16.5}, two | APP | fare, two | fare]})
    assert ride_key.pair_table(db)[2:] == ["| 2 | 0 | 1 | 50.0% | 46.50 |"]
    triple = count({"2026-07": [one | APP, one, one]})
    with pytest.raises(ValueError, match="more than one record on a side"):
        ride_key.pair_table(triple)


def test_moved_clock_shows_how_often_different_rides_agree(count):
    """Ten minutes apart they are two rides. If that happened often, the same key would prove little."""
    ride = trip("2023-01-10 10:00:00", 20.0)
    others = [trip("2023-01-10 10:10:00", 9.0), trip("2023-01-10 10:10:00", 9.0, vendor=2), trip("2023-01-10 11:00:00", 9.0)]
    assert ride_key.chance_table(count({"2023-01": [ride, *others]}))[2:] == ["| 10 minutes | 1 | 4 |"]


def test_rules_are_compared_on_the_same_months_of_each_year(count):
    def of(month, *charges):
        return [trip(f"{month}-10 {10 + hour}:00:00", charge) for hour, charge in enumerate(charges)]

    deliveries = {"2023-01": of("2023-01", 1, 2, 3, 4), "2023-02": of("2023-02", 9)}
    deliveries |= {"2025-01": of("2025-01", 1, 2, 3, 4, -5), "2026-01": of("2026-01", 1, 2, 3, 4, 5, -6)}
    page = ride_key.rule_table(count(deliveries), "2026-01")
    assert page[0] == "| January | 2023 | 2025 | 2026 | 2023 to 2026 | 2025 to 2026 |"
    assert f"| {PUBLISHED} | 4 | 5 | 6 | **+50.0%** | **+20.0%** |" in page
    assert f"| {WITH_CHARGE} | 4 | 4 | 5 | **+25.0%** | **+25.0%** |" in page


@pytest.fixture
def green(tmp_path):
    """Count the rides of green files. There, a requested trip has no payment type, and no code 0 exists."""
    env = Environment(tmp_path, "default", "local")

    def run(deliveries: dict[str, list[dict]]) -> duckdb.DuckDBPyConnection:
        db = duckdb.connect()
        files = [env.source(month, rows, service="green") for month, rows in deliveries.items()]
        ride_key.study(db, files, date(2023, 1, 1), GREEN)
        return db

    return run


def found(db) -> dict[str, str]:
    """Read the table of checks by the name of each check."""
    return dict(line[2:-2].split(" | ") for line in ride_key.check_table(db)[2:])


def test_green_rides_follow_the_same_rules_with_their_own_columns(green):
    ride = green_trip("2026-06-10 10:00:00", 20.0)
    db = green({"2026-06": [ride, ride | {"total_amount": -20.0}, green_trip("2026-06-10 11:00:00", 9.0, **REQUESTED)]})
    counts = rides(db, "2026-06")
    assert (counts[PUBLISHED], counts[WITH_CHARGE], counts[RECORDS]) == (2, 2, 3)
    assert found(db)["Keys with and without a payment type"] == "0"


def test_requested_green_trip_with_an_ordinary_second_record_would_be_found(green):
    """Yellow files have such pairs since July 2026. In green ones, the missing payment type marks the request."""
    ordinary = green_trip("2026-07-13 10:00:00", 20.0)
    requested = green_trip("2026-07-13 10:00:00", 25.0, **REQUESTED)
    db = green({"2026-07": [requested, ordinary]})
    assert found(db)["Keys with and without a payment type"] == "1"
    assert rides(db, "2026-07")[PUBLISHED] == 1


def test_second_record_that_differs_a_little_is_compared_with_chance(green):
    """Five seconds and 0.05 mile apart can be one ride. Ten minutes apart they cannot, so those pairs are chance."""
    ride = green_trip("2026-06-10 10:00:00", 20.0)
    near = green_trip("2026-06-10 10:00:05", 20.0) | {"trip_distance": 1.55}
    later = green_trip("2026-06-10 10:10:03", 20.0)
    other_zone = near | {"PULocationID": 9}
    far = green_trip("2026-06-10 10:01:30", 20.0)
    checks = found(green({"2026-06": [ride, near, later, other_zone, far]}))
    assert checks["Pairs of rides that nearly agree, as recorded"] == "1"
    assert checks["Pairs of rides that nearly agree, with one clock moved by 10 minutes"] == "2"  # Both are near the later one.
    assert checks["Pairs of rides that agree in the key, with one clock moved by 10 minutes"] == "0"


@pytest.mark.parametrize("service", ["yellow", "green"])
def test_cached_files_give_the_published_tables(service):
    """Every table of the page, from the 47 files of each service."""
    if not all((ROOT / "data" / entry.file_name).exists() for entry in ride_key.files_of(service)):
        pytest.skip("Run python -m analysis.reproduce and python -m analysis.green to cache the TLC files")
    ride_key.main(["--service", service])
