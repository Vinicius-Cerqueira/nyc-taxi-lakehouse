"""The PySpark transformation of the Uber and Lyft study, against DuckDB and against known answers.

Both engines read the same synthetic records, with every case that could separate them."""

import random
from datetime import date, datetime, timedelta

import pytest
from conftest import HVFHV_SCHEMA, ride, write_rides

pytest.importorskip("duckdb")
import duckdb

from analysis import uber_lyft
from sdp.contracts import HVFHV_OBSERVED
from validation import compare_uber_lyft

LOOKUP = [
    (39, "Brooklyn", "Canarsie", "Boro Zone"),
    (138, "Queens", "LaGuardia Airport", "Airports"),
    (236, "Manhattan", "Upper East Side North", "Yellow Zone"),
    (264, "Unknown", "N/A", "N/A"),
    (265, "N/A", "Outside of NYC", "N/A"),
]
AT = "2026-10-05 08:00:00"
ODD = [
    ride(AT, 0),
    ride(AT, None),
    ride(AT, 60) | {"pickup_datetime": None},
    ride(AT, -90, "HV0005"),
    ride(AT, 120, zone=265),
    ride(AT, 120, zone=999),
    ride(AT, 120, zone=None),
    ride("2026-10-02 23:59:59", 601),
    ride("2026-10-03 00:00:00", 600),
    ride("2026-10-06 00:00:00", 300),
    ride("2026-10-06 00:00:00", 301),
    ride("2026-10-31 23:59:59", 700, "HV0005"),
    ride("2026-09-30 23:59:59", 60),
    ride("2026-11-01 00:00:00", 60),
    ride("2026-10-05 08:00:05.100000", 0) | {"request_datetime": datetime(2026, 10, 5, 8, 0, 0, 900000)},
]


def sample(size: int = 4000) -> list[dict]:
    """A deterministic month: the same seed gives the same records on every computer."""
    draw = random.Random(20261001)
    first = datetime(2026, 10, 1)
    return [
        ride(str(first + timedelta(seconds=draw.randrange(31 * 86400))), int(draw.lognormvariate(5.6, 0.6)) - 20)
        | {"hvfhs_license_num": draw.choice(("HV0003", "HV0003", "HV0005")), "PULocationID": draw.choice((39, 138, 236, 265))}
        for _ in range(size)
    ]


@pytest.fixture
def both(spark, tmp_path):
    """Load the same records in both engines."""

    def load(rows):
        zones = tmp_path / "zones.csv"
        quoted = ("LocationID", "Borough", "Zone", "service_zone"), *LOOKUP
        zones.write_text("".join(",".join(f'"{value}"' for value in line) + "\n" for line in quoted), encoding="utf-8")
        db = duckdb.connect()
        uber_lyft.load(db, write_rides(tmp_path / "fhvhv_tripdata_2026-10.parquet", rows), zones, "2026-10")
        trips = spark.createDataFrame([tuple(row.get(name) for name, _ in HVFHV_SCHEMA) for row in rows], HVFHV_OBSERVED.ddl)
        table = spark.createDataFrame(LOOKUP, "LocationID INT, Borough STRING, Zone STRING, service_zone STRING")
        return db, compare_uber_lyft.transform(trips, table, "2026-10")

    return load


@pytest.mark.spark
@pytest.mark.parametrize("rows", [ODD, sample()], ids=["odd cases", "deterministic sample"])
def test_both_engines_give_the_same_table_at_every_level(both, rows):
    db, trips = both(rows)
    for level in compare_uber_lyft.LEVELS:
        expected, found = compare_uber_lyft.at_level(db, trips, level)
        assert expected and compare_uber_lyft.differences(expected, found, level) == [], level


@pytest.mark.spark
def test_spark_classifies_each_record_once_and_keeps_negatives(both):
    _, trips = both(ODD)
    found = {(row["kind"], row["seconds"]) for row in trips.select("kind", "seconds").collect()}
    assert {("zero", 0), ("missing", None), ("negative", -90), ("positive", 5), ("positive", 601)} <= found
    assert trips.count() == len(ODD) - 2  # Two pickups are in other months.
    assert trips.where("area = 'Unknown place'").count() == 3


@pytest.mark.spark
def test_comparison_names_what_is_different(both):
    db, trips = both(ODD)
    level = ("service", "zone_id")
    expected, found = compare_uber_lyft.at_level(db, trips.where("seconds IS NULL OR seconds <> 601"), level)
    [reason] = compare_uber_lyft.differences(expected, found, level)
    assert reason.startswith("Uber, 236: records 7 instead of 8")


def test_limit_for_percentiles_is_a_thousandth_of_a_second():
    """Set before the engines were compared. Both interpolate between the same two trips."""
    row = {"service": "Uber"} | dict.fromkeys(compare_uber_lyft.COUNTS, 1) | {"p50_seconds": 270.0, "p90_seconds": 638.0}
    close, far = row | {"p90_seconds": 638.0009}, row | {"p90_seconds": 638.0011}
    assert compare_uber_lyft.differences([row], [close], ("service",)) == []
    assert compare_uber_lyft.differences([row], [far], ("service",)) == ["Uber: p90_seconds 638.0011 instead of 638.0"]
    assert compare_uber_lyft.differences([row], [], ("service",)) == ["Uber: not in PySpark"]


def test_sample_is_the_same_on_every_computer():
    rows = sample()
    assert len(rows) == 4000 and rows[0] == sample()[0]
    assert {row["pickup_datetime"].date() for row in rows} == {date(2026, 10, 1) + timedelta(days=day) for day in range(31)}
