"""Compare the PySpark transformation with DuckDB on the same files: python -m validation.compare_uber_lyft

Both engines start from the Parquet file, and each has its own code. Every count has to be equal. A percentile may
differ by a thousandth of a second. That limit was set before the first comparison: both interpolate between the same
two trips, so only the rounding of the last step can differ. It needs Java 21 and the dev extra, and no Databricks."""

from __future__ import annotations

import argparse
from pathlib import Path
from time import perf_counter

import duckdb
from pyspark.sql import DataFrame, SparkSession

from analysis import uber_lyft
from sdp.contracts import HVFHV_OBSERVED
from sdp.hvfhv import request_to_pickup, summarize

LEVELS = (
    ("service",),
    ("service", "area"),
    ("service", "zone_id"),
    ("service", "zone_id", "day_type", "hours"),
    ("service", "zone_id", "day_type", "hours", "week"),
)
COUNTS = ("records", "missing", "negative", "zero", "positive", "usable", "over_5_min", "over_10_min")
PERCENTILES = ("p50_seconds", "p90_seconds")
LIMIT = 0.001  # Seconds


def transform(trips: DataFrame, zones: DataFrame, month: str) -> DataFrame:
    return request_to_pickup(trips, zones, month)


def at_level(db: duckdb.DuckDBPyConnection, trips: DataFrame, level: tuple[str, ...]) -> tuple[list[dict], list[dict]]:
    """Compute the same table in both engines, from rows that are already classified."""
    return uber_lyft.summarize(db, level), [row.asDict() for row in summarize(trips, *level).collect()]


def differences(expected: list[dict], found: list[dict], level: tuple[str, ...]) -> list[str]:
    """Name every group that the engines do not see alike, with both values."""
    duck, spark = ({tuple(row[key] for key in level): row for row in rows} for rows in (expected, found))
    reasons = []
    for key in sorted(duck.keys() | spark.keys(), key=str):
        name = ", ".join(map(str, key))
        if key not in duck or key not in spark:
            reasons.append(f"{name}: not in {'PySpark' if key in duck else 'DuckDB'}")
            continue
        right, other = duck[key], spark[key]
        changed = [column for column in COUNTS if right[column] != other[column]]
        changed += [column for column in PERCENTILES if apart(right[column], other[column])]
        if changed:
            reasons.append(f"{name}: " + ", ".join(f"{column} {other[column]} instead of {right[column]}" for column in changed))
    return reasons


def apart(right: float | None, other: float | None) -> bool:
    return (right is None) != (other is None) or (right is not None and abs(right - other) > LIMIT)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, default=uber_lyft.ROOT / "data", help="folder of the observed files")
    parser.add_argument("--month", choices=uber_lyft.MONTHS, default=uber_lyft.MONTHS[0], help="a month of the study")
    args = parser.parse_args(argv)
    trip_file, zone_file = uber_lyft.observed_files(args.data, args.month)
    took = {"DuckDB": 0.0, "PySpark": 0.0}
    builder = SparkSession.builder.master("local[*]").config("spark.driver.memory", "4g").config("spark.ui.enabled", "false")
    spark = builder.config("spark.sql.shuffle.partitions", "8").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    zones = spark.read.csv(str(zone_file), header=True, schema="LocationID INT, Borough STRING, Zone STRING, service_zone STRING")
    trips = transform(spark.read.schema(HVFHV_OBSERVED.ddl).parquet(str(trip_file)), zones, args.month)
    reasons = []
    with duckdb.connect() as db:
        start = perf_counter()
        records = uber_lyft.load(db, trip_file, zone_file, args.month)
        took["DuckDB"] += perf_counter() - start
        print(f"{records:,} records. DuckDB {duckdb.__version__}, Spark {spark.version}", flush=True)
        for level in LEVELS:
            start = perf_counter()
            expected = uber_lyft.summarize(db, level)
            middle = perf_counter()
            found = [row.asDict() for row in summarize(trips, *level).collect()]  # Spark reads the file again for each level.
            took["DuckDB"] += middle - start
            took["PySpark"] += perf_counter() - middle
            reasons += (wrong := differences(expected, found, level))
            print(f"{' x '.join(level)}: {len(expected):,} groups, {len(wrong)} different", flush=True)
    print("Seconds with reading: " + ", ".join(f"{engine} {seconds:.0f}" for engine, seconds in took.items()))
    if reasons:
        raise SystemExit("\n".join(["PySpark and DuckDB do not agree:", *reasons[:20]]))
    print("Every count is equal, and every percentile is within a thousandth of a second.")


if __name__ == "__main__":
    main()
