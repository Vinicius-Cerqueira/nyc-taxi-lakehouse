"""Count the trip records of TLC files again in DuckDB, without Spark and without any code of the pipeline.

Each file is read on its own. Its name says the service and its footer says which columns it has. The rules are
written out again on purpose, because a shared helper would repeat a mistake on both sides."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import date
from pathlib import Path

import duckdb

KEY = ("source_file", "pickup_month")


def recount(paths: Sequence[str | Path], start: date) -> list[dict]:
    """Return one row per file and pickup month, from the first published day on."""
    rows = []
    with duckdb.connect() as db:
        db.execute("SET enable_progress_bar = false")  # In the log of a job, each bar is a line.
        for path in map(Path, paths):
            columns = [name for (name,) in db.execute("SELECT name FROM parquet_schema(?)", [str(path)]).fetchall()]
            [pickup] = [name for name in columns if name.endswith("pickup_datetime")]
            [dropoff] = [name for name in columns if name.endswith("dropoff_datetime")]
            has_source = "request_source" in columns
            source = "request_source" if has_source else "NULL::VARCHAR"
            counted = db.execute(
                f"""
                SELECT '{path.name.partition("_")[0]}'                                     AS service,
                       '{path.name}'                                                       AS source_file,
                       strftime({pickup}, '%Y-%m')                                         AS pickup_month,
                       count(*)                                                            AS records,
                       count(*) FILTER (passenger_count > 0)                               AS passenger_count_above_zero,
                       count(*) FILTER (passenger_count = 0)                               AS passenger_count_zero,
                       count(*) FILTER (passenger_count < 0)                               AS passenger_count_invalid,
                       count(*) FILTER (passenger_count IS NULL)                           AS passenger_count_missing,
                       count(*) FILTER (payment_type = 0)                                  AS payment_type_flex_fare,
                       count(*) FILTER (payment_type IN (1, 2, 3, 4, 5, 6))                AS payment_type_other_fare,
                       count(*) FILTER (payment_type NOT IN (0, 1, 2, 3, 4, 5, 6))         AS payment_type_unknown,
                       count(*) FILTER (payment_type IS NULL)                              AS payment_type_missing,
                       count(*) FILTER ({has_source})                                      AS request_source_delivered,
                       count({source})                                                     AS request_source_known,
                       sum(total_amount::DECIMAL(18, 2))                                   AS charges,
                       sum(('0x' || md5(concat_ws('|',
                           coalesce(VendorID::BIGINT::VARCHAR, ''),
                           coalesce({pickup}::VARCHAR, ''),
                           coalesce({dropoff}::VARCHAR, ''),
                           coalesce(PULocationID::BIGINT::VARCHAR, ''),
                           coalesce(DOLocationID::BIGINT::VARCHAR, ''),
                           coalesce(trip_distance::DECIMAL(18, 2)::VARCHAR, ''),
                           coalesce(passenger_count::BIGINT::VARCHAR, ''),
                           coalesce(payment_type::BIGINT::VARCHAR, ''),
                           coalesce({source}, ''),
                           coalesce(total_amount::DECIMAL(18, 2)::VARCHAR, '')
                       ))[1:15])::BIGINT::HUGEINT)                                         AS fingerprint
                FROM read_parquet(?)
                WHERE {pickup} >= TIMESTAMP '{start}'
                GROUP BY pickup_month
                ORDER BY pickup_month
                """,
                [str(path)],
            )
            names = [column[0] for column in counted.description]
            rows += [dict(zip(names, row, strict=True)) for row in counted.fetchall()]
    return rows


def differences(expected: list[dict], found: list[dict]) -> list[str]:
    """Name every file and pickup month that the lakehouse counts in another way than the files."""
    files, lakehouse = ({tuple(row[name] for name in KEY): row for row in rows} for rows in (expected, found))
    reasons = []
    for key in sorted(files.keys() | lakehouse.keys()):
        place = f"{key[0]}, pickups of {key[1]}"
        if key not in lakehouse or key not in files:
            reasons.append(f"{place}: not in the {'files' if key in lakehouse else 'lakehouse'}")
            continue
        right, wrong = files[key], lakehouse[key]
        changed = [name for name in right if right[name] != wrong[name]]
        if changed == ["fingerprint"]:
            reasons.append(f"{place}: other rows, with the same counts and charges")
        elif changed:
            values = (f"{name} {wrong[name]} instead of {right[name]}" for name in changed if name != "fingerprint")
            reasons.append(f"{place}: {', '.join(values)}")
    return reasons
