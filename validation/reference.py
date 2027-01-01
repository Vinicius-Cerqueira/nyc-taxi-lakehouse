"""Expected contracts and totals, computed in DuckDB without pipeline code. This module needs no Spark."""

from __future__ import annotations

import hashlib
from collections.abc import Iterable
from decimal import Decimal

GOLD_CONTRACT = {
    "VendorID": "bigint",
    "tpep_pickup_datetime": "timestamp_ntz",
    "tpep_dropoff_datetime": "timestamp_ntz",
    "PULocationID": "bigint",
    "DOLocationID": "bigint",
    "passenger_count": "bigint",
    "trip_distance": "double",
    "payment_type": "bigint",
    "request_source": "string",
    "total_amount": "double",
}
MONTHLY_CONTRACT = {
    "pickup_month": "string",
    "fare_type": "string",
    "trips": "bigint",
    "total_amount": "decimal(38,6)",
    "trips_with_passenger_count": "bigint",
    "passengers": "bigint",
    "trips_from_other_files": "bigint",
    "trips_recorded_twice": "bigint",
}
# What analysis/reproduce.py computes from the 47 approved files, for the months that TLC delivered.
# --references prints these lines again.
REFERENCE: dict[str, int | Decimal] = {
    "file_rows": 169_547_590,
    "trips": 166_147_858,
    "flex_fare": 27_244_313,
    "total_amount": Decimal("4704565371.970000"),
    "trips_with_passenger_count": 137_545_072,
    "passengers": 182_738_834,
    "trips_from_other_files": 1_384,
    "trips_recorded_twice": 387_200,
}
REFERENCE_VERSIONS = "f2fe7de8f17ee4d98f5a6925ff531837e537135c7dc66e1c8cf273e01db037aa"


def versions_digest(versions: Iterable[tuple[str, str]]) -> str:
    """Name a set of approved file versions, whatever their order."""
    lines = "".join(f"{file_name} {sha256}\n" for file_name, sha256 in sorted(versions))
    return hashlib.sha256(lines.encode("utf-8")).hexdigest()
