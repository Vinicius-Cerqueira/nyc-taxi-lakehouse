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
}
# What analysis/reproduce.py computes from the 43 approved files. --references prints these lines again.
REFERENCE: dict[str, int | Decimal] = {
    "file_rows": 154_438_627,
    "trips": 151_038_929,
    "flex_fare": 22_838_262,
    "total_amount": Decimal("4234080975.490000"),
    "trips_with_passenger_count": 126_880_967,
    "passengers": 169_404_655,
    "trips_from_other_files": 1_300,
}
REFERENCE_VERSIONS = "f275e7488e8549a3ae8ac57520d5773902464a8df84e05b44f6f9aec7a5146ba"


def versions_digest(versions: Iterable[tuple[str, str]]) -> str:
    """Name a set of approved file versions, whatever their order."""
    lines = "".join(f"{file_name} {sha256}\n" for file_name, sha256 in sorted(versions))
    return hashlib.sha256(lines.encode("utf-8")).hexdigest()
