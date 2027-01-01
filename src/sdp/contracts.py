"""The schemas that TLC has delivered, each one approved by a person.

The month in the file name decides which contract applies. The pickup time cannot, because every file
also holds a few trips of the months next to it."""

from __future__ import annotations

import re
from dataclasses import dataclass

_DELIVERY_MONTH = re.compile(r"\d{4}-\d{2}")


@dataclass(frozen=True)
class SourceContract:
    """The exact columns of every file from this month until the next contract."""

    first_month: str
    columns: dict[str, str]  # Name and Spark type, as in the Parquet footer

    @property
    def ddl(self) -> str:
        return ", ".join(f"`{name}` {data_type}" for name, data_type in self.columns.items())

    def differences(self, delivered: dict[str, str]) -> list[str]:
        """Name every column that is missing, new or of another type."""
        reasons = [f"missing column: {name}" for name in self.columns if name not in delivered]
        for name, data_type in delivered.items():
            approved = self.columns.get(name)
            if approved is None:
                reasons.append(f"unexpected column: {name}")
            elif data_type != approved:
                reasons.append(f"changed type: {name} is {data_type}, approved {approved}")
        return reasons


_DECEMBER_2022 = {
    "VendorID": "BIGINT",
    "tpep_pickup_datetime": "TIMESTAMP_NTZ",
    "tpep_dropoff_datetime": "TIMESTAMP_NTZ",
    "passenger_count": "DOUBLE",
    "trip_distance": "DOUBLE",
    "RatecodeID": "DOUBLE",
    "store_and_fwd_flag": "STRING",
    "PULocationID": "BIGINT",
    "DOLocationID": "BIGINT",
    "payment_type": "BIGINT",
    "fare_amount": "DOUBLE",
    "extra": "DOUBLE",
    "mta_tax": "DOUBLE",
    "tip_amount": "DOUBLE",
    "tolls_amount": "DOUBLE",
    "improvement_surcharge": "DOUBLE",
    "total_amount": "DOUBLE",
    "congestion_surcharge": "DOUBLE",
    "airport_fee": "DOUBLE",
}
# Counts became integers, identifiers became narrower and the airport fee got a capital letter.
_FEBRUARY_2023 = {name: kind for name, kind in _DECEMBER_2022.items() if name != "airport_fee"} | {
    "VendorID": "INT",
    "passenger_count": "BIGINT",
    "RatecodeID": "BIGINT",
    "PULocationID": "INT",
    "DOLocationID": "INT",
    "Airport_fee": "DOUBLE",
}
# The charge for entering Manhattan's congestion zone began in January 2025.
_JANUARY_2025 = _FEBRUARY_2023 | {"cbd_congestion_fee": "DOUBLE"}
# TLC began to say which app or call center requested a trip.
_JUNE_2026 = _JANUARY_2025 | {"request_source": "STRING"}

CONTRACTS = (
    SourceContract("2022-12", _DECEMBER_2022),
    SourceContract("2023-02", _FEBRUARY_2023),
    SourceContract("2025-01", _JANUARY_2025),
    SourceContract("2026-06", _JUNE_2026),
)


def delivery_month(file_name: str) -> str:
    return _DELIVERY_MONTH.search(file_name)[0]


def contract_for(file_name: str) -> SourceContract:
    """Return the last contract that started by the month of this file."""
    month = delivery_month(file_name)
    started = [contract for contract in CONTRACTS if contract.first_month <= month]
    if not started:
        raise ValueError(f"{file_name}: the first approved schema is from {CONTRACTS[0].first_month}")
    return started[-1]
