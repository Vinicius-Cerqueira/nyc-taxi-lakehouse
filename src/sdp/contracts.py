"""The schemas that TLC has delivered for each taxi service. A person approves each one before a file is stored.

The file name decides which contract applies. It has the service and the month of the delivery. The pickup time
cannot decide, because every file also holds a few trips of the months next to it."""

from __future__ import annotations

import re
from dataclasses import dataclass

_DELIVERY_MONTH = re.compile(r"\d{4}-\d{2}")
_FILE_NAME = re.compile(r"(?:(?P<service>[a-z]+)_tripdata_)?(?P<month>\d{4}-\d{2})(?:\.parquet)?")


@dataclass(frozen=True)
class SourceContract:
    """The exact columns of every file from this month until the next contract."""

    first_month: str
    columns: dict[str, str]  # Name and Spark type, as in the Parquet footer
    service: str = "yellow"

    @property
    def ddl(self) -> str:
        """Write the schema for the reader. Parquet stores a column of the null type as integers without values."""
        return ", ".join(
            f"`{name}` {'INT' if data_type == 'VOID' else data_type}" for name, data_type in self.columns.items()
        )

    @property
    def folder(self) -> str:
        """Name the landing folder of this contract. The streams know the yellow ones without the service."""
        return ("" if self.service == "yellow" else f"{self.service}_") + f"schema_{self.first_month}"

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

CONTRACTS = (  # Yellow taxis
    SourceContract("2022-12", _DECEMBER_2022),
    SourceContract("2023-02", _FEBRUARY_2023),
    SourceContract("2025-01", _JANUARY_2025),
    SourceContract("2026-06", _JUNE_2026),
)

# Green files changed in the same months. They have the type of trip and a fee that TLC never filled in, and no
# airport fee. The payment and trip types were decimals too. These four describe the files of config/green_manifest.json.
_GREEN_DECEMBER_2022 = {
    "VendorID": "BIGINT",
    "lpep_pickup_datetime": "TIMESTAMP_NTZ",
    "lpep_dropoff_datetime": "TIMESTAMP_NTZ",
    "store_and_fwd_flag": "STRING",
    "RatecodeID": "DOUBLE",
    "PULocationID": "BIGINT",
    "DOLocationID": "BIGINT",
    "passenger_count": "DOUBLE",
    "trip_distance": "DOUBLE",
    "fare_amount": "DOUBLE",
    "extra": "DOUBLE",
    "mta_tax": "DOUBLE",
    "tip_amount": "DOUBLE",
    "tolls_amount": "DOUBLE",
    "ehail_fee": "VOID",
    "improvement_surcharge": "DOUBLE",
    "total_amount": "DOUBLE",
    "payment_type": "DOUBLE",
    "trip_type": "DOUBLE",
    "congestion_surcharge": "DOUBLE",
}
_GREEN_FEBRUARY_2023 = _GREEN_DECEMBER_2022 | {
    "VendorID": "INT",
    "RatecodeID": "BIGINT",
    "PULocationID": "INT",
    "DOLocationID": "INT",
    "passenger_count": "BIGINT",
    "ehail_fee": "DOUBLE",
    "payment_type": "BIGINT",
    "trip_type": "BIGINT",
}
_GREEN_JANUARY_2025 = _GREEN_FEBRUARY_2023 | {"cbd_congestion_fee": "DOUBLE"}
_GREEN_JUNE_2026 = _GREEN_JANUARY_2025 | {"request_source": "STRING"}

GREEN_CONTRACTS = (
    SourceContract("2022-12", _GREEN_DECEMBER_2022, "green"),
    SourceContract("2023-02", _GREEN_FEBRUARY_2023, "green"),
    SourceContract("2025-01", _GREEN_JANUARY_2025, "green"),
    SourceContract("2026-06", _GREEN_JUNE_2026, "green"),
)
_BY_SERVICE = {"yellow": CONTRACTS, "green": GREEN_CONTRACTS}

# The files of Uber and Lyft rides, as a study observed them in two months. They have no fare of a taximeter and no provider.
# contract_for() does not know them on purpose. Nobody approved a file with these columns, so the lakehouse refuses them.
HVFHV_OBSERVED = SourceContract(
    "2026-09",
    {
        "hvfhs_license_num": "STRING",
        "dispatching_base_num": "STRING",
        "originating_base_num": "STRING",
        "request_datetime": "TIMESTAMP_NTZ",
        "on_scene_datetime": "TIMESTAMP_NTZ",
        "pickup_datetime": "TIMESTAMP_NTZ",
        "dropoff_datetime": "TIMESTAMP_NTZ",
        "PULocationID": "INT",
        "DOLocationID": "INT",
        "trip_miles": "DOUBLE",
        "trip_time": "BIGINT",
        "base_passenger_fare": "DOUBLE",
        "tolls": "DOUBLE",
        "bcf": "DOUBLE",
        "sales_tax": "DOUBLE",
        "congestion_surcharge": "DOUBLE",
        "airport_fee": "DOUBLE",
        "tips": "DOUBLE",
        "driver_pay": "DOUBLE",
        "shared_request_flag": "STRING",
        "shared_match_flag": "STRING",
        "access_a_ride_flag": "STRING",
        "wav_request_flag": "STRING",
        "wav_match_flag": "STRING",
        "cbd_congestion_fee": "DOUBLE",
    },
    "fhvhv",
)


def delivery_month(file_name: str) -> str:
    return _DELIVERY_MONTH.search(file_name)[0]


def contract_for(file_name: str) -> SourceContract:
    """Return the last contract of this service that started by the month of this file.

    The name has both, as in green_tripdata_2026-10.parquet. A month alone means a yellow file."""
    name = _FILE_NAME.fullmatch(file_name)
    contracts = name and _BY_SERVICE.get(name["service"] or "yellow")
    if not contracts:
        raise ValueError(f"{file_name}: nobody approved a schema for files with this name")
    started = [contract for contract in contracts if contract.first_month <= name["month"]]
    if not started:
        raise ValueError(f"{file_name}: the first approved schema is from {contracts[0].first_month}")
    return started[-1]
