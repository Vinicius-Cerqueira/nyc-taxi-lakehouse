"""What differs between the taxi services that TLC publishes in separate files. Everything else is shared.

Both dictionaries define the two times as the moment when the meter was engaged and disengaged. Both files store them
in local New York time: no trip starts in the hour that the clock skips in March. So the pickup month means the same
in both services, although the names of the columns differ."""

from __future__ import annotations

from dataclasses import dataclass

from sdp.contracts import CONTRACTS, GREEN_CONTRACTS, SourceContract


@dataclass(frozen=True)
class Service:
    name: str  # As in the file names of TLC
    pickup: str
    dropoff: str
    contracts: tuple[SourceContract, ...]
    bronze_columns: dict[str, str]  # Every column of every contract, in the type that holds all its values
    late_files: int  # No trip arrived more files than this after its pickup month.

    @property
    def file_prefix(self) -> str:
        return f"{self.name}_tripdata_"

    @property
    def counts(self) -> tuple[str, ...]:
        """Name the whole numbers that TLC stored as decimals until January 2023."""
        later = {name for contract in self.contracts for name, kind in contract.columns.items() if kind == "BIGINT"}
        return tuple(name for name, kind in self.bronze_columns.items() if kind == "DOUBLE" and name in later)

    @property
    def silver_columns(self) -> dict[str, str]:
        return self.bronze_columns | dict.fromkeys(self.counts, "BIGINT")


YELLOW = Service(
    name="yellow",
    pickup="tpep_pickup_datetime",
    dropoff="tpep_dropoff_datetime",
    contracts=CONTRACTS,
    bronze_columns={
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
        "cbd_congestion_fee": "DOUBLE",
        "request_source": "STRING",
    },
    late_files=2,
)
GREEN = Service(
    name="green",
    pickup="lpep_pickup_datetime",
    dropoff="lpep_dropoff_datetime",
    contracts=GREEN_CONTRACTS,
    bronze_columns={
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
        "ehail_fee": "DOUBLE",
        "improvement_surcharge": "DOUBLE",
        "total_amount": "DOUBLE",
        "payment_type": "DOUBLE",
        "trip_type": "DOUBLE",
        "congestion_surcharge": "DOUBLE",
        "cbd_congestion_fee": "DOUBLE",
        "request_source": "STRING",
    },
    late_files=1,
)
SERVICES = {service.name: service for service in (YELLOW, GREEN)}
