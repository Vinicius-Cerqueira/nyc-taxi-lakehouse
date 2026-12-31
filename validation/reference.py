"""Expected contracts, file versions and totals. The DuckDB analyses read this too, so it needs no Spark."""

from decimal import Decimal

GOLD_CONTRACT = {
    "VendorID": "bigint",
    "passenger_count": "bigint",
    "total_amount": "double",
    "tpep_pickup_datetime": "timestamp_ntz",
    "tpep_dropoff_datetime": "timestamp_ntz",
}
MONTHLY_CONTRACT = {
    "pickup_month": "string",
    "channel": "string",
    "trips": "bigint",
    "total_amount": "decimal(38,6)",
    "trips_without_passenger_count": "bigint",
}
# Computed separately in DuckDB on exactly these five files.
REFERENCE = {
    "file_rows": 16_186_386,
    "period_rows": 16_186_282,
    "march_in_april_file": 41,
    "period_in_other_month_file": 333,
    "average_of_monthly_totals": Decimal("90120269.65"),
    "may_trips": 3_513_645,
    "may_eligible": 3_352_124,
    "may_coverage_pct": Decimal("95.40"),
    "flex_fare_trips": 428_665,
    "trips_without_passenger_count": 702_146,
}
REFERENCE_VERSIONS = {
    "yellow_tripdata_2023-01.parquet": "32df6f67578fa86c484a6b5ef23a5281992ff085521082340b0f9e5889e9a572",
    "yellow_tripdata_2023-02.parquet": "4809e6aaac64f05a62d16a25d55713be1537ad64fc261e895eaf2d2120fe750a",
    "yellow_tripdata_2023-03.parquet": "e7d44943111b007bf0e7084863511886e0db29f862f9a96239383a1f86c6c26e",
    "yellow_tripdata_2023-04.parquet": "95c01c53c865e06489179bdecce3a59603697a1557c4d5d183c20ae13a144dc6",
    "yellow_tripdata_2023-05.parquet": "9bd7d1c557bb9d0413619ba296b4828b884852a70bd07f2230b83f080d9a8591",
}
