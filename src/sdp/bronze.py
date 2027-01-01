"""Turn every delivered schema into one Bronze schema without losing values."""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from sdp.contracts import SourceContract
from sdp.guards import guard_filter

MAX_EXACT_DOUBLE_INTEGER = 2**53

# Files up to January 2023 store passenger_count and RatecodeID as doubles. Later ones use integers.
# Bronze keeps doubles for all of them and checks that every integer fits exactly.
# Silver checks that the conversion back to BIGINT is lossless.

BRONZE_COLUMNS: dict[str, str] = {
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
}
RESCUED_COLUMN = "_rescued_data"  # Auto Loader puts here what does not fit the contract.
LINEAGE_COLUMNS = {"source_file": "STRING", "sha256": "STRING", "ingested_at": "TIMESTAMP"}
_VERSION_IN_PATH = r"sha256_([0-9a-f]{64})"


def normalize(files: DataFrame, contract: SourceContract) -> DataFrame:
    """Give the files of one contract the Bronze names and types, and the version found in their path.

    A column that the contract does not have becomes a typed NULL."""
    delivered = {name.lower(): (name, data_type) for name, data_type in contract.columns.items()}
    path, rescued = F.col("_metadata.file_path"), F.col(RESCUED_COLUMN)
    failures = [(rescued.isNotNull(), F.concat(path, F.lit(": data outside the contract: "), rescued))]
    columns = []
    for name, data_type in BRONZE_COLUMNS.items():
        source, source_type = delivered.get(name.lower(), (None, None))
        value = F.lit(None) if source is None else F.col(f"`{source}`")
        if data_type == "DOUBLE" and source_type in ("INT", "BIGINT"):
            # between() avoids abs(), which overflows for the smallest BIGINT.
            inexact = ~value.between(-MAX_EXACT_DOUBLE_INTEGER, MAX_EXACT_DOUBLE_INTEGER)
            message = F.lit(f": {name} without an exact DOUBLE representation: ")
            failures.append((inexact, F.concat(path, message, value.cast("string"))))
        columns.append(value.cast(data_type).alias(name))
    return files.where(guard_filter(failures)).select(
        *columns,
        F.col("_metadata.file_name").alias("source_file"),
        F.regexp_extract(path, _VERSION_IN_PATH, 1).alias("sha256"),
        F.current_timestamp().alias("ingested_at"),
    )


def bronze_schema_ddl() -> str:
    columns = {**BRONZE_COLUMNS, **LINEAGE_COLUMNS}
    return ", ".join(f"`{name}` {data_type}" for name, data_type in columns.items())
