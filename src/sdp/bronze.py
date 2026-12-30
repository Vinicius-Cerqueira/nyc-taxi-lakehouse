"""Define the Bronze schema and normalize each source file into it without losing values."""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from sdp.config import PublicationBlocked
from sdp.guards import guard_filter

MAX_EXACT_DOUBLE_INTEGER = 2**53

# January stores passenger_count and RatecodeID as doubles. Other months use integers.
# Check that the integer values fit exactly in a double before combining the schemas.
# Silver checks that conversion back to BIGINT is lossless.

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
}
# No version loads without these. Staging requires every column, but only in files it has not stored yet.
REQUIRED_COLUMNS = [
    "VendorID",
    "passenger_count",
    "total_amount",
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
]
RESCUED_COLUMN = "_rescued_data"  # Added by Auto Loader during schema inference
LINEAGE_COLUMNS = {"source_file": "STRING", "sha256": "STRING", "ingested_at": "TIMESTAMP"}

_INTEGER_TYPES = (T.ByteType, T.ShortType, T.IntegerType, T.LongType)
_INPUT_TYPES = {
    "BIGINT": _INTEGER_TYPES,
    "DOUBLE": (*_INTEGER_TYPES, T.FloatType, T.DoubleType),
    "TIMESTAMP_NTZ": (T.TimestampNTZType,),
    "STRING": (T.StringType,),
}


@dataclass(frozen=True)
class BronzeCast:
    destination: str  # Target column
    source: str | None  # Missing optional fields become NULL.
    data_type: str
    check_precision: bool  # Check the exact integer range before casting to DOUBLE.


def plan_bronze_casts(
    schema: T.StructType, ignore: tuple[str, ...] = (), *, require_all_columns: bool = False
) -> list[BronzeCast]:
    """Plan compatible casts from schema metadata alone.

    Reject unexpected fields, missing required fields, case collisions, timestamps with
    time zones and incompatible numeric types."""
    by_name = {}
    for field in schema.fields:
        if field.name in ignore:
            continue
        key = field.name.lower()
        if key in by_name:
            raise PublicationBlocked([f"columns that differ only in case: {field.name}"])
        by_name[key] = field

    allowed = {c.lower() for c in BRONZE_COLUMNS}
    reasons = [f"unexpected column: {c.name}" for k, c in by_name.items() if k not in allowed]
    required = BRONZE_COLUMNS if require_all_columns else REQUIRED_COLUMNS
    reasons += [f"missing required column: {c}" for c in required if c.lower() not in by_name]

    plan = []
    for name, data_type in BRONZE_COLUMNS.items():
        field = by_name.get(name.lower())
        if field is None:
            plan.append(BronzeCast(name, None, data_type, False))
            continue
        source = field.dataType
        if not isinstance(source, _INPUT_TYPES[data_type]):
            reasons.append(
                f"incompatible type in {field.name}: {source.simpleString()} -> {data_type.lower()}"
            )
            continue
        check_exact = data_type == "DOUBLE" and isinstance(source, _INTEGER_TYPES)
        plan.append(BronzeCast(name, field.name, data_type, check_exact))

    if reasons:
        raise PublicationBlocked(reasons)
    return plan


def precision_violations(plan: list[BronzeCast]) -> dict[str, Column]:
    """Check the exact integer range before casting. abs() can overflow for BIGINT_MIN."""
    limit = MAX_EXACT_DOUBLE_INTEGER
    return {
        cast.source: ~F.col(f"`{cast.source}`").between(-limit, limit)
        for cast in plan
        if cast.source is not None and cast.check_precision
    }


def project_bronze(df: DataFrame, plan: list[BronzeCast]) -> DataFrame:
    """Apply the same column order, names and typed NULLs to every source file."""
    columns = []
    for cast in plan:
        value = F.lit(None) if cast.source is None else F.col(f"`{cast.source}`")
        columns.append(value.cast(cast.data_type).alias(cast.destination))
    return df.select(*columns)


def with_lineage(df: DataFrame, file_name: str, sha256: str) -> DataFrame:
    return df.select(
        "*",
        F.lit(file_name).alias("source_file"),
        F.lit(sha256).alias("sha256"),
        F.current_timestamp().alias("ingested_at"),
    )


def normalize_stream(df: DataFrame, file_name: str, sha256: str) -> DataFrame:
    """Normalize one Auto Loader stream and reject rescued data or lossy casts."""
    plan = plan_bronze_casts(df.schema, ignore=(RESCUED_COLUMN,))
    failures = []
    if RESCUED_COLUMN in df.columns:
        rescued = F.col(RESCUED_COLUMN)
        message = F.concat(F.lit(f"{file_name}: data outside the inferred schema: "), rescued)
        failures.append((rescued.isNotNull(), message))
    for name, invalid in precision_violations(plan).items():
        message = F.concat(
            F.lit(f"{file_name}: {name} without an exact DOUBLE representation: "),
            F.col(f"`{name}`").cast("string"),
        )
        failures.append((invalid, message))
    rows = project_bronze(df.where(guard_filter(failures)), plan)
    return with_lineage(rows, file_name, sha256)


def bronze_schema_ddl() -> str:
    columns = {**BRONZE_COLUMNS, **LINEAGE_COLUMNS}
    return ", ".join(f"`{name}` {dtype}" for name, dtype in columns.items())
