"""Declare the streaming Bronze table, Silver, validation and the two Gold views.

The preceding job task stages the approved files. Register one Auto Loader flow per
staged version and retain older flows so a restored version keeps its checkpoint.
Gold runs its own checks because a failed validation view can retain earlier results.
The pipeline settings give the project folder (taxi.root), its JSON config (taxi.config) and the
catalog.schema of the target (taxi.schema)."""

import os
import sys

from pyspark import pipelines as dp
from pyspark.sql import SparkSession

spark = SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()
_ROOT = spark.conf.get("taxi.root")
# The pipeline also runs this file by path, without installing the project.
if os.path.join(_ROOT, "src") not in sys.path:
    sys.path.insert(0, os.path.join(_ROOT, "src"))

from sdp.bronze import bronze_schema_ddl, normalize_stream
from sdp.config import load_config, load_manifest
from sdp.gold import build_gold, build_monthly_trips
from sdp.quality import RULES, expected_batches_df, publication_gate, validate_batches
from sdp.silver import build_silver
from sdp.versions import (
    ExpectedBatch,
    approved_versions,
    expected_batches,
    flow_name,
    staged_versions,
)

CFG = load_config(spark.conf.get("taxi.config"), root=_ROOT, schema=spark.conf.get("taxi.schema"))
BATCHES = expected_batches(CFG, load_manifest(CFG.manifest))
APPROVED = approved_versions(BATCHES)
STAGED = staged_versions(CFG)
# The pipeline supplies the catalog and schema.
BRONZE, SILVER, GOLD, GOLD_MONTHLY = (
    t.rsplit(".", 1)[-1] for t in (CFG.bronze, CFG.silver, CFG.gold, CFG.gold_monthly)
)
# Enable the timestampNtz table feature at creation time.

NTZ = {"delta.feature.timestampNtz": "supported"}

# Bronze

dp.create_streaming_table(
    name=BRONZE,
    comment="Append-only Bronze trips with one Auto Loader flow per staged file version.",
    schema=bronze_schema_ddl(),
    # Block destructive changes to the append-only table.
    # Keep data and checkpoints across full refreshes.
    table_properties={"delta.appendOnly": "true", "pipelines.reset.allowed": "false", **NTZ},
)


def _register_flow(file_batch: ExpectedBatch) -> None:
    @dp.append_flow(target=BRONZE, name=flow_name(file_batch))
    def _flow():
        stream = (
            spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "parquet")
            .option("pathGlobFilter", file_batch.file_name)
            .load(file_batch.directory)
        )
        return normalize_stream(stream, file_batch.file_name, file_batch.sha256)


# Keep a stable flow for every staged version, including those no longer selected.
# The manifest selects the versions for Silver. A missing file fails validation.


for _version in STAGED:
    _register_flow(_version)

# Silver, file version checks and Gold


@dp.materialized_view(
    name=SILVER,
    comment="Approved trips by pickup time, normalized without deduplication.",
    table_properties=NTZ,
)
def silver_trips():
    return build_silver(spark.read.table(BRONZE), APPROVED, CFG)


def _batch_checks():
    return validate_batches(
        spark.read.table(BRONZE),
        spark.read.table(SILVER),
        expected_batches_df(spark, BATCHES),
        CFG,
    )


@dp.materialized_view(
    name="batch_validation",
    comment="Row counts, amount totals and validation rules per source file and hash.",
)
@dp.expect_all_or_fail({name: f"NOT array_contains(reasons, '{name}')" for name in RULES})
def batch_validation():
    return _batch_checks()


@dp.materialized_view(
    name=GOLD,
    comment="Five consumer columns, refreshed only after successful batch validation.",
    table_properties=NTZ,
)
def gold_trips():
    return build_gold(spark.read.table(SILVER), publication_gate(_batch_checks()))


@dp.materialized_view(
    name=GOLD_MONTHLY,
    comment="Trips, charges and unusable passenger counts by pickup month and channel, behind the same checks.",
)
def gold_monthly_trips():
    return build_monthly_trips(spark.read.table(SILVER), publication_gate(_batch_checks()))
