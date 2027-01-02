"""Declare the streaming Bronze table, Silver, validation, the trips of each day and the two Gold views of one taxi service.

The settings say which service. Green taxis have no public Gold yet, so their graph ends before it.

The preceding job task stages the approved files and publishes their versions in a table. One Auto Loader
flow per schema contract finds the new files. Both Gold tables check their own input against the validation,
because a failed validation can leave an earlier verdict visible. The pipeline settings give the project folder (taxi.root), its JSON config
(taxi.config) and the catalog.schema of the target (taxi.schema)."""

import hashlib
import os
import sys

from pyspark import pipelines as dp
from pyspark.sql import SparkSession

spark = SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()
_ROOT = spark.conf.get("taxi.root")
# The pipeline also runs this file by path, without installing the project.
if os.path.join(_ROOT, "src") not in sys.path:
    sys.path.insert(0, os.path.join(_ROOT, "src"))

from sdp.bronze import RESCUED_COLUMN, bronze_schema_ddl, normalize
from sdp.completeness import build_daily_volume
from sdp.config import load_config
from sdp.contracts import SourceContract
from sdp.gold import build_gold, build_monthly_trips
from sdp.landing import contract_folder
from sdp.quality import RULES, publication_gate, validate_batches
from sdp.silver import build_silver

CFG = load_config(spark.conf.get("taxi.config"), root=_ROOT, schema=spark.conf.get("taxi.schema"))
SERVICE = CFG.service
# The pipeline supplies the catalog and schema.
BRONZE, SILVER, GOLD, GOLD_MONTHLY = (
    t.rsplit(".", 1)[-1] for t in (CFG.bronze, CFG.silver, CFG.gold, CFG.gold_monthly)
)
# timestampNtz must be enabled at creation time. Row tracking lets the views read only the rows that changed.
TRIPS = {"delta.feature.timestampNtz": "supported", "delta.enableRowTracking": "true"}
# One new month changes a tenth of the small approvals table. The automatic policy takes that for a large
# change and recomputes every trip. This one falls back to a full refresh only when it has to.
CHANGED_ROWS_ONLY = "incremental"


def _approvals():
    """Read the approved versions from a table. A list in memory would force a full refresh every time."""
    return spark.read.table(CFG.approvals)


# Bronze

dp.create_streaming_table(
    name=BRONZE,
    comment="Append-only Bronze trips with one Auto Loader flow per schema contract.",
    schema=bronze_schema_ddl(SERVICE),
    # Block destructive changes to the append-only table.
    # Keep data and checkpoints across full refreshes.
    table_properties={"delta.appendOnly": "true", "pipelines.reset.allowed": "false", **TRIPS},
)


def _register_flow(contract: SourceContract) -> None:
    folder = contract_folder(CFG.landing, contract)
    # Another landing folder is another stream, so its name must differ too.
    directory = hashlib.sha256(folder.encode("utf-8")).hexdigest()[:8]
    source = contract.folder.replace("schema_", "").replace("-", "_")  # 2026_06 or green_2026_06

    @dp.append_flow(target=BRONZE, name=f"bronze_from_{source}_{directory}")
    def _flow():
        files = (
            spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "parquet")
            .option("rescuedDataColumn", RESCUED_COLUMN)
            .schema(contract.ddl)
            .load(f"{folder}/*/*")  # <file name>/sha256_<hash>
        )
        return normalize(files, contract)


for _contract in SERVICE.contracts:
    _register_flow(_contract)

# Silver, file version checks, the volume of each day and Gold


@dp.materialized_view(
    name=SILVER,
    comment="Trips of the current file versions, normalized without deduplication.",
    table_properties=TRIPS,
)
def silver_trips():
    return build_silver(spark.read.table(BRONZE), spark.read.table(CFG.replaced), CFG.start, SERVICE)


@dp.materialized_view(
    name="batch_validation",
    comment="Row counts, amount totals and validation rules per source file and hash.",
    refresh_policy=CHANGED_ROWS_ONLY,
)
@dp.expect_all_or_fail({name: f"NOT array_contains(reasons, '{name}')" for name in RULES})
def batch_validation():
    return validate_batches(spark.read.table(BRONZE), spark.read.table(SILVER), _approvals(), CFG.start, SERVICE)


@dp.materialized_view(
    name="daily_volume",
    comment="Trip records by local pickup day, provider and type of fare. A day that the source lost shows here.",
    refresh_policy=CHANGED_ROWS_ONLY,
)
def daily_volume():
    return build_daily_volume(spark.read.table(SILVER), SERVICE)


def _gate():
    return publication_gate(spark.read.table(SILVER), spark.read.table("batch_validation"), _approvals())


if GOLD:

    @dp.materialized_view(
        name=GOLD,
        comment="One row per trip for consumers, refreshed only after successful batch validation.",
        table_properties=TRIPS,
        refresh_policy=CHANGED_ROWS_ONLY,
    )
    def gold_trips():
        return build_gold(spark.read.table(SILVER), _gate())

    @dp.materialized_view(
        name=GOLD_MONTHLY,
        comment="Trips, charges and passenger coverage by pickup month and type of fare, behind the same checks.",
        refresh_policy=CHANGED_ROWS_ONLY,
    )
    def gold_monthly_trips():
        return build_monthly_trips(spark.read.table(SILVER), _gate())
