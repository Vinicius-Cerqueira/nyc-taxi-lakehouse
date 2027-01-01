"""Exercise failure and concurrency handling without a live Databricks pipeline."""

from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from pyspark.sql import functions as F

from analysis import run_analysis
from sdp import monitoring
from sdp.config import PublicationBlocked

ROOT = Path(__file__).resolve().parents[1]
DATASETS = ("batch_validation", "gold_trips")
CFG = SimpleNamespace(
    gold="taxi.gold_trips",
    gold_monthly="taxi.gold_monthly_trips",
    validation="taxi.batch_validation",
    publications="taxi.events",
    months=lambda: ["2023-04"],
)
APPROVED = [("april.parquet", "b" * 64)]


def _update(id_, state="COMPLETED", completed=DATASETS, **fields):
    return {"id": id_, "update_state": state, "completed_flows": list(completed), **fields}


def test_report_requires_the_same_update_before_and_after_reading_gold(monkeypatch):
    assert run_analysis.parse_args(["--root", "."]).config == "config/sdp.json"
    spark = Mock()
    queries, versions = Mock(return_value={"months": [{"pickup_month": "2023-04"}]}), Mock()
    monkeypatch.setattr(run_analysis, "run_queries", queries)
    monkeypatch.setattr(run_analysis, "require_approved_versions", versions)
    refreshed = (*DATASETS, "gold_monthly_trips")
    history = Mock(return_value=[_update("v1", completed=refreshed)])
    monkeypatch.setattr(monitoring, "update_history", history)

    run_analysis.analyze(spark, CFG, "queries.sql", APPROVED)
    queries.assert_called_once_with(spark, "queries.sql", CFG.gold, CFG.gold_monthly, "2023-04")
    versions.assert_called_once_with(spark, CFG.validation, APPROVED)
    history.side_effect = [[_update("v1", completed=refreshed)], [_update("v2", completed=refreshed)]]
    with pytest.raises(PublicationBlocked, match="changed during analysis"):
        run_analysis.analyze(spark, CFG, "queries.sql", APPROVED)
    history.side_effect = [[_update("v3")]]  # Only one of the two Gold tables was refreshed.
    with pytest.raises(PublicationBlocked, match="without evidence.*gold_monthly_trips"):
        run_analysis.analyze(spark, CFG, "queries.sql", APPROVED)


@pytest.mark.parametrize("state", ["FAILED", "CANCELED", "RUNNING", None])
def test_incomplete_update_blocks_analysis_before_reading_gold(monkeypatch, state):
    spark = Mock()
    latest = _update("new", state, (), error_events=2, first_error_flow="silver_trips")
    monkeypatch.setattr(monitoring, "update_history", Mock(return_value=[latest]))
    with pytest.raises(PublicationBlocked, match="new.*silver_trips"):
        run_analysis.analyze(spark, CFG, "queries.sql", APPROVED)
    spark.sql.assert_not_called()


def test_empty_log_cannot_establish_freshness(monkeypatch):
    monkeypatch.setattr(monitoring, "update_history", Mock(return_value=[]))
    with pytest.raises(PublicationBlocked, match="No SDP update"):
        monitoring.require_completed_update(None, "events", DATASETS)


@pytest.mark.spark
def test_event_history_orders_by_start_and_includes_pending_updates(spark, event_log):
    log = event_log(
        ("old", 1, "INFO", "update_progress", "COMPLETED", None, None),
        ("new", 2, "INFO", "create_update", None, None, None),
        ("new", 3, "INFO", "update_progress", "RUNNING", None, None),
        ("new", 4, "ERROR", "flow_progress", None, "silver_trips", "FAILED"),
        ("new", 5, "ERROR", "flow_progress", None, "gold_trips", "FAILED"),
        ("new", 6, "INFO", "update_progress", "FAILED", None, None),
        ("old", 7, "ERROR", "flow_progress", None, "late", "FAILED"),
        ("pending", 8, "INFO", "create_update", None, None, None),
    )
    old, failed, pending = monitoring.update_history(spark, log)
    assert old["update_state"] == "COMPLETED"
    assert failed["id"] == "new" and failed["update_state"] == "FAILED"
    assert failed["error_events"] == 2 and failed["first_error_flow"] == "silver_trips"
    assert pending["update_state"] is None
    with pytest.raises(PublicationBlocked, match="pending"):
        monitoring.require_completed_update(spark, log, DATASETS)


@pytest.mark.spark
def test_diagnostic_query_follows_the_latest_update(spark, event_log):
    log = event_log(
        ("old", 1, "ERROR", "flow_progress", None, "silver_trips", "FAILED"),
        ("new", 2, "INFO", "create_update", None, None, None),
        ("new", 3, "INFO", "planning_information", None, "gold_trips", None),
        ("new", 4, "ERROR", "flow_progress", None, "gold_trips", "FAILED"),
        ("new", 5, "INFO", "update_progress", "FAILED", None, None),
    )
    planned = "if(event_type = 'planning_information', 'Flow gold_trips has been planned to be executed as ROW_BASED.', message)"
    spark.table(log).withColumn("message", F.expr(planned)).createOrReplaceTempView(f"{log}_planned")
    sql = (ROOT / "validation/diagnose_sdp.sql").read_text(encoding="utf-8")
    rows = spark.sql(sql.replace("{event_log}", f"{log}_planned")).collect()
    columns = ("update_id", "flow", "flow_state", "update_state", "refresh_technique", "error_message")
    assert [tuple(row[column] for column in columns) for row in rows] == [
        ("new", None, None, None, None, None),
        ("new", "gold_trips", None, None, "ROW_BASED", None),
        ("new", "gold_trips", "FAILED", None, None, "test message"),
        ("new", None, None, "FAILED", None, None),
    ]


FULL_REFRESH = [
    ("full", 1, "INFO", "create_update", None, None, None),
    ("full", 2, "INFO", "flow_progress", None, "workspace.nyc_taxi.batch_validation", "COMPLETED"),
    ("full", 3, "INFO", "flow_progress", None, "`workspace`.`nyc_taxi`.`gold_trips`", "COMPLETED"),
    ("full", 4, "INFO", "update_progress", "COMPLETED", None, None),
]
FAILED_REFRESH = [
    ("failed", 5, "INFO", "create_update", None, None, None),
    ("failed", 6, "ERROR", "flow_progress", None, "workspace.nyc_taxi.gold_trips", "FAILED"),
    ("failed", 7, "INFO", "update_progress", "FAILED", None, None),
]


@pytest.mark.spark
@pytest.mark.parametrize(
    "flows",
    [[], [("later", 9, "INFO", "flow_progress", None, "workspace.nyc_taxi.silver_trips", "COMPLETED")]],
    ids=["no_dataset_events", "silver_only"],
)
def test_completed_update_that_skipped_gold_cannot_hide_a_failed_refresh(spark, event_log, flows):
    """A selective refresh can finish as COMPLETED while Gold still holds an older result."""
    healthy = event_log(*FULL_REFRESH)
    assert monitoring.require_completed_update(spark, healthy, DATASETS)["id"] == "full"

    log = event_log(
        *FULL_REFRESH,
        *FAILED_REFRESH,
        ("later", 8, "INFO", "create_update", None, None, None),
        *flows,
        ("later", 10, "INFO", "update_progress", "COMPLETED", None, None),
    )
    with pytest.raises(PublicationBlocked, match="later.*without evidence.*batch_validation, gold_trips"):
        monitoring.require_completed_update(spark, log, DATASETS)


@pytest.mark.spark
def test_report_requires_the_versions_approved_in_the_manifest(spark):
    """A failed staging task starts no update, so the log alone still looks healthy."""
    import uuid

    view = "validation_" + uuid.uuid4().hex
    a, b = "a" * 64, "b" * 64
    try:
        spark.createDataFrame(
            [("april.parquet", a, True)], "source_file STRING, sha256 STRING, ok BOOLEAN"
        ).createOrReplaceTempView(view)
        monitoring.require_approved_versions(spark, view, [("april.parquet", a)])
        with pytest.raises(PublicationBlocked) as error:
            monitoring.require_approved_versions(spark, view, [("april.parquet", b)])
        assert f"approved but not validated: april.parquet {b}" in str(error.value)
        assert f"validated but not approved: april.parquet {a}" in str(error.value)
    finally:
        spark.catalog.dropTempView(view)


@pytest.mark.spark
def test_only_a_rejection_after_the_last_refresh_is_pending(spark):
    """The log keeps every rejection, including the ones that were resolved later."""
    import uuid

    log = "rejections_" + uuid.uuid4().hex
    approved = [("february.parquet", "a" * 64), ("march.parquet", "b" * 64), ("april.parquet", "c" * 64)]
    refreshed_at = spark.sql("SELECT timestamp_seconds(10) AS moment").first()["moment"]
    assert monitoring.pending_versions(spark, log, approved, refreshed_at) == []  # No rejection so far
    rows = [
        ("february.parquet", "d" * 64, 9),  # The source served the approved file again before the refresh.
        ("march.parquet", "b" * 64, 11),  # The approved bytes, with a wrong size in the manifest
        ("april.parquet", "d" * 64, 11),
        ("april.parquet", "e" * 64, 12),  # The source changed again.
    ]
    try:
        spark.createDataFrame(rows, "file_name STRING, received_sha256 STRING, ts BIGINT").selectExpr(
            "file_name", "received_sha256", "timestamp_seconds(ts) AS detected_at"
        ).createOrReplaceTempView(log)
        [pending] = monitoring.pending_versions(spark, log, approved, refreshed_at)
        assert (pending["file_name"], pending["sha256"]) == ("april.parquet", "e" * 64)
    finally:
        spark.catalog.dropTempView(log)
