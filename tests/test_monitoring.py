"""Exercise failure and concurrency handling without a live Databricks pipeline."""

from types import SimpleNamespace
from unittest.mock import Mock

import pytest
import run_analysis

from batch.config import PublicationBlocked
from sdp import monitoring


def test_default_source_and_explicit_batch(monkeypatch):
    from batch import gold

    assert run_analysis.parse_args(["--root", "."]).config == "config/sdp.json"
    assert run_analysis.parse_args(["--root", ".", "--engine", "batch"]).config == "config/batch.json"
    cfg = SimpleNamespace(gold="taxi.gold_trips", publications="taxi.events")
    spark = Mock()
    spark.sql.return_value.dtypes = [("tpep_pickup_datetime", "timestamp_ntz")]
    queries = Mock(return_value={})
    monkeypatch.setattr(run_analysis, "run_queries", queries)
    monkeypatch.setattr(run_analysis, "cross_check", Mock(return_value={}))
    publication = Mock(return_value={"gold_version": 7, "run_id": "b1"})
    monkeypatch.setattr(gold, "latest_publication", publication)
    healthy = [{"id": "v1", "update_state": "COMPLETED"}]
    history = Mock(return_value=healthy)
    monkeypatch.setattr(monitoring, "update_history", history)

    run_analysis.analyze(spark, cfg, "queries.sql", "sdp")
    publication.assert_not_called()
    queries.assert_called_once_with(spark, "queries.sql", cfg.gold)
    history.side_effect = [healthy, [{"id": "v2", "update_state": "COMPLETED"}]]
    with pytest.raises(PublicationBlocked, match="changed during analysis"):
        run_analysis.analyze(spark, cfg, "queries.sql", "sdp")

    run_analysis.analyze(spark, cfg, "queries.sql", "batch")
    queries.assert_called_with(spark, "queries.sql", "taxi.gold_trips VERSION AS OF 7")


@pytest.mark.parametrize("state", ["FAILED", "CANCELED", "RUNNING", None])
def test_incomplete_update_blocks_analysis_before_reading_gold(monkeypatch, state):
    spark = Mock()
    cfg = SimpleNamespace(gold="taxi.gold_trips", publications="taxi.events")
    latest = {"id": "new", "update_state": state, "error_events": 2, "first_error_flow": "silver_trips"}
    history = Mock(return_value=[latest])
    monkeypatch.setattr(monitoring, "update_history", history)
    with pytest.raises(PublicationBlocked, match="new.*silver_trips"):
        run_analysis.analyze(spark, cfg, "queries.sql", "sdp")
    spark.sql.assert_not_called()


def test_empty_log_cannot_establish_freshness(monkeypatch):
    monkeypatch.setattr(monitoring, "update_history", Mock(return_value=[]))
    with pytest.raises(PublicationBlocked, match="No SDP update"):
        monitoring.require_completed_update(None, "events")


@pytest.mark.spark
def test_event_history_orders_by_start_and_includes_pending_updates(spark):
    import uuid

    log = "events_" + uuid.uuid4().hex
    spark.sql("""
        SELECT named_struct('update_id', id, 'flow_name', flow) AS origin,
               ts AS timestamp, level, event_type,
               to_json(named_struct('update_progress', named_struct('state', state))) AS details
        FROM VALUES
          ('old', 1, 'INFO', 'update_progress', 'COMPLETED', NULL),
          ('new', 2, 'INFO', 'create_update', NULL, NULL),
          ('new', 3, 'INFO', 'update_progress', 'RUNNING', NULL),
          ('new', 4, 'ERROR', 'flow_progress', NULL, 'silver_trips'),
          ('new', 5, 'ERROR', 'flow_progress', NULL, 'gold_trips'),
          ('new', 6, 'INFO', 'update_progress', 'FAILED', NULL),
          ('old', 7, 'ERROR', 'flow_progress', NULL, 'late'),
          ('pending', 8, 'INFO', 'create_update', NULL, NULL)
        AS events(id, ts, level, event_type, state, flow)
    """).createOrReplaceTempView(log)
    try:
        old, failed, pending = monitoring.update_history(spark, log)
        assert old["update_state"] == "COMPLETED"
        assert failed["id"] == "new" and failed["update_state"] == "FAILED"
        assert failed["error_events"] == 2 and failed["first_error_flow"] == "silver_trips"
        assert pending["update_state"] is None
        with pytest.raises(PublicationBlocked, match="pending"):
            monitoring.require_completed_update(spark, log)
    finally:
        spark.catalog.dropTempView(log)
