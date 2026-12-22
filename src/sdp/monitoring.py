"""Read SDP update health from the published pipeline event log."""

from batch.config import PublicationBlocked


def update_history(spark, event_log: str, *, latest_only: bool = False):
    """Order by update start so late errors cannot make an old run look current.

    Include create_update even before the first state arrives. Count error events
    separately from the final state, since an update may recover from retries.
    """
    order = "DESC LIMIT 1" if latest_only else "ASC"
    return spark.sql(f"""
        WITH events AS (
            SELECT origin.update_id AS id, timestamp, level, origin.flow_name AS flow,
                   event_type,
                   get_json_object(CAST(details AS STRING), '$.update_progress.state') AS state
            FROM {event_log}
            WHERE origin.update_id IS NOT NULL
              AND (event_type IN ('create_update', 'update_progress') OR level = 'ERROR')
        )
        SELECT id,
               min(timestamp) FILTER (WHERE event_type IN ('create_update', 'update_progress')) AS started_at,
               max(timestamp) FILTER (WHERE event_type = 'update_progress') AS ended_at,
               max_by(state, timestamp) FILTER (WHERE event_type = 'update_progress') AS update_state,
               count_if(level = 'ERROR') AS error_events,
               min_by(flow, timestamp) FILTER (WHERE level = 'ERROR' AND flow IS NOT NULL) AS first_error_flow
        FROM events
        GROUP BY id
        HAVING started_at IS NOT NULL
        ORDER BY started_at {order}
    """).collect()


def require_completed_update(spark, event_log: str, *, expected_id: str | None = None) -> str:
    """Reject stale or changing reports. A live view cannot be pinned by update ID."""
    rows = update_history(spark, event_log, latest_only=True)
    if not rows:
        raise PublicationBlocked([f"No SDP update visible in {event_log}"])
    latest = rows[0]
    update_id = latest["id"]
    if latest["update_state"] != "COMPLETED":
        message = (
            f"SDP update {update_id} is {latest['update_state'] or 'pending'}. "
            f"Error events: {latest['error_events']}. First failing flow: "
            f"{latest['first_error_flow'] or 'unknown'}. Inspect {event_log} before rerunning."
        )
        raise PublicationBlocked([message])
    if expected_id is not None and update_id != expected_id:
        raise PublicationBlocked(
            [f"SDP changed during analysis ({expected_id} -> {update_id}). Rerun the report."]
        )
    return update_id
