-- Inspect the latest visible refresh, including pending or failed updates.
-- Run after checking the staging task. A failed download creates no pipeline update.
-- Replace {event_log} with the full table name, such as workspace.nyc_yellow_taxi.pipeline_events.
WITH latest AS (
    SELECT origin.update_id AS id,
           min(timestamp) AS started_at
    FROM {event_log}
    WHERE event_type IN ('create_update', 'update_progress')
      AND origin.update_id IS NOT NULL
    GROUP BY origin.update_id
    ORDER BY started_at DESC
    LIMIT 1
)
SELECT e.timestamp AS event_time,
       e.origin.update_id AS update_id,
       e.origin.flow_name AS flow,
       e.level,
       e.event_type,
       get_json_object(CAST(e.details AS STRING), '$.update_progress.state') AS update_state,
       get_json_object(CAST(e.details AS STRING), '$.flow_progress.status') AS flow_state,
       try_cast(get_json_object(CAST(e.details AS STRING),
                 '$.flow_progress.metrics.num_output_rows') AS BIGINT) AS output_rows,
       -- NO_OP, APPEND_ONLY, GENERIC_AGGREGATE and ROW_BASED read less than a COMPLETE_RECOMPUTE.
       CASE WHEN e.event_type = 'planning_information'
            THEN regexp_extract(e.message, 'executed as ([A-Z_]+)', 1) END AS refresh_technique,
       CASE WHEN e.level = 'ERROR' THEN e.message END AS error_message
FROM {event_log} AS e
JOIN latest ON e.origin.update_id = latest.id
WHERE e.event_type IN ('create_update', 'update_progress', 'flow_progress', 'planning_information')
   OR e.level = 'ERROR'
ORDER BY event_time, flow;
