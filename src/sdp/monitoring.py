"""Decide whether Gold can be reported, and list source files that await a review."""

from sdp.config import PublicationBlocked


def short_name(name: str | None) -> str:
    """Reduce a quoted or qualified flow or table name to its last part."""
    return (name or "").replace("`", "").rsplit(".", 1)[-1]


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
                   get_json_object(CAST(details AS STRING), '$.update_progress.state') AS state,
                   get_json_object(CAST(details AS STRING), '$.flow_progress.status') AS flow_status
            FROM {event_log}
            WHERE origin.update_id IS NOT NULL
              AND (event_type IN ('create_update', 'update_progress', 'flow_progress') OR level = 'ERROR')
        )
        SELECT id,
               min(timestamp) FILTER (WHERE event_type IN ('create_update', 'update_progress')) AS started_at,
               max(timestamp) FILTER (WHERE event_type = 'update_progress') AS ended_at,
               max_by(state, timestamp) FILTER (WHERE event_type = 'update_progress') AS update_state,
               count_if(level = 'ERROR') AS error_events,
               min_by(flow, timestamp) FILTER (WHERE level = 'ERROR' AND flow IS NOT NULL) AS first_error_flow,
               collect_set(flow) FILTER (WHERE flow_status = 'COMPLETED') AS completed_flows
        FROM events
        GROUP BY id
        HAVING started_at IS NOT NULL
        ORDER BY started_at {order}
    """).collect()


def require_completed_update(
    spark, event_log: str, datasets: tuple[str, ...], *, expected_id: str | None = None
):
    """Return the latest update or block. A live view cannot be pinned by update ID.

    A selective refresh or a dry run can follow a failed update without touching Gold, so the
    latest update must also record a completed flow for every dataset the report relies on.
    Event delivery is best effort. A missing event blocks the report."""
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
    completed = {short_name(flow) for flow in latest["completed_flows"]}
    missing = [name for name in map(short_name, datasets) if name not in completed]
    if missing:
        raise PublicationBlocked(
            [
                f"SDP update {update_id} completed without evidence that it refreshed "
                f"{', '.join(missing)}. It may be a dry run or a selective refresh, or its events may "
                f"not have arrived. Inspect {event_log}, then run a full pipeline update."
            ]
        )
    if expected_id is not None and update_id != expected_id:
        raise PublicationBlocked(
            [f"SDP changed during analysis ({expected_id} -> {update_id}). Rerun the report."]
        )
    return latest


def require_approved_versions(spark, validation: str, approved: list[tuple[str, str]]) -> None:
    """Block when Gold was validated for versions other than those the manifest approves now.

    A failed staging task starts no pipeline update. The log then still shows the previous one."""
    rows = spark.table(validation).where("ok").select("source_file", "sha256").collect()
    validated, expected = {(r["source_file"], r["sha256"]) for r in rows}, set(approved)
    reasons = [f"approved but not validated: {name} {sha}" for name, sha in sorted(expected - validated)]
    reasons += [f"validated but not approved: {name} {sha}" for name, sha in sorted(validated - expected)]
    if reasons:
        raise PublicationBlocked([*reasons, "Check the staging task, then rerun the workflow."])


def pending_versions(spark, rejections: str, approved: list[tuple[str, str]], refreshed_at) -> list:
    """Return the last version of each file that staging rejected after the last refresh.

    A rejection stops the workflow before the refresh, so an older one was already resolved.
    A changed source does not block the report, because Gold still holds the approved version.
    Staging creates the table on its first rejection."""
    if not spark.catalog.tableExists(rejections):
        return []
    rows = spark.sql(f"""
        SELECT file_name, max_by(received_sha256, detected_at) AS sha256, max(detected_at) AS detected_at
        FROM {rejections} GROUP BY file_name ORDER BY file_name
    """).collect()
    current = dict(approved)
    return [r for r in rows if r["detected_at"] > refreshed_at and r["sha256"] != current.get(r["file_name"])]
