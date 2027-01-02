"""Load the tables, run the three updates with the Databricks CLI and print what each one did.

Deploy the bundle first. The CLI uses its default profile, or the one in DATABRICKS_CONFIG_PROFILE. The SQL
runs on the first warehouse of the list, or on the one in DATABRICKS_WAREHOUSE_ID."""

import json
import os
import re
import subprocess
import time
from pathlib import Path

FOLDER = Path(__file__).resolve().parent
ENDED = {"COMPLETED", "FAILED", "CANCELED"}

FIRST_FILES = """
CREATE OR REPLACE TABLE files (file STRING, expected_rows BIGINT) TBLPROPERTIES ('delta.enableRowTracking' = 'true');
CREATE OR REPLACE TABLE loaded (file STRING, line BIGINT) TBLPROPERTIES ('delta.enableRowTracking' = 'true');
CREATE OR REPLACE TABLE copied (file STRING, line BIGINT) TBLPROPERTIES ('delta.enableRowTracking' = 'true');
INSERT INTO files VALUES ('january', 3), ('february', 2);
INSERT INTO loaded SELECT file, explode(sequence(1L, expected_rows)) FROM files;
INSERT INTO copied SELECT * FROM loaded
"""
# `copied` is filled from `loaded`, so it never has a file that `loaded` does not have.
ONE_MORE_FILE = """
INSERT INTO files VALUES ('march', 4);
INSERT INTO loaded SELECT file, explode(sequence(1L, expected_rows)) FROM files WHERE file = 'march';
INSERT INTO copied SELECT * FROM loaded WHERE file = 'march'
"""


def cli(*command, body=None):
    """Return the JSON answer of one command, or stop with its error."""
    options = ["--json", json.dumps(body)] if body else []
    command = ["databricks", *command, *options, "--output", "json"]
    answer = subprocess.run(command, cwd=FOLDER, capture_output=True, encoding="utf-8")
    if answer.returncode:
        raise SystemExit(answer.stderr)
    return json.loads(answer.stdout)


def run_sql(statements, schema, warehouse):
    """Run the statements in order. Return the rows of the last one, with the names of its columns first."""
    place = {"warehouse_id": warehouse, "catalog": schema["catalog_name"], "schema": schema["name"]}
    for statement in statements.split(";"):
        answer = cli("api", "post", "/api/2.0/sql/statements", body={"statement": statement, **place})
        while answer["status"]["state"] in ("PENDING", "RUNNING"):
            time.sleep(2)
            answer = cli("api", "get", f"/api/2.0/sql/statements/{answer['statement_id']}")
        if answer["status"]["state"] != "SUCCEEDED":
            raise SystemExit(json.dumps(answer["status"]))
    names = [column["name"] for column in answer["manifest"]["schema"].get("columns", [])]
    return [names, *answer["result"].get("data_array", [])]


def update(pipeline, **options):
    """Run one update and return its events. The last one can arrive after the update has ended."""
    started = cli("pipelines", "start-update", pipeline, body=options or {"full_refresh": False})["update_id"]
    events = []
    while not any(details(event, "update_progress").get("state") in ENDED for event in events):
        time.sleep(5)
        latest = cli("api", "get", f"/api/2.0/pipelines/{pipeline}/events?max_results=250")["events"]
        events = [event for event in reversed(latest) if event["origin"].get("update_id") == started]
    return events


def details(event, kind):
    return event["details"].get(kind, {}) if event["event_type"] == kind else {}


def describe(events):
    """Say how the update ended and on which runtime, how each view was refreshed and how many records failed."""
    views, state, runtime = {}, None, {}
    for event in events:
        view = views.setdefault(event["origin"].get("flow_name", "").split(".")[-1], {})
        state = details(event, "update_progress").get("state", state)
        runtime = details(event, "runtime_details").get("runtime_version", runtime)
        if details(event, "planning_information"):
            view["technique"] = re.search(r"executed as (\w+)", event["message"])[1]
        flow = details(event, "flow_progress")
        view["status"] = flow.get("status", view.get("status"))
        for check in flow.get("data_quality", {}).get("expectations", []):
            view["failed"] = max(view.get("failed", 0), check["failed_records"])
    yield f"update {state}, {events[0]['timestamp'][:19]}Z, channel {runtime.get('channel')}, {runtime.get('image_key')}"
    for name, view in sorted(views.items()):
        if "technique" in view:
            yield f"  {name:<28}{view['status']:<11}{view['technique']:<20}failed records: {view.get('failed', 'no check')}"
    errors = [error["message"] for event in events for error in event.get("error", {}).get("exceptions", [])]
    yield from (f"  {message}" for message in dict.fromkeys(errors))


def main():
    resources = cli("bundle", "summary")["resources"]
    schema, pipeline = resources["schemas"]["own_schema"], resources["pipelines"]["false_expectation"].get("id")
    if not pipeline:
        raise SystemExit("Deploy the bundle first: databricks bundle deploy")
    warehouse = os.environ.get("DATABRICKS_WAREHOUSE_ID") or cli("warehouses", "list")[0]["id"]
    query = re.search('WITH_JOINS = """(.+?)"""', (FOLDER / "pipeline.py").read_text(encoding="utf-8"), re.DOTALL)[1]

    print("1. First load: january with 3 rows and february with 2", flush=True)
    run_sql(FIRST_FILES, schema, warehouse)
    print(*describe(update(pipeline)), sep="\n")

    print("\n2. One more file: march with 4 rows. Before the update, the query of verdict_with_joins in batch:", flush=True)
    run_sql(ONE_MORE_FILE, schema, warehouse)
    for row in run_sql(f"{query} ORDER BY file", schema, warehouse):
        print("  " + "".join(f"{value:<15}" for value in row).rstrip())
    print(*describe(update(pipeline)), sep="\n")

    print("\n3. Full refresh of verdict_with_joins. The tables did not change", flush=True)
    print(*describe(update(pipeline, full_refresh_selection=["verdict_with_joins"])), sep="\n")


if __name__ == "__main__":
    main()
