"""Check the deployment file and the settings it feeds. The Databricks CLI still has to validate the bundle."""

import argparse
import json
import re
from datetime import date
from pathlib import Path

import pytest

from run_task import TASKS
from sdp.config import add_options, config_from, load_config

yaml = pytest.importorskip("yaml")
ROOT = Path(__file__).resolve().parents[1]
TEXT = (ROOT / "databricks.yml").read_text(encoding="utf-8")
BUNDLE = yaml.safe_load(TEXT)
DEV, PROD = BUNDLE["targets"]["dev"], BUNDLE["targets"]["prod"]
KINDS = ("schemas", "volumes", "pipelines", "jobs")


def resources(target) -> dict[str, dict]:
    """Merge the shared resources with those of one target, by kind."""
    extra = target.get("resources", {})
    return {kind: {**BUNDLE["resources"].get(kind, {}), **extra.get(kind, {})} for kind in KINDS}


def test_dev_is_the_default_and_only_dev_has_the_tests():
    assert DEV["default"] is True and DEV["mode"] == "development"
    assert PROD["mode"] == "production"
    assert set(resources(DEV)["jobs"]) - set(resources(PROD)["jobs"]) == {"scenario_tests"}


@pytest.mark.parametrize("target", [DEV, PROD], ids=["dev", "prod"])
def test_the_mode_of_the_target_decides_how_pipelines_run(target):
    """The CLI warns that this pipeline property is deprecated, and validate --strict refuses warnings."""
    assert [name for name, p in resources(target)["pipelines"].items() if "development" in p] == []


@pytest.mark.parametrize("target", [DEV, PROD], ids=["dev", "prod"])
def test_references_point_to_declared_variables_and_resources(target):
    shared = json.dumps({"resources": BUNDLE["resources"], "target": target})
    assert set(re.findall(r"\$\{var\.(\w+)\}", shared)) <= set(BUNDLE["variables"])
    declared = resources(target)
    for kind, name in re.findall(r"\$\{resources\.(\w+)\.(\w+)\.", shared):
        assert name in declared[kind]


def test_names_and_addresses_come_from_variables():
    defaults = {name: variable["default"] for name, variable in BUNDLE["variables"].items()}
    assert defaults == {"catalog": "workspace", "schema": "nyc_yellow_taxi", "failure_emails": []}
    deployed = json.dumps([BUNDLE["resources"], BUNDLE["targets"]])
    assert "nyc_yellow_taxi" not in deployed and '"workspace"' not in deployed.replace('"workspace": {', "")
    assert not re.search(r"[\w.]+@[\w.]+", TEXT)


def test_jobs_are_paused_and_report_failures_to_the_variable():
    jobs = BUNDLE["resources"]["jobs"]
    assert jobs["sdp_workflow"]["schedule"]["pause_status"] == "PAUSED"
    for name, job in jobs.items():
        assert job["email_notifications"] == {"on_failure": "${var.failure_emails}"}, name


def test_serverless_compute_never_repeats_a_failed_task():
    """With only max_retries: 0, Databricks started a failed test suite a second time."""
    tasks = [task for job in resources(DEV)["jobs"].values() for task in job["tasks"]]
    protected = {task["task_key"] for task in tasks if task.get("disable_auto_optimization") is True}
    # Databricks drops the setting from a pipeline task, and every plan would then show a pending change.
    assert protected == {task["task_key"] for task in tasks if "spark_python_task" in task}


def test_only_the_test_pipeline_drops_tables_that_left_its_definition():
    """Every test has its own tables, and Free Edition allows 100 in a schema. After some runs the tests failed on it.
    The lakehouse is different. A table that somebody renames by mistake must stay."""
    setting = "pipelines.dropInactiveTables"
    for target in (DEV, PROD):
        assert setting not in resources(target)["pipelines"]["sdp_pipeline"]["configuration"]
    assert resources(DEV)["pipelines"]["sdp_test_pipeline"]["configuration"][setting] == "true"


def test_one_job_verifies_refreshes_compares_and_reports_in_this_order():
    """The report must not run on tables that failed the comparison with the files."""
    [(name, job)] = resources(PROD)["jobs"].items()
    assert name == "sdp_workflow"
    first, *others = job["tasks"]
    assert "depends_on" not in first
    previous = first["task_key"]
    for task in others:
        assert task["depends_on"] == [{"task_key": previous}]
        previous = task["task_key"]
    steps = [t["spark_python_task"]["parameters"][0] if "spark_python_task" in t else "pipeline" for t in job["tasks"]]
    assert steps == ["stage", "pipeline", "accept", "report"]


def test_every_task_starts_from_the_entry_point_with_its_schema():
    started = {}
    for job in resources(DEV)["jobs"].values():
        for task in job["tasks"]:
            if script := task.get("spark_python_task"):
                assert (ROOT / script["python_file"]).is_file()
                name, *options = script["parameters"]
                started[name] = options[options.index("--schema") + 1]
    schema = "${var.catalog}.${resources.schemas.%s.name}"
    assert started == {task: schema % ("tests" if task == "test" else "schema_sdp") for task in TASKS}
    for pipeline in resources(DEV)["pipelines"].values():
        [library] = pipeline["libraries"]
        assert (ROOT / library["file"]["path"]).is_file()
        assert pipeline["configuration"]["taxi.schema"] == "${var.catalog}." + pipeline["schema"]


def test_settings_follow_the_schema_of_the_target():
    dev = load_config(ROOT / "config/sdp.json", schema="lab.dev_ana_nyc_yellow_taxi")
    assert dev.gold == "lab.dev_ana_nyc_yellow_taxi.gold_trips"
    assert dev.validation == "lab.dev_ana_nyc_yellow_taxi.batch_validation"
    assert dev.landing == "/Volumes/lab/dev_ana_nyc_yellow_taxi/landing"
    # Without a target, the settings use the defaults of the bundle.
    variables = BUNDLE["variables"]
    default = f"{variables['catalog']['default']}.{variables['schema']['default']}"
    assert load_config(ROOT / "config/sdp.json").gold == f"{default}.gold_trips"


def test_one_run_can_stop_at_a_month_or_use_another_manifest():
    """The job passes empty values by default, and they must change nothing."""
    parser = argparse.ArgumentParser()
    add_options(parser)

    def configured(**options):
        arguments = [item for name, value in options.items() for item in (f"--{name}", value)]
        return config_from(parser.parse_args(["--root", str(ROOT), *arguments]))

    default = configured(until="", manifest="")
    assert default == load_config(ROOT / "config/sdp.json")
    months = default.months()
    assert configured(until="2026-03").months() == months[: months.index("2026-03") + 1]
    assert configured(until="2023-12").end == date(2024, 1, 1)
    assert configured(manifest="/Volumes/x/drill.json").manifest == "/Volumes/x/drill.json"
    with pytest.raises(ValueError, match="2031-01 is after the configured window"):
        configured(until="2031-01")
    with pytest.raises(ValueError, match="only the reviewed manifest"):
        configured(manifest="/Volumes/x/drill.json", target="prod")
    assert configured(target="prod") == default
    parameters = {item["name"]: item["default"] for item in resources(PROD)["jobs"]["sdp_workflow"]["parameters"]}
    assert parameters == {"until": "", "manifest": ""}


def test_full_names_and_paths_are_kept(tmp_path):
    """The end-to-end tests write their own settings with full names."""
    settings = json.loads((ROOT / "config/sdp.json").read_text(encoding="utf-8"))
    settings["tables"]["gold"] = "workspace.tests.t1_gold"
    settings["landing"] = "/Volumes/workspace/tests/files/landing"
    path = tmp_path / "sdp.json"
    path.write_text(json.dumps(settings), encoding="utf-8")
    cfg = load_config(path, schema="other.schema")
    assert (cfg.gold, cfg.landing) == ("workspace.tests.t1_gold", "/Volumes/workspace/tests/files/landing")
    assert cfg.silver == "other.schema.silver_trips"
