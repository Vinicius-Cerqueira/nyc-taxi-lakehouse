"""Test exit codes, JSON persistence and input matching without Spark."""

from __future__ import annotations

import ast
import json
import os
import subprocess
import sys
from pathlib import Path

import acceptance
import pytest
from acceptance import idempotency_pair, sdp_inputs

ROOT = Path(__file__).resolve().parents[1]
MEAN = "average of the five monthly totals (US$, 2 decimal places)"

# Supply a correct count and a candidate monthly average.
SCRIPT = (
    """
import sys
from decimal import Decimal
from acceptance import AcceptanceReport
c = AcceptanceReport()
c.check("rows in the period (published Gold)", 16186282, 16186282)
c.check(%r, Decimal("90120269.65"), Decimal(sys.argv[2]))
c.finish(sys.argv[1])
print("after finish")
"""
    % MEAN
)


@pytest.mark.parametrize(
    "actual, exit_code, mismatches",
    [
        ("90120269.65", 0, []),
        ("90120269.66", 1, [MEAN]),  # One cent above the expected value
    ],
    ids=["all_match", "one_cent"],
)
def test_acceptance_writes_json_before_failing(tmp_path, actual, exit_code, mismatches):
    output = tmp_path / "checks" / "acceptance.json"
    paths = [os.path.dirname(acceptance.__file__), os.environ.get("PYTHONPATH", "")]
    test_env = dict(os.environ, PYTHONIOENCODING="utf-8", PYTHONPATH=os.pathsep.join(c for c in paths if c))
    process = subprocess.run(
        [sys.executable, "-B", "-c", SCRIPT, str(output), actual],
        env=test_env,
        check=False,
        capture_output=True,
        encoding="utf-8",
        timeout=300,
    )

    assert process.returncode == exit_code, process.stderr
    result = json.loads(output.read_text(encoding="utf-8"))  # Saved on success and failure
    assert [c["match"] for c in result["criteria"]] == [True, exit_code == 0]
    assert result["mismatches"] == mismatches
    assert ("after finish" in process.stdout) == (exit_code == 0)
    assert ("mismatched criteria" in process.stderr) == (exit_code != 0)


def test_acceptance_script_ends_with_finish():
    """The shared entry point must let the report object write JSON and set the exit status."""
    tree = ast.parse((ROOT / "validation" / "check_acceptance.py").read_text(encoding="utf-8"))
    latest = tree.body[-1]
    assert isinstance(latest, ast.Expr) and isinstance(latest.value, ast.Call)
    assert ast.unparse(latest.value) == "acceptance.finish(args.output)"
    calls = {ast.unparse(n.func) for n in ast.walk(tree) if isinstance(n, ast.Call)}
    assert "json.dump" not in calls and "open" not in calls


# Selecting runs for idempotency checks

A, B = "bronze_2023_01_aaaaaaaaaaaa_1", "bronze_2023_01_bbbbbbbbbbbb_2"


def _update(id_, *bronze):
    return {"id": id_, "flows": {**{f: "COMPLETED" for f in bronze}, "silver_trips": "COMPLETED"}}


@pytest.mark.parametrize(
    "sequence, pair",
    [
        ([(1, A), (2, A, B), (3, A, B)], (2, 3)),  # A correction followed by a replay
        ([(1, A), (2, A)], (1, 2)),
        ([(1, A), (2, A), (3, A)], (1, 3)),
        ([(1, A), (2, A, B)], None),  # Only one update with new inputs
        (
            [(1, A), (2, A, B), (3, A), (4, A)],
            (3, 4),
        ),  # Use the last consecutive runs, not the first matching input.
        ([(1, A)], None),
        ([], None),
        ([(1,), (2,)], None),  # No flow list means there is no evidence of identical inputs.
    ],
    ids=["a_b_b", "a_a", "a_a_a", "a_b", "a_b_a_a", "one", "none", "no_flows"],
)
def test_sdp_idempotency_pair(sequence, pair):
    updates = [_update(i, *flows) for i, *flows in sequence]
    selected = idempotency_pair(updates, sdp_inputs)
    assert (None if selected is None else tuple(u["id"] for u in selected)) == pair
