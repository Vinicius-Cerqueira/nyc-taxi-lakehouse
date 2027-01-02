"""Fingerprint the deployed files that decide what the jobs publish, at the beginning of each task.

Sort relative paths by UTF-8 bytes. Hash each file and then the concatenation of the
SHA-256 lines, using forward slashes and two spaces before the path. See docs/operations.md
for the local command. This identifies code, not the contents of a table.

A study or a test changes nothing that is published, so neither changes this value. The tests have one of their own.
tests/test_identity.py follows the imports of every task, and names a file that is missing here."""

from __future__ import annotations

import hashlib
import os

DIRECTORIES = ("config", "src", "validation")
# The bundle and the report. Everything else in analysis/ is a study, which no job runs.
FILES = (
    "databricks.yml",
    "analysis/__init__.py",
    "analysis/answers.sql",
    "analysis/report.py",
    "analysis/run_analysis.py",
)
EXTENSIONS = (".csv", ".json", ".py", ".sql")


def source_files(root: str, directories: tuple[str, ...] = DIRECTORIES, files: tuple[str, ...] = FILES) -> list[str]:
    paths = [name for name in files if os.path.isfile(os.path.join(root, name))]
    for directory in directories:
        for folder, _, names in os.walk(os.path.join(root, directory)):
            paths += [
                os.path.relpath(os.path.join(folder, n), root).replace(os.sep, "/")
                for n in names
                if n.endswith(EXTENSIONS)
            ]
    return sorted(paths, key=lambda c: c.encode("utf-8"))


def code_identity(root: str, directories: tuple[str, ...] = DIRECTORIES, files: tuple[str, ...] = FILES) -> dict:
    rows = []
    for path in source_files(root, directories, files):
        with open(os.path.join(root, path), "rb") as fh:
            rows.append(f"{hashlib.sha256(fh.read()).hexdigest()}  {path}\n")
    return {"sha256": hashlib.sha256("".join(rows).encode("utf-8")).hexdigest(), "files": len(rows)}


def print_code_identity(root: str) -> dict:
    return _print("code", code_identity(root))


def print_test_identity(root: str) -> dict:
    return _print("test", code_identity(root, directories=("tests",), files=()))


def _print(what: str, identity: dict) -> dict:
    print(f"{what} identity: sha256={identity['sha256']} files={identity['files']}", flush=True)
    return identity
