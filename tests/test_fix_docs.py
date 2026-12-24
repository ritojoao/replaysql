"""The documentation, CI and test scripts say and do what the code does."""

import os
import re
import subprocess
import sys
from pathlib import Path

import pytest

from replaysql.capture import classify, comparable_result
from replaysql.cli import _parser

ROOT = Path(__file__).resolve().parents[1]


def read(name):
    return (ROOT / name).read_text(encoding="utf-8")


USAGE = read("docs/usage.md")
LIMITS = read("docs/safety-and-limits.md").split("## Limits")[1]
CI = read(".github/workflows/ci.yml")


def test_ci_runs_the_lowest_allowed_driver_and_prints_it():
    job = CI.split("\n  lowest-driver:\n")[1].split("\n  integration:\n")[0]
    runs = re.findall(r"- run: (.+)", job)
    assert all("--resolution lowest-direct --isolated" in run for run in runs)
    assert "__version__" in runs[0] and runs[-1].endswith("pytest -q")


def test_readme_runs_the_same_checks_as_ci():
    development = read("README.md").split("## Development")[1]
    for run in re.findall(r"- run: (uv run (?:ruff|mypy|pytest).*)", CI):
        assert run in development


def test_classifiers_name_the_python_versions_of_ci():
    matrix = re.search(r"python: \[(.+)\]", CI)[1]
    listed = re.findall(r'"Programming Language :: Python :: (3\.\d+)"', read("pyproject.toml"))
    assert listed == re.findall(r"3\.\d+", matrix)


@pytest.mark.parametrize("option", ["--only-user", "--port", "--label", "--unsigned-ints"])
def test_usage_documents_option(option):
    assert f"`{option}" in USAGE


def test_usage_says_what_check_does_not_take(capsys):
    base = ["check", "x.log", "--host", "h", "--user", "u"]
    for extra in (["-o", "x"], ["--label", "x"], ["--server-clock"]):
        with pytest.raises(SystemExit):
            _parser().parse_args(base + extra)
        assert f"`{extra[0]}`" in USAGE.split("### Check a target first")[1].split("```")[0]


def test_usage_says_that_row_counts_do_not_change_the_exit_code():
    assert "`different_row_counts`" in USAGE
    assert "5 executions that worked on both sides" in USAGE


def test_docs_name_dropped_prepared_executions():
    assert "`mysql-eventslog_stmt_parameters=1`, every prepared statement" in USAGE
    assert "`BIT` or `GEOMETRY`" in LIMITS


def test_limits_name_load_statements():
    for name in ("LOAD DATA", "LOAD XML"):
        assert classify(f"{name} INFILE 'x' INTO TABLE t") == "never"
        assert f"`{name}`" in LIMITS


def test_limits_name_uncompared_results():
    for sql in ("show tables", "select rand()", "select * from t limit 1", "select @x"):
        assert not comparable_result(sql)
    assert "Row contents are compared only for" in LIMITS


def test_limits_say_how_plans_are_read_and_what_ctrl_c_leaves():
    assert "Plans are read after the replay" in LIMITS
    assert "After Ctrl-C" in LIMITS and "`SHOW PROCESSLIST`" in LIMITS


# Works on the main thread and fails in every client thread.
DRIVER = """
import threading


class MySQLConnection:
    def __init__(self, **options):
        if threading.current_thread() is not threading.main_thread():
            raise RuntimeError("client thread died")

    def cursor(self, **options):
        return self

    def execute(self, *args):
        pass

    def fetchall(self):
        return []

    def close(self):
        pass
"""


def test_workload_fails_when_a_client_fails(tmp_path):
    package = tmp_path / "mysql" / "connector"
    package.mkdir(parents=True)
    (tmp_path / "mysql" / "__init__.py").write_text("")
    (package / "__init__.py").write_text("")
    (package / "connection.py").write_text(DRIVER)
    done = subprocess.run(
        [sys.executable, str(ROOT / "scripts" / "workload.py"), "1"],
        env={**os.environ, "PYTHONPATH": str(tmp_path), "PW": "x"},
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert done.returncode != 0
    assert "client thread died" in done.stderr
