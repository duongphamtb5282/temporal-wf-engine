"""``scripts/check.sh`` is run in a small copy of the repository, so a broken part stays there."""

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from flow_common.errors import ErrorCategory, FlowErrorCode

from .import_scan import ENGINE_PACKAGES

ROOT = Path(__file__).resolve().parent.parent
PASSED = "All checks passed."


@pytest.fixture
def repo_copy(tmp_path):
    """The engine with one trivial test, which needs no database."""
    copy = tmp_path / "repo"
    ignore = shutil.ignore_patterns("__pycache__")
    for folder in (*ENGINE_PACKAGES, "flow_temporal", "scripts"):
        shutil.copytree(ROOT / folder, copy / folder, ignore=ignore)
    for name in ("pyproject.toml", "docker-compose.yml"):
        shutil.copy(ROOT / name, copy / name)
    (copy / "tests").mkdir()
    for name in (
        "__init__.py",
        "actions.lock",
        "actions.py",
        "fakes.py",
        "hooks.py",
        "settings.py",
        "urls.py",
    ):
        shutil.copy(ROOT / "tests" / name, copy / "tests" / name)
    (copy / "tests" / "test_trivial.py").write_text("def test_trivial():\n    assert True\n")
    return copy


@pytest.fixture
def docker_log(tmp_path):
    return tmp_path / "docker.log"


@pytest.fixture
def run_check(repo_copy, tmp_path, docker_log):
    """Run the script with a ``docker`` that only records its arguments, so no test can start a
    container, and without the caller's database settings.

    ``database`` is "up", "down", "starts" (reachable once docker was called) or "real". The first
    three replace the answer of the connection probe, the only part that is passed to Python on
    standard input. "real" lets the probe connect."""
    folder = tmp_path / "bin"
    folder.mkdir()
    probe = {
        "up": "exit 0",
        "down": "exit 1",
        "starts": f'test -f "{docker_log}"; exit',
        "real": ":",
    }

    def _write(name, body):
        script = folder / name
        script.write_text(f"#!/bin/sh\n{body}\n")
        script.chmod(0o755)
        return str(script)

    _write("docker", f'echo "$@" >> "{docker_log}"')

    def run(database="up", cwd=None, **env):
        python = _write(
            "python", f'if [ "$1" = "-" ]; then {probe[database]}; fi\nexec "{sys.executable}" "$@"'
        )
        inherited = {
            key: value
            for key, value in os.environ.items()
            if not key.startswith("RULE_ENGINE_") and key != "DJANGO_SETTINGS_MODULE"
        }
        return subprocess.run(
            ["bash", str(repo_copy / "scripts" / "check.sh")],
            cwd=cwd or tmp_path,
            env={
                **inherited,
                "PATH": f"{folder}:{os.environ['PATH']}",
                "PYTHON": python,
                **env,
            },
            capture_output=True,
            text=True,
            timeout=60,
        )

    return run


def _break_lint(copy):
    (copy / "flow_core" / "unused.py").write_text("import os\n")


def _break_migrations(copy):
    models = copy / "flow_core" / "models.py"
    models.write_text(
        models.read_text() + "\n\nclass Unmigrated(models.Model):\n    name = models.TextField()\n"
    )


def _break_actions(copy):
    actions = copy / "tests" / "actions.py"
    text = actions.read_text()
    assert text.count("quantity: int") == 1
    actions.write_text(text.replace("quantity: int", "quantity: str"))


def _break_tests(copy):
    (copy / "tests" / "test_trivial.py").write_text("def test_trivial():\n    assert 1 == 2\n")


def _break_lint_and_tests(copy):
    _break_lint(copy)
    _break_tests(copy)


def test_passes_when_every_part_passes(run_check):
    result = run_check()

    assert result.returncode == 0, result.stdout + result.stderr
    assert result.stdout.splitlines()[-1] == PASSED


@pytest.mark.parametrize(
    ("_case", "break_repo", "failed"),
    [
        ("lint", _break_lint, "Failed: lint"),
        ("migrations", _break_migrations, "Failed: migrations"),
        ("actions", _break_actions, "Failed: actions"),
        ("tests", _break_tests, "Failed: tests"),
        ("every_failure_is_reported", _break_lint_and_tests, "Failed: lint tests"),
    ],
)
def test_fails_and_names_the_broken_part(run_check, repo_copy, _case, break_repo, failed):
    break_repo(repo_copy)

    result = run_check()

    assert result.returncode == 1
    assert result.stderr.splitlines()[-1] == failed
    assert PASSED not in result.stdout


def test_does_not_touch_docker_when_the_database_is_reachable(run_check, docker_log):
    result = run_check(database="up")

    assert docker_log.exists() is False
    assert result.returncode == 0, result.stdout + result.stderr
    assert result.stdout.splitlines()[-1] == PASSED


def test_real_probe_finds_the_running_database(run_check, docker_log):
    """This session needs the database too, so its own settings are known to work."""
    settings = {k: v for k, v in os.environ.items() if k.startswith("RULE_ENGINE_TEST_DB_")}

    result = run_check(database="real", **settings)

    assert docker_log.exists() is False
    assert result.returncode == 0, result.stdout + result.stderr


def test_real_probe_reports_why_it_cannot_connect(run_check):
    result = run_check(database="real", RULE_ENGINE_TEST_DB_PORT="1")

    assert result.returncode == 1
    assert "connection failed" in result.stderr
    assert "port 1 failed" in result.stderr
    assert result.stderr.splitlines()[-1] == "Failed: database"


def test_starts_the_database_and_runs_every_part(run_check, docker_log):
    result = run_check(database="starts")

    assert docker_log.read_text() == "compose up -d --wait\n"
    assert result.returncode == 0, result.stdout + result.stderr
    parts = [line for line in result.stdout.splitlines() if line.startswith("== ")]
    assert parts == ["== lint", "== migrations", "== actions", "== tests"]
    assert result.stdout.splitlines()[-1] == PASSED


def test_fails_when_the_database_does_not_start(run_check):
    result = run_check(database="down")

    assert result.returncode == 1
    assert result.stderr.splitlines()[-1] == "Failed: database"
    assert "== " not in result.stdout


@pytest.mark.parametrize(
    ("_case", "env"),
    [
        ("another_host", {"RULE_ENGINE_TEST_DB_HOST": "database.invalid"}),
        ("another_port", {"RULE_ENGINE_TEST_DB_PORT": "5440"}),
    ],
)
def test_does_not_start_the_bundled_database_for_other_settings(run_check, docker_log, _case, env):
    result = run_check(database="down", **env)

    assert docker_log.exists() is False
    assert result.returncode == 1
    assert result.stderr.splitlines()[-1] == "Failed: database"


def test_import_problem_is_not_reported_as_a_database_problem(run_check, repo_copy, docker_log):
    (repo_copy / "tests" / "settings.py").write_text("import package_that_is_missing\n")

    result = run_check(database="down")

    assert result.returncode == 1
    assert "No module named 'package_that_is_missing'" in result.stderr
    assert result.stderr.splitlines()[-1] == "Failed: environment"
    assert docker_log.exists() is False


def test_python_path_may_be_relative_to_the_callers_folder(run_check, tmp_path):
    result = run_check(cwd=tmp_path, PYTHON="bin/python")

    assert result.returncode == 0, result.stdout + result.stderr


@pytest.mark.parametrize(
    ("member", "value", "text"),
    [
        (ErrorCategory.CONFLICT, "CONFLICT", "ErrorCategory.CONFLICT"),
        (FlowErrorCode.NOT_FOUND, "NOT_FOUND", "FlowErrorCode.NOT_FOUND"),
    ],
)
def test_error_enums_print_and_compare_as_before(member, value, text):
    """``enum.StrEnum`` would print the plain value, which would change log lines of hosts."""
    assert str(member) == text
    assert format(member) == text
    assert repr(member) == f"<{text}: '{value}'>"
    assert member == value
    assert member.value == value
    assert json.dumps(member) == f'"{value}"'


def test_enum_rule_is_not_switched_off_for_the_project():
    assert "UP042" not in (ROOT / "pyproject.toml").read_text()
