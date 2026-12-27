"""Temporal is reached only through ``rule_engine_temporal``, and connected to only in its
``client.py`` (AD-39)."""

import subprocess
import sys
import tomllib
from fnmatch import fnmatch
from pathlib import Path

import pytest

from .import_scan import imports_of, modules_in, names_used

ROOT = Path(__file__).parent.parent
PACKAGE = "rule_engine_temporal"
# The modules that are written against the SDK. All others use the runtime port. Think twice
# before you add one.
MAY_IMPORT_THE_SDK = {
    f"{PACKAGE}.{name}" for name in ("activities", "client", "codec", "worker", "workflow")
}
# Each opens a connection, or starts a server of its own.
WAYS_TO_CONNECT = ("temporalio.service.ServiceClient", "temporalio.bridge", "temporalio.testing")
WAYS_TO_CONNECT += ("temporalio.envconfig",)


def is_part_of(name, *packages):
    return any(name == package or name.startswith(f"{package}.") for package in packages)


def wrong_uses(module, root=ROOT):
    """What a module does that only another one may do."""
    imports = imports_of(module, root)
    found = []
    if module not in MAY_IMPORT_THE_SDK:
        found += [name for name in imports if is_part_of(name, "temporalio")]
    if module != f"{PACKAGE}.client":
        found += [name for name in imports if is_part_of(name, *WAYS_TO_CONNECT)]
        found += [name for name in ("connect", "ServiceClient") if name in names_used(module, root)]
    return found


def test_only_the_client_connects():
    modules = modules_in(PACKAGE, ROOT)

    assert f"{PACKAGE}.client" in modules
    assert {module: wrong_uses(module) for module in modules if wrong_uses(module)} == {}


@pytest.mark.parametrize(
    ("module", "code", "found"),
    [
        ("sweeper", "import temporalio.client", ["temporalio.client"]),
        ("sweeper", "def f():\n    from temporalio import client", ["temporalio.client"]),
        ("worker", "from temporalio.client import Client\nClient.connect('x')", ["connect"]),
        ("worker", "getattr(object, 'connect')", ["connect"]),
        (
            "worker",
            "from temporalio.service import ServiceClient",
            ["temporalio.service.ServiceClient"],
        ),
        ("worker", "import temporalio.service as s\ns.ServiceClient", ["ServiceClient"]),
        ("worker", "from temporalio.worker import Worker", []),
        ("client", "from temporalio.client import Client\nClient.connect('x')", []),
    ],
)
def test_the_check_finds_a_wrong_use(tmp_path, module, code, found):
    (tmp_path / PACKAGE).mkdir()
    (tmp_path / PACKAGE / f"{module}.py").write_text(code)

    assert wrong_uses(f"{PACKAGE}.{module}", tmp_path) == found


def test_the_engine_does_not_know_the_package():
    assert [
        (module, name)
        for module in modules_in("rule_engine", ROOT)
        for name in imports_of(module, ROOT)
        if is_part_of(name, PACKAGE)
    ] == []


def test_the_package_is_in_the_wheel():
    project = tomllib.loads((ROOT / "pyproject.toml").read_text())
    [pattern] = project["tool"]["setuptools"]["packages"]["find"]["include"]

    folders = {file.parent for file in (ROOT / PACKAGE).rglob("*.py")}
    assert all((folder / "__init__.py").exists() for folder in folders)
    assert fnmatch(PACKAGE, pattern)


def test_the_core_tests_load_without_temporal():
    """As on a host that uses only Postgres. The pure ones run too, which needs no database."""
    code = "import sys; sys.modules['temporalio'] = None; import pytest; sys.exit(pytest.main({}))"

    def run(*arguments):
        return subprocess.run(
            [sys.executable, "-c", code.format([*arguments, "-p", "no:cacheprovider"])],
            capture_output=True,
            text=True,
            cwd=ROOT,
            timeout=120,
        )

    collected = run("--collect-only", "tests")
    pure = run("tests/test_pure.py")

    assert collected.returncode == 0, collected.stdout[-3000:]
    assert "tests/test_publish.py" in collected.stdout
    assert "test_temporal_" not in collected.stdout
    assert pure.returncode == 0, pure.stdout[-3000:]
