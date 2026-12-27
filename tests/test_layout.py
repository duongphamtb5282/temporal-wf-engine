"""The import rules of the packages, as the README states them under Layout."""

from pathlib import Path

from .import_scan import ENGINE_PACKAGES, engine_modules, imports_of, modules_in

ROOT = Path(__file__).parent.parent
ALL_PACKAGES = (*ENGINE_PACKAGES, "flow_temporal")
# What may still use the Postgres runner until TMP-12 removes it.
USES_THE_RUNNER = {
    "flow_core.execution.runtime",
    "flow_core.execution.service",
    "flow_core.management.commands.rule_engine_process_due",
}


def _top(name):
    return name.split(".")[0]


def test_common_imports_no_other_package():
    assert [
        (module, name)
        for module in modules_in("flow_common", ROOT)
        for name in imports_of(module, ROOT)
        if _top(name) in ALL_PACKAGES and _top(name) != "flow_common"
    ] == []


def test_only_the_named_modules_use_the_runner():
    users = {
        module
        for module in engine_modules(ROOT)
        if _top(module) != "flow_legacy"
        and any(_top(name) == "flow_legacy" for name in imports_of(module, ROOT))
    }

    assert users == USES_THE_RUNNER


def test_no_package_of_the_runner_is_used_by_temporal():
    assert [
        (module, name)
        for module in modules_in("flow_temporal", ROOT)
        for name in imports_of(module, ROOT)
        if _top(name) == "flow_legacy"
    ] == []
