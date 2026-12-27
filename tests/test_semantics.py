"""What a step means, without Django, a database or a clock (AD-3)."""

import importlib
from decimal import Decimal
from pathlib import Path

import pytest

from rule_engine.errors import ErrorCategory, Failure
from rule_engine.models import RunStatus
from rule_engine.semantics import steps
from rule_engine.semantics.conditions import count_checks, evaluate_condition

from .fakes import FakeSender, json_response
from .import_scan import impure_uses, modules_in

ROOT = Path(__file__).parent.parent
FORBIDDEN = ("rule_engine.conf", "rule_engine.clock")
ALLOWED = ("ast", "collections", "dataclasses", "datetime", "decimal", "enum", "pydantic")
ALLOWED += ("email.utils.parsedate_to_datetime", "re", "typing")


# ------------------------------------------------------------------------------- compute


def test_compute_is_exact_and_sees_earlier_results():
    run_vars = {"rate": "0.1"}

    values = steps.compute(
        {"tax": "price * rate", "total": "price + tax"}, {"price": "0.3"}, run_vars
    )

    assert values == {"rate": "0.1", "tax": "0.03", "total": "0.33"}
    assert run_vars == {"rate": "0.1"}


def test_compute_prefers_a_variable_over_an_input_of_the_same_name():
    assert steps.compute({"out": "x"}, {"x": 1}, {"x": 2}) == {"x": 2, "out": 2}


def test_compute_reports_a_formula_that_cannot_be_evaluated():
    with pytest.raises(steps.StepFailed) as error:
        steps.compute({"x": "1 / zero"}, {"zero": 0}, {})

    assert error.value.failure == Failure("EXPRESSION_ERROR", ErrorCategory.INTERNAL)


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (Decimal("2.00"), 2),
        (Decimal("2.50"), "2.50"),
        ({"a": [Decimal("1")], "b": (Decimal("0.5"),)}, {"a": [1], "b": ["0.5"]}),
        ("text", "text"),
        (None, None),
    ],
)
def test_json_value_keeps_decimals_exact(value, expected):
    result = steps.json_value(value)

    assert result == expected
    assert type(result) is type(expected)


# ------------------------------------------------------------------------------ decision


CASES = [
    ({"ref": "$.input.n", "op": "gt", "value": 10}, "big"),
    ({"ref": "$.input.n", "op": "gt", "value": 5}, "medium"),
]


@pytest.mark.parametrize(("n", "target"), [(11, "big"), (6, "medium"), (5, "small")])
def test_choose_takes_the_first_matching_case_or_the_default(n, target):
    assert steps.choose(CASES, "small", {"input": {"n": n}, "vars": {}}).target == target


def test_choose_reports_a_missing_value():
    with pytest.raises(steps.DecisionFailed) as error:
        steps.choose(CASES, "small", {"input": {}, "vars": {}})

    assert error.value.failure == Failure("CONDITION_ERROR", ErrorCategory.INTERNAL)
    assert error.value.checks == "!-"


YES, NO = ({"ref": "$.input.n", "op": op, "value": 1} for op in ("eq", "ne"))
MISSING = {"ref": "$.input.absent", "op": "eq", "value": 1}


@pytest.mark.parametrize(
    ("_case", "condition", "holds", "checks"),
    [
        ("one", YES, True, "1"),
        ("all_stops_at_the_first_false", {"all": [YES, NO, MISSING]}, False, "10-"),
        ("any_stops_at_the_first_true", {"any": [NO, YES, MISSING]}, True, "01-"),
        ("not_keeps_the_result_of_the_check", {"not": YES}, False, "1"),
        ("skipped_group", {"any": [YES, {"all": [NO, {"not": MISSING}]}, YES]}, True, "1---"),
        ("nested", {"all": [{"any": [NO, NO, YES]}, {"not": NO}, YES]}, True, "00101"),
    ],
)
def test_condition_tells_what_each_check_gave(_case, condition, holds, checks):
    seen = []

    assert evaluate_condition(condition, {"input": {"n": 1}, "vars": {}}, seen) is holds
    assert "".join(seen) == checks
    assert count_checks(condition) == len(checks)


# -------------------------------------------------------------------------- error routing


@pytest.mark.parametrize(
    ("_case", "on_error", "target"),
    [
        ("no_routes", None, None),
        ("one_route_for_everything", "a", "a"),
        ("code_wins", {"*": "c", "NOT_FOUND": "b", "HTTP_404": "a"}, "a"),
        ("category_before_the_rest", {"*": "c", "NOT_FOUND": "b"}, "b"),
        ("the_rest", {"*": "c", "HTTP_500": "b"}, "c"),
        ("nothing_matches", {"HTTP_500": "b"}, None),
    ],
)
def test_error_route(_case, on_error, target):
    assert steps.error_route(on_error, Failure("HTTP_404", ErrorCategory.NOT_FOUND)) == target


# ---------------------------------------------------------------------------------- save


def test_save_adds_variables_and_leaves_the_old_ones_alone():
    run_vars = {"kept": 1, "replaced": 1}

    saved = steps.save({"replaced": "$.response.body.id"}, {"body": {"id": 2}}, run_vars)

    assert saved == {"kept": 1, "replaced": 2}
    assert run_vars == {"kept": 1, "replaced": 1}


def test_save_reports_a_missing_path():
    with pytest.raises(steps.StepFailed) as error:
        steps.save({"id": "$.response.body.id"}, {"body": {}}, {})

    assert error.value.failure == Failure("SAVE_PATH_MISSING", ErrorCategory.INTERNAL)


# ---------------------------------------------------------------------------- the runner


def test_runner_uses_each_function_once_per_step(connector, make_flow, start, settle, monkeypatch):
    used = []

    def record(name):
        original = getattr(steps, name)

        def recorder(*args, **kwargs):
            used.append(name)
            return original(*args, **kwargs)

        monkeypatch.setattr(steps, name, recorder)

    for name in ("compute", "choose", "save", "error_route"):
        record(name)
    call = {"type": "request", "connector": "shop", "kind": "rest", "method": "GET"}
    flow = make_flow(
        {
            "start": "sum",
            "steps": {
                "sum": {"type": "compute", "set": {"n": "1 + 1"}, "next": "pick"},
                "pick": {
                    "type": "decision",
                    "cases": [{"when": {"var": "n", "op": "eq", "value": 2}, "goto": "load"}],
                    "default": "done",
                },
                "load": {
                    **call,
                    "path": "/api/a",
                    "save": {"a": "$.response.body.a"},
                    "next": "fail",
                },
                "fail": {**call, "path": "/api/b", "on_error": "done", "next": "done"},
                "done": {"type": "end", "outcome": "ok"},
            },
        }
    )
    FakeSender.push(json_response(200, {"a": 1}))
    FakeSender.push(json_response(404, {}))

    run = start(flow)
    settle()
    run.refresh_from_db()

    assert run.status == RunStatus.SUCCEEDED
    assert used == ["compute", "choose", "save", "error_route"]


# --------------------------------------------------------------------------------- purity


def test_semantics_reaches_nothing_impure():
    modules = modules_in("rule_engine.semantics", ROOT)

    assert set(modules) >= {
        "rule_engine.semantics",
        "rule_engine.semantics.conditions",
        "rule_engine.semantics.expressions",
        "rule_engine.semantics.joins",
        "rule_engine.semantics.paths",
        "rule_engine.semantics.retry",
        "rule_engine.semantics.steps",
    }
    assert (
        impure_uses(
            modules, allowed=ALLOWED, forbidden=FORBIDDEN, follow=("rule_engine",), roots=[ROOT]
        )
        == []
    )


@pytest.mark.parametrize(
    ("_case", "helper", "reached"),
    [
        ("module", "from rule_engine import clock", "rule_engine.clock"),
        ("inside_a_function", "def f():\n    import random", "random"),
        ("submodule", "from django.utils import timezone", "django.utils.timezone"),
        ("reads_the_time", "import datetime\nx = datetime.datetime.now()", "now()"),
        (
            "import_by_name",
            "from importlib import import_module as load",
            "importlib.import_module",
        ),
        ("run_from_text", "exec('import random')", "exec()"),
        ("already_loaded", "import sys\nsys.modules['django']", "sys"),
        ("third_party", "import requests", "requests"),
        ("module_inside_an_allowed_one", "from dataclasses import sys", "dataclasses.sys"),
        ("attribute_of_an_allowed_one", "import dataclasses\ndataclasses.sys.modules", "sys()"),
        ("other_name_of_a_partly_allowed_one", "from email.utils import time")
        + ("email.utils.time",),
        ("whole_of_a_partly_allowed_one", "import email.utils", "email.utils"),
        ("builtins", "__builtins__['__import__']('random')", "__builtins__()"),
        ("import_attribute", "x.__import__('random')", "__import__()"),
        ("file", "open('/etc/hosts')", "open()"),
        ("getattr", "import datetime\ngetattr(datetime.datetime, 'now')()", "now()"),
    ],
)
def test_scan_reports_the_chain_through_a_helper(tmp_path, _case, helper, reached):
    package = tmp_path / "sample"
    package.mkdir()
    (package / "__init__.py").touch()
    (package / "helper.py").write_text(helper)
    (package / "pure.py").write_text("from .helper import anything")

    found = impure_uses(
        ["sample.pure"],
        allowed=ALLOWED,
        forbidden=FORBIDDEN,
        follow=("sample", "rule_engine"),
        roots=[tmp_path, ROOT],
    )

    assert f"sample.pure -> sample.helper -> {reached}" in found


# ------------------------------------------------------------------------- old import paths

EXPORTED_IN_0_1_0 = {
    "conditions": ["OPERATORS", "ConditionError", "validate_condition", "evaluate_condition"]
    + ["values_equal", "compare"],
    "expressions": ["MAX_LENGTH", "MAX_NODES", "FUNCTIONS", "ExpressionError", "to_decimal"]
    + ["parse", "validate_expression", "evaluate_expression"],
    "paths": ["ROOTS", "MissingType", "MISSING", "PathError", "ReferenceMissing", "is_ref"]
    + ["parse_path", "validate_ref", "resolve_path", "resolve_structure", "iter_refs"],
}


@pytest.mark.parametrize(
    ("module", "name"), [(m, name) for m, names in EXPORTED_IN_0_1_0.items() for name in names]
)
def test_old_import_path_gives_the_same_object(module, name):
    old = importlib.import_module(f"rule_engine.{module}")
    new = importlib.import_module(f"rule_engine.semantics.{module}")

    assert getattr(old, name) is getattr(new, name)
