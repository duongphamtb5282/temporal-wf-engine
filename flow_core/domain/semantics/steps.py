"""Steps that need nothing but their own definition and the run's data."""

from collections.abc import Iterable, Mapping
from decimal import Decimal
from typing import Any, NamedTuple

from flow_common.errors import ErrorCategory, Failure

from .conditions import SKIPPED, ConditionError, count_checks, evaluate_condition
from .expressions import ExpressionError, evaluate_expression
from .paths import ReferenceMissing, resolve_structure


class StepFailed(Exception):
    """The step cannot be evaluated. ``failure`` is what the flow's error routes see."""

    def __init__(self, failure: Failure):
        super().__init__(failure.code)
        self.failure = failure


class Decision(NamedTuple):
    """Where a decision goes and why, without the values that were compared."""

    target: str
    # The number of the case that held, from 0. None is the default.
    case: int | None
    # One character for each check of all cases, in their order. See ``evaluate_condition``.
    checks: str


class DecisionFailed(StepFailed):
    def __init__(self, failure: Failure, checks: str):
        super().__init__(failure)
        self.checks = checks


def json_value(value: Any) -> Any:
    """Whole decimals become integers and other decimals text, so no digit is lost in JSON."""
    if isinstance(value, Decimal):
        return int(value) if value == value.to_integral_value() else str(value)
    if isinstance(value, dict):
        return {key: json_value(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [json_value(item) for item in value]
    return value


def compute(
    formulas: Mapping[str, str], run_input: Mapping[str, Any], run_vars: Mapping[str, Any]
) -> dict[str, Any]:
    """The variables after the formulas ran in order. Each formula sees the earlier results."""
    values = dict(run_vars)
    try:
        for name, formula in formulas.items():
            values[name] = json_value(evaluate_expression(formula, {**run_input, **values}))
    except ExpressionError as exc:
        raise StepFailed(Failure("EXPRESSION_ERROR", ErrorCategory.INTERNAL)) from exc
    return values


def choose(
    cases: Iterable[tuple[dict[str, Any], str]], default: str, context: dict[str, Any]
) -> Decision:
    """The target of the first ``(condition, target)`` that holds, else ``default``."""
    cases = list(cases)
    total = sum(count_checks(condition) for condition, _ in cases)
    seen: list[str] = []
    try:
        for number, (condition, target) in enumerate(cases):
            if evaluate_condition(condition, context, seen):
                return Decision(target, number, _all_checks(seen, total))
    except (ConditionError, ReferenceMissing) as exc:
        failure = Failure("CONDITION_ERROR", ErrorCategory.INTERNAL)
        raise DecisionFailed(failure, _all_checks(seen, total)) from exc
    return Decision(default, None, _all_checks(seen, total))


def _all_checks(seen: list[str], total: int) -> str:
    return "".join(seen).ljust(total, SKIPPED)


def error_route(on_error: str | Mapping[str, str] | None, failure: Failure) -> str | None:
    """Where a failed step goes: by code, then by category, then ``*``. ``None`` ends the run."""
    if on_error is None or isinstance(on_error, str):
        return on_error
    return on_error.get(failure.code) or on_error.get(failure.category.value) or on_error.get("*")


def save(refs: Mapping[str, str], response: Any, run_vars: Mapping[str, Any]) -> dict[str, Any]:
    """The variables with the parts of ``response`` that ``refs`` points at."""
    try:
        saved = {name: resolve_structure(ref, {"response": response}) for name, ref in refs.items()}
    except ReferenceMissing as exc:
        raise StepFailed(Failure("SAVE_PATH_MISSING", ErrorCategory.INTERNAL)) from exc
    return {**run_vars, **saved}
