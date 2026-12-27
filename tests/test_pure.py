from decimal import Decimal

import pytest

from flow_core.domain.semantics.conditions import (
    ConditionError,
    evaluate_condition,
    validate_condition,
)
from flow_core.domain.semantics.expressions import (
    ExpressionError,
    evaluate_expression,
    validate_expression,
)
from flow_core.domain.semantics.paths import ReferenceMissing, resolve_structure


def test_expression_uses_decimal_math():
    result = evaluate_expression("price * quantity", {"price": "0.1", "quantity": 3})

    assert result == Decimal("0.3")


@pytest.mark.parametrize(
    ("_case", "expression"),
    [
        ("attribute", "a.b"),
        ("call", "open('x')"),
        ("power", "2 ** 3"),
        ("dunder", "__import__"),
    ],
)
def test_expression_rejects_unsafe_syntax(_case, expression):
    with pytest.raises(ExpressionError):
        validate_expression(expression)


def test_condition_group_evaluates():
    condition = {
        "all": [
            {"var": "total", "op": "gt", "value": 10},
            {"not": {"var": "status", "op": "eq", "value": "blocked"}},
        ]
    }
    context = {"vars": {"total": 25, "status": "ok"}}

    assert validate_condition(condition) == []
    assert evaluate_condition(condition, context) is True


def test_condition_missing_value_is_an_error():
    with pytest.raises(ConditionError):
        evaluate_condition({"var": "absent", "op": "eq", "value": 1}, {"vars": {}})


def test_unknown_operator_fails_validation():
    errors = validate_condition({"var": "a", "op": "regex", "value": "x"})

    assert len(errors) == 1


def test_reference_keeps_type_and_raises_when_missing():
    context = {"input": {"qty": 3}, "vars": {}}

    assert resolve_structure({"n": "$.input.qty"}, context) == {"n": 3}
    with pytest.raises(ReferenceMissing):
        resolve_structure("$.vars.nothing", context)
