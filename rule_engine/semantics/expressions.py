"""A restricted arithmetic and comparison evaluator. Nothing is executed as Python code.

Expressions are parsed with ``ast`` and walked against an allowlist. Math uses ``Decimal``.
Allowed: numbers, strings, booleans, names, ``+ - * / %``, comparisons, ``and`` / ``or`` /
``not`` and the calls ``min``, ``max``, ``abs`` and ``round``. Rejected: attribute access,
subscripts, lambdas, comprehensions, ``**``, every other call.
"""

import ast
import decimal
from decimal import ROUND_HALF_UP, Decimal
from typing import Any

MAX_LENGTH = 500
MAX_NODES = 100
FUNCTIONS = frozenset({"min", "max", "abs", "round"})

_ALLOWED_NODES = (
    ast.Expression,
    ast.BinOp,
    ast.UnaryOp,
    ast.BoolOp,
    ast.Compare,
    ast.Constant,
    ast.Name,
    ast.Call,
    ast.Load,
    ast.Add,
    ast.Sub,
    ast.Mult,
    ast.Div,
    ast.Mod,
    ast.USub,
    ast.UAdd,
    ast.Not,
    ast.And,
    ast.Or,
    ast.Eq,
    ast.NotEq,
    ast.Lt,
    ast.LtE,
    ast.Gt,
    ast.GtE,
)


class ExpressionError(ValueError):
    """An expression is invalid or failed to evaluate."""


def to_decimal(value: Any) -> Decimal | None:
    """Return ``value`` as a Decimal, or ``None`` when it is not numeric. Booleans are not numbers."""
    if isinstance(value, bool):
        return None
    if isinstance(value, Decimal):
        return value
    if isinstance(value, int):
        return Decimal(value)
    if isinstance(value, float):
        return Decimal(str(value)) if value == value and abs(value) != float("inf") else None
    if isinstance(value, str):
        try:
            number = Decimal(value.strip())
        except decimal.InvalidOperation:
            return None
        return number if number.is_finite() else None
    return None


def _require_number(value: Any) -> Decimal:
    number = to_decimal(value)
    if number is None:
        raise ExpressionError(f"Value is not a number: {value!r}")
    return number


def parse(expression: str) -> ast.Expression:
    if not isinstance(expression, str) or not expression.strip():
        raise ExpressionError("Expression must be a non-empty string.")
    if len(expression) > MAX_LENGTH:
        raise ExpressionError(f"Expression is longer than {MAX_LENGTH} characters.")
    try:
        tree = ast.parse(expression, mode="eval")
    except SyntaxError as error:
        raise ExpressionError(f"Invalid expression syntax: {error.msg}") from error
    count = 0
    for node in ast.walk(tree):
        count += 1
        if count > MAX_NODES:
            raise ExpressionError("Expression is too complex.")
        if not isinstance(node, _ALLOWED_NODES):
            raise ExpressionError(f"Expression uses unsupported syntax: {type(node).__name__}")
        if isinstance(node, ast.Call):
            if (
                not isinstance(node.func, ast.Name)
                or node.func.id not in FUNCTIONS
                or node.keywords
            ):
                raise ExpressionError("Only min, max, abs and round may be called.")
        if isinstance(node, ast.Name) and "__" in node.id:
            raise ExpressionError(f"Name is not allowed: {node.id}")
        if isinstance(node, ast.Constant) and not isinstance(node.value, (int, float, str, bool)):
            raise ExpressionError("Unsupported constant.")
    return tree


def validate_expression(expression: str) -> set[str]:
    """Raise ``ExpressionError`` if invalid. Return the names the expression reads."""
    tree = parse(expression)
    return {node.id for node in ast.walk(tree) if isinstance(node, ast.Name)} - FUNCTIONS


def evaluate_expression(expression: str, names: dict[str, Any]) -> Any:
    tree = parse(expression)
    try:
        return _Evaluator(names).visit(tree.body)
    except decimal.DecimalException as error:
        raise ExpressionError(f"Arithmetic error: {error.__class__.__name__}") from error


class _Evaluator:
    def __init__(self, names: dict[str, Any]):
        self.names = names

    def visit(self, node: ast.AST) -> Any:
        method = getattr(self, f"visit_{type(node).__name__}", None)
        if method is None:
            raise ExpressionError(f"Unsupported syntax: {type(node).__name__}")
        return method(node)

    def visit_Constant(self, node: ast.Constant) -> Any:
        value = node.value
        if isinstance(value, bool) or isinstance(value, str):
            return value
        number = to_decimal(value)
        if number is None:
            raise ExpressionError("Constant is not finite.")
        return number

    def visit_Name(self, node: ast.Name) -> Any:
        if node.id not in self.names:
            raise ExpressionError(f"Unknown name: {node.id}")
        value = self.names[node.id]
        if isinstance(value, bool):
            return value
        if isinstance(value, str):
            number = to_decimal(value)
            return number if number is not None else value
        number = to_decimal(value)
        if number is None:
            raise ExpressionError(f"Name is not a scalar value: {node.id}")
        return number

    def visit_UnaryOp(self, node: ast.UnaryOp) -> Any:
        operand = self.visit(node.operand)
        if isinstance(node.op, ast.Not):
            return not operand
        number = _require_number(operand)
        return -number if isinstance(node.op, ast.USub) else number

    def visit_BinOp(self, node: ast.BinOp) -> Decimal:
        left = _require_number(self.visit(node.left))
        right = _require_number(self.visit(node.right))
        if isinstance(node.op, ast.Add):
            return left + right
        if isinstance(node.op, ast.Sub):
            return left - right
        if isinstance(node.op, ast.Mult):
            return left * right
        if right == 0:
            raise ExpressionError("Division by zero.")
        return left / right if isinstance(node.op, ast.Div) else left % right

    def visit_BoolOp(self, node: ast.BoolOp) -> bool:
        if isinstance(node.op, ast.And):
            return all(bool(self.visit(value)) for value in node.values)
        return any(bool(self.visit(value)) for value in node.values)

    def visit_Compare(self, node: ast.Compare) -> bool:
        left = self.visit(node.left)
        for operator, comparator in zip(node.ops, node.comparators, strict=True):
            right = self.visit(comparator)
            if not _compare(operator, left, right):
                return False
            left = right
        return True

    def visit_Call(self, node: ast.Call) -> Decimal:
        name = node.func.id  # type: ignore[attr-defined]
        arguments = [self.visit(argument) for argument in node.args]
        if name == "round":
            if len(arguments) not in (1, 2):
                raise ExpressionError("round takes one or two arguments.")
            number = _require_number(arguments[0])
            digits = int(_require_number(arguments[1])) if len(arguments) == 2 else 0
            if not 0 <= digits <= 12:
                raise ExpressionError("round digits must be between 0 and 12.")
            return number.quantize(Decimal(1).scaleb(-digits), rounding=ROUND_HALF_UP)
        if not arguments:
            raise ExpressionError(f"{name} needs at least one argument.")
        numbers = [_require_number(argument) for argument in arguments]
        if name == "abs":
            if len(numbers) != 1:
                raise ExpressionError("abs takes one argument.")
            return abs(numbers[0])
        return min(numbers) if name == "min" else max(numbers)


def _compare(operator: ast.cmpop, left: Any, right: Any) -> bool:
    left_number = to_decimal(left) if not isinstance(left, bool) else None
    right_number = to_decimal(right) if not isinstance(right, bool) else None
    if left_number is not None and right_number is not None:
        left, right = left_number, right_number
    if isinstance(operator, ast.Eq):
        return left == right
    if isinstance(operator, ast.NotEq):
        return left != right
    if type(left) is not type(right) or isinstance(left, bool):
        raise ExpressionError("Cannot order values of different types.")
    if isinstance(operator, ast.Lt):
        return left < right
    if isinstance(operator, ast.LtE):
        return left <= right
    if isinstance(operator, ast.Gt):
        return left > right
    return left >= right
