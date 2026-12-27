"""The action registry: the only way a flow reaches host-project code.

An action is a typed Python function registered by name. It declares its input and output
models, the permission it needs, whether it is safe to repeat, and the error codes it raises.
Registration is explicit: list your action modules in ``RULE_ENGINE_ACTION_MODULES``.
"""

import inspect
from collections.abc import Callable
from dataclasses import dataclass, field
from functools import wraps
from importlib import import_module
from typing import Any

from pydantic import BaseModel

from flow_common import conf


@dataclass(frozen=True)
class ActionContext:
    """What an action may know about its run."""

    run_pk: str
    step_key: str
    branch_key: str
    scope: str
    principal: Any
    idempotency_key: str
    trace_id: str
    seconds_remaining: float
    span_id: str = ""


@dataclass(frozen=True)
class ActionSpec:
    name: str
    input: type[BaseModel]
    output: type[BaseModel]
    permission: str | None
    idempotent: bool
    errors: tuple[str, ...]
    timeout_seconds: float
    func: Callable[[ActionContext, Any], Any] = field(repr=False, compare=False)


_REGISTRY: dict[str, ActionSpec] = {}


class Empty(BaseModel):
    """Input or output model for actions that take or return nothing."""


def action(
    name: str,
    *,
    input: type[BaseModel] = Empty,  # noqa: A002
    output: type[BaseModel] = Empty,
    permission: str | None = None,
    idempotent: bool = False,
    errors: tuple[str, ...] | list[str] = (),
    timeout_seconds: float = 5.0,
):
    def decorator(func: Callable[[ActionContext, Any], Any]):
        if name in _REGISTRY:
            raise ValueError(f"Action already registered: {name}")
        _REGISTRY[name] = ActionSpec(
            name=name,
            input=input,
            output=output,
            permission=permission,
            idempotent=idempotent,
            errors=tuple(errors),
            timeout_seconds=timeout_seconds,
            func=func,
        )
        return func

    return decorator


def register_methods(target: Any, prefix: str, methods: dict[str, dict[str, Any]]) -> None:
    """Register methods of a class or instance as actions named ``<prefix>.<key>``.

    ``methods`` maps a method name to the keyword arguments of ``action`` (``input``,
    ``output``, ``permission``, ``idempotent``, ``errors``, ``timeout_seconds``). A method may
    take ``(ctx, data)`` or just ``(data)``. Only the listed methods are exposed.
    """
    for method_name, options in methods.items():
        method = getattr(target, method_name)
        parameters = len(inspect.signature(method).parameters)
        func = method if parameters >= 2 else _without_context(method)
        action(f"{prefix}.{method_name}", **options)(func)


def _without_context(method: Callable[[Any], Any]) -> Callable[[ActionContext, Any], Any]:
    @wraps(method)  # so that the source of the action is the one of the method
    def func(ctx: ActionContext, data: Any) -> Any:
        return method(data)

    return func


def get_action(name: str) -> ActionSpec | None:
    return _REGISTRY.get(name)


def all_actions() -> dict[str, ActionSpec]:
    return dict(_REGISTRY)


def clear_registry() -> None:
    _REGISTRY.clear()


def load_action_modules() -> None:
    """Import the modules named in settings so their ``@action`` decorators run."""
    for path in conf.get("ACTION_MODULES"):
        import_module(path)
