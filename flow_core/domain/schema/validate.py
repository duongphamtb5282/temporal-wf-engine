"""Publish-time validation. Everything a run could trip over is checked here, once."""

from collections.abc import Callable
from typing import Any

from pydantic import ValidationError

from flow_common import conf
from flow_common.errors import ErrorCategory
from flow_integrations.http import auth as auth_module
from flow_integrations.registry import ActionSpec, all_actions

from ...models import FlowConnector
from ..semantics import effects, versions
from ..semantics.conditions import validate_condition
from ..semantics.expressions import ExpressionError, validate_expression
from ..semantics.paths import ROOTS, PathError, iter_refs, parse_path, validate_ref
from .definition import (
    ActionStep,
    AwaitSignalStep,
    BranchEndStep,
    ComputeStep,
    DecisionStep,
    DelayStep,
    EndStep,
    FlowDefinition,
    ForEachStep,
    ParallelStep,
    PublishStep,
    RequestSpec,
    RequestStep,
    RetryPolicy,
    parse_definition,
    step_edges,
)

_CATEGORY_NAMES = {category.value for category in ErrorCategory}


def needs_async(definition: FlowDefinition) -> bool:
    """True if the run may wait for another one, or any step waits, calls out, or fans out. Such
    flows cannot run inline."""
    return definition.concurrency in ("queue", "latest") or any(
        isinstance(step, (RequestStep, DelayStep, AwaitSignalStep, ParallelStep, ForEachStep))
        or getattr(step, "detach", False)
        for step in definition.steps.values()
    )


def _reachable(definition: FlowDefinition, start: str, *, follow_branches: bool) -> set[str]:
    seen: set[str] = set()
    stack = [start]
    while stack:
        key = stack.pop()
        if key in seen or key not in definition.steps:
            continue
        seen.add(key)
        for kind, target in step_edges(definition.steps[key]):
            if kind == "next" or follow_branches:
                stack.append(target)
    return seen


def _has_cycle(definition: FlowDefinition) -> bool:
    state: dict[str, int] = {}

    def visit(key: str) -> bool:
        state[key] = 1
        for _, target in step_edges(definition.steps[key]):
            if target not in definition.steps:
                continue
            if state.get(target) == 1 or (target not in state and visit(target)):
                return True
        state[key] = 2
        return False

    return any(key not in state and visit(key) for key in definition.steps)


def _var_names(definition: FlowDefinition) -> set[str]:
    names: set[str] = set()
    for key, step in definition.steps.items():
        if isinstance(step, (ActionStep, RequestStep, AwaitSignalStep)):
            names.update(step.save)
        elif isinstance(step, ComputeStep):
            names.update(step.set)
        elif isinstance(step, ParallelStep):
            names.add(key)
        elif isinstance(step, ForEachStep):
            names.add(key)
            names.add(step.item_var)
    return names


class _Checker:
    def __init__(
        self,
        definition: FlowDefinition,
        scope: str,
        connector_lookup: Callable[[str, str], FlowConnector | None],
        registry: dict[str, ActionSpec],
        semantics_version: int,
    ):
        self.definition = definition
        self.scope = scope
        self.connector_lookup = connector_lookup
        self.registry = registry
        self.safe_undo = semantics_version >= versions.SAFE_UNDO
        self.errors: list[str] = []
        self.inputs = {field.name for field in definition.input.fields}
        self.variables = _var_names(definition)
        self.main = _reachable(definition, definition.start, follow_branches=False)

    def error(self, where: str, message: str) -> None:
        self.errors.append(f"{where}: {message}")

    def check_refs(self, where: str, value: Any, *, allow_response: bool = False) -> None:
        roots = ROOTS if allow_response else ROOTS - {"response"}
        for ref in iter_refs(value):
            try:
                validate_ref(ref, allowed_roots=roots)
            except PathError as exc:
                self.error(where, str(exc))
                continue
            tokens = parse_path(ref)
            if len(tokens) < 2 or not isinstance(tokens[1], str):
                continue
            if tokens[0] == "input" and tokens[1] not in self.inputs:
                self.error(where, f"unknown input field in {ref}")
            if tokens[0] == "vars" and tokens[1] not in self.variables:
                self.error(where, f"unknown variable in {ref}")

    def check_retry(self, where: str, retry: RetryPolicy) -> None:
        if retry.max_attempts > conf.get("MAX_ATTEMPTS"):
            self.error(where, f"retry.max_attempts exceeds {conf.get('MAX_ATTEMPTS')}")
        if retry.retry_when is not None:
            self.errors.extend(
                f"{where}.retry.retry_when: {message}"
                for message in validate_condition(retry.retry_when, "condition")
            )
            self.check_refs(f"{where}.retry.retry_when", retry.retry_when, allow_response=True)

    def check_request(self, where: str, spec: RequestSpec) -> None:
        self.check_retry(where, spec.retry)
        self.check_call(where, spec)

    def check_call(self, where: str, spec: RequestSpec) -> None:
        """What is sent, and where to."""
        connector = self.connector_lookup(self.scope, spec.connector)
        for part in (spec.path_params, spec.query, spec.headers, spec.body, spec.variables):
            self.check_refs(where, part)
        if connector is None:
            self.error(where, f"connector not found: {spec.connector}")
            return
        if spec.method not in connector.allowed_methods:
            self.error(where, f"method {spec.method} is not allowed on {spec.connector}")
        prefix = (spec.path or "").split("{", 1)[0]
        if not any(prefix.startswith(allowed) for allowed in connector.allowed_path_prefixes):
            self.error(where, f"path is outside the allowed prefixes of {spec.connector}")
        profile_name = spec.auth or ("default" if "default" in connector.auth_profiles else None)
        profile = None
        if profile_name is not None and profile_name not in connector.auth_profiles:
            self.error(where, f"auth profile not found: {profile_name}")
        elif profile_name is not None:
            raw = connector.auth_profiles[profile_name]
            try:
                profile = auth_module.parse_profile(raw)
            except ValueError as exc:
                self.error(where, f"auth profile is invalid: {exc}")
        if connector.require_auth and (
            profile is None or isinstance(profile, auth_module.NoneProfile)
        ):
            self.error(where, f'connector "{spec.connector}" requires an auth profile')
        reserved = auth_module.FORBIDDEN_STEP_HEADERS | {connector.idempotency_header.lower()}
        if profile is not None:
            reserved |= auth_module.profile_header_names(profile)
        for header in spec.headers:
            if header.lower() in reserved:
                self.error(where, f"header {header} is set by the connector and cannot be used")

    def check_confirm(self, where: str, step: RequestStep) -> None:
        asked = step.confirm_request()
        if asked is None:
            if self.safe_undo and step.uses_own_result(step.compensate):
                self.error(
                    where,
                    "needs confirm, because compensate uses a value that the step itself saves",
                )
            return
        where = f"{where}.confirm"
        if not effects.changes_something(step.method or "POST"):
            self.error(where, "is only for a request that can change something")
        self.check_call(where, asked)
        if step.uses_own_result(asked):
            self.error(where, "cannot use a value that the step itself saves")

    def check_join_timeout(self, where: str, join: Any) -> None:
        if join.timeout_seconds is not None and join.timeout_seconds > conf.get("MAX_WAIT_SECONDS"):
            self.error(where, "join timeout exceeds the maximum wait")

    def check_action(self, where: str, name: str, values: dict[str, Any]) -> ActionSpec | None:
        spec = self.registry.get(name)
        if spec is None:
            self.error(where, f"action not registered: {name}")
            return None
        self.check_refs(where, values)
        fields = spec.input.model_fields
        for key in values:
            if key not in fields:
                self.error(where, f"unknown argument {key} for action {name}")
        for key, field in fields.items():
            if field.is_required() and key not in values:
                self.error(where, f"missing required argument {key} for action {name}")
        return spec

    def check_on_error(self, where: str, step: Any, spec: ActionSpec | None) -> None:
        on_error = getattr(step, "on_error", None)
        if not isinstance(on_error, dict):
            return
        allowed = _CATEGORY_NAMES | {"*"}
        if spec is not None:
            allowed |= set(spec.errors)
        for key in on_error:
            if spec is not None and key not in allowed:
                self.error(where, f"on_error key {key} is not a declared code or category")

    def check_step(self, key: str, step: Any) -> None:
        where = f"steps.{key}"
        definition = self.definition
        for _, target in step_edges(step):
            if target not in definition.steps:
                self.error(where, f"unknown step: {target}")
        spec = None
        if isinstance(step, ActionStep):
            spec = self.check_action(where, step.action, step.with_)
            for ref in step.save.values():
                self.check_refs(where, ref, allow_response=True)
            if step.compensate is not None:
                if step.compensate.type == "action":
                    self.check_action(
                        f"{where}.compensate", step.compensate.action, step.compensate.with_
                    )
                else:
                    self.check_request(f"{where}.compensate", step.compensate)
        elif isinstance(step, RequestStep):
            self.check_request(where, step)
            self.check_refs(where, list(step.save.values()), allow_response=True)
            self.check_confirm(where, step)
            if step.compensate is not None:
                if step.compensate.type == "action":
                    self.check_action(
                        f"{where}.compensate", step.compensate.action, step.compensate.with_
                    )
                else:
                    self.check_request(f"{where}.compensate", step.compensate)
        elif isinstance(step, DecisionStep):
            for index, case in enumerate(step.cases):
                self.errors.extend(
                    f"{where}.cases[{index}]: {message}"
                    for message in validate_condition(case.when, "when")
                )
                self.check_refs(where, case.when)
        elif isinstance(step, ComputeStep):
            names = self.inputs | self.variables
            for variable, expression in step.set.items():
                try:
                    used = validate_expression(expression)
                except ExpressionError as exc:
                    self.error(where, f"{variable}: {exc}")
                    continue
                for name in used - names:
                    self.error(where, f"{variable}: unknown name {name}")
        elif isinstance(step, PublishStep):
            if step.topic not in conf.get("PUBLISH_TOPICS"):
                self.error(where, f"topic {step.topic} is not allowed")
            self.check_refs(where, [step.key, step.payload, step.headers])
        elif isinstance(step, DelayStep):
            if step.seconds > conf.get("MAX_WAIT_SECONDS"):
                self.error(where, "delay exceeds the maximum wait")
        elif isinstance(step, AwaitSignalStep):
            timeout = step.timeout_seconds
            if timeout is not None and timeout > conf.get("MAX_WAIT_SECONDS"):
                self.error(where, "timeout exceeds the maximum wait")
            if step.on_timeout is not None and timeout is None:
                self.error(where, "on_timeout needs timeout_seconds")
        elif isinstance(step, ParallelStep):
            self.check_join_timeout(where, step.join)
            if not 2 <= len(step.branches) <= conf.get("MAX_BRANCHES"):
                self.error(where, f"branches must number between 2 and {conf.get('MAX_BRANCHES')}")
        elif isinstance(step, ForEachStep):
            self.check_refs(where, step.items)
            self.check_join_timeout(where, step.join)
            if step.max_items > conf.get("MAX_ITEMS"):
                self.error(where, f"max_items exceeds {conf.get('MAX_ITEMS')}")
            if step.concurrency > conf.get("MAX_CONCURRENCY"):
                self.error(where, f"concurrency exceeds {conf.get('MAX_CONCURRENCY')}")
        self.check_on_error(where, step, spec)
        self.check_undo_is_declared(key, step)

    def check_undo_is_declared(self, key: str, step: Any) -> None:
        if not effects.has_effect(step) or not self.safe_undo:
            return
        if not (getattr(step, "compensate", None) or step.no_return or step.undo):
            choices = ['"undo": "none" with an undo_reason']
            if not getattr(step, "detach", False):
                if key in self.main:
                    choices.insert(0, "no_return")
                if not isinstance(step, PublishStep):
                    choices.insert(0, "compensate")
            self.error(f"steps.{key}", f"must declare how it is undone: {' or '.join(choices)}")

    def check_concurrency(self) -> None:
        setting = self.definition.concurrency
        if setting == "allow":
            return
        if not (self.definition.correlation or "").startswith("$.input."):
            self.error(
                "concurrency",
                f"{setting} needs a correlation that is an input field, such as $.input.order_id",
            )

    def check_no_return(self, main: set[str]) -> None:
        """Nothing can be undone after a final step, so what comes later must be repeatable."""
        steps = self.definition.steps
        for key, step in steps.items():
            if not getattr(step, "no_return", False):
                continue
            where = f"steps.{key}"
            if key not in main:
                self.error(
                    where, "no_return is only for a step on the main path, not inside a branch"
                )
                continue
            if isinstance(step, RequestStep):
                if not effects.changes_something(step.method or "POST"):
                    self.error(where, "no_return is only for a request that can change something")
                elif step.confirm is None:
                    self.error(where, "needs confirm, because it is marked no_return")
            later = _reachable(self.definition, key, follow_branches=True) - {key}
            for other in sorted(later):
                request = steps[other]
                if not isinstance(request, RequestStep):
                    continue
                if not effects.repeatable(request.method or "POST", request.idempotent):
                    self.error(
                        f"steps.{other}",
                        "must be safe to repeat (idempotent, PUT or DELETE), "
                        f"because it comes after {key}, which is marked no_return",
                    )


def read_definition(raw: Any) -> tuple[FlowDefinition, list[str]] | tuple[None, list[str]]:
    """Read a stored definition, or say why it is none. Whether it can run is not checked."""
    try:
        return parse_definition(raw), []
    except ValidationError as exc:
        return None, [
            f"{'.'.join(str(part) for part in error['loc'])}: {error['msg']}"
            for error in exc.errors()
        ]


def check_definition(
    raw: Any, *, scope: str, semantics_version: int | None = None
) -> tuple[FlowDefinition, list[str]] | tuple[None, list[str]]:
    """Read a stored definition and find everything that is wrong with it."""
    definition, errors = read_definition(raw)
    if definition is None:
        return None, errors
    return definition, validate_definition(
        definition, scope=scope, semantics_version=semantics_version
    )


def validate_definition(
    definition: FlowDefinition,
    *,
    scope: str,
    connector_lookup: Callable[[str, str], FlowConnector | None] | None = None,
    registry: dict[str, ActionSpec] | None = None,
    semantics_version: int | None = None,
) -> list[str]:
    """Return a list of problems. An empty list means the definition can be published.

    ``semantics_version`` is the number of a version that was published before, so that rules
    which are newer do not apply to it."""
    if connector_lookup is None:
        connector_lookup = lambda scope_, name: FlowConnector.objects.filter(  # noqa: E731
            scope=scope_, name=name, enabled=True
        ).first()
    checker = _Checker(
        definition,
        scope,
        connector_lookup,
        registry if registry is not None else all_actions(),
        versions.LATEST if semantics_version is None else semantics_version,
    )
    steps = definition.steps
    if definition.start not in steps:
        return [f"start: unknown step {definition.start}"]
    max_steps = min(definition.limits.max_steps, conf.get("MAX_STEPS"))
    if len(steps) > max_steps:
        checker.error("steps", f"a flow has at most {max_steps} steps")
    if definition.limits.deadline_seconds > conf.get("MAX_DEADLINE_SECONDS"):
        checker.error("limits", "deadline_seconds exceeds the maximum")
    for key, step in steps.items():
        checker.check_step(key, step)
    checker.check_refs("output", list(definition.output.values()))
    if definition.correlation:
        checker.check_refs("correlation", definition.correlation)
    checker.check_concurrency()
    if checker.errors:
        return checker.errors

    if _has_cycle(definition):
        return ["steps: the graph has a cycle"]
    main = checker.main
    everything = _reachable(definition, definition.start, follow_branches=True)
    for key in sorted(set(steps) - everything):
        checker.error(f"steps.{key}", "is unreachable")
    if not any(isinstance(steps[key], EndStep) for key in main):
        checker.error("steps", "no end step is reachable from start")
    for key in main:
        if isinstance(steps[key], BranchEndStep):
            checker.error(f"steps.{key}", "branch_end cannot be used outside a branch")

    checker.check_no_return(main)
    claimed: set[str] = set()
    for key, step in steps.items():
        if key not in main:
            continue
        starts = []
        if isinstance(step, ParallelStep):
            starts = [ref.start for ref in step.branches.values()]
        elif isinstance(step, ForEachStep):
            starts = [step.body.start]
        for start in starts:
            region = _reachable(definition, start, follow_branches=False)
            if region & main or region & claimed:
                checker.error(f"steps.{key}", "branches must not share steps with the main flow")
            claimed |= region
            for member in region:
                inner = steps[member]
                if isinstance(inner, EndStep):
                    checker.error(f"steps.{member}", "use branch_end inside a branch")
                if isinstance(inner, (ParallelStep, ForEachStep, AwaitSignalStep)):
                    checker.error(f"steps.{member}", "is not supported inside a branch")
            if not any(isinstance(steps[member], BranchEndStep) for member in region):
                checker.error(f"steps.{key}", f"branch from {start} never reaches branch_end")
    return checker.errors
