"""The flow definition: one typed document per version.

Routing lives on each step. Step keys are strings. The graph is checked at publish time
(see ``flow_core.domain.schema.validate``).
"""

from decimal import Decimal
from typing import Annotated, Any, Literal, Union

from pydantic import BaseModel, ConfigDict, Field, StringConstraints, model_validator

from flow_common.errors import ErrorCategory

from ..semantics.paths import PathError, iter_refs, parse_path

StepKey = Annotated[str, StringConstraints(pattern=r"^[a-z][a-z0-9_]{0,63}$")]
VariableName = Annotated[str, StringConstraints(pattern=r"^[A-Za-z][A-Za-z0-9_]{0,63}$")]
UndoReason = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=500)]
OnError = Union[str, dict[str, str], None]  # noqa: UP007


class _Model(BaseModel):
    model_config = ConfigDict(extra="forbid", populate_by_name=True)


# ----------------------------------------------------------------------------- payload


class FieldSpec(_Model):
    name: str = Field(pattern=r"^[a-z][a-z0-9_]*$", max_length=64)
    type: Literal[
        "string", "integer", "decimal", "boolean", "date", "datetime", "enum", "list", "object"
    ]
    required: bool = False
    default: Any = None
    min: Decimal | None = None
    max: Decimal | None = None
    max_length: int | None = Field(default=None, ge=1)
    choices: list[Any] | None = None
    item_type: Literal["string", "integer", "decimal", "boolean"] | None = None
    sensitive: bool = False

    @model_validator(mode="after")
    def _check(self) -> "FieldSpec":
        if self.type == "enum" and not self.choices:
            raise ValueError("enum fields need choices")
        if self.type != "enum" and self.choices:
            raise ValueError("choices are only valid on enum fields")
        if self.required and self.default is not None:
            raise ValueError("a required field cannot have a default")
        return self


class InputSpec(_Model):
    fields: list[FieldSpec] = Field(default_factory=list)

    @model_validator(mode="after")
    def _unique(self) -> "InputSpec":
        names = [field.name for field in self.fields]
        if len(names) != len(set(names)):
            raise ValueError("input field names must be unique")
        return self


# ----------------------------------------------------------------------------- retry


class RetryOn(_Model):
    status: list[int] = Field(default_factory=lambda: [429, 502, 503, 504])
    categories: list[ErrorCategory] = Field(default_factory=lambda: [ErrorCategory.UNAVAILABLE])
    network_errors: bool = True
    timeouts: bool = True
    graphql_codes: list[str] = Field(default_factory=list)


class RetryPolicy(_Model):
    max_attempts: int = Field(default=1, ge=1)
    backoff: Literal["fixed", "exponential"] = "exponential"
    initial_delay_seconds: float = Field(default=1.0, ge=0)
    factor: float = Field(default=2.0, ge=1)
    max_delay_seconds: float = Field(default=60.0, ge=0)
    jitter: Union[Annotated[float, Field(ge=0, le=1)], Literal["full"]] = 0.2  # noqa: UP007
    retry_on: RetryOn = Field(default_factory=RetryOn)
    retry_when: dict[str, Any] | None = None
    respect_retry_after: bool = True
    delay_from: list[str] = Field(default_factory=lambda: ["header:retry-after"])


def _compensation_retry() -> RetryPolicy:
    return RetryPolicy(
        max_attempts=5,
        jitter="full",
        retry_on=RetryOn(categories=[ErrorCategory.UNAVAILABLE, ErrorCategory.INTERNAL]),
    )


def has_default_retry(compensation: Any) -> bool:
    """Whether the author left it to the engine when to repeat this undo. Compared by content,
    because a published definition has all defaults written out."""
    return compensation.retry == _compensation_retry()


# ----------------------------------------------------------------------------- requests


class RequestSpec(_Model):
    connector: str
    auth: str | None = None
    kind: Literal["rest", "graphql"]
    method: Literal["GET", "POST", "PUT", "PATCH", "DELETE"] | None = None
    path: str | None = None
    path_params: dict[str, Any] = Field(default_factory=dict)
    query: dict[str, Any] = Field(default_factory=dict)
    headers: dict[str, str] = Field(default_factory=dict)
    body: Any = None
    document: str | None = None
    operation_name: str | None = None
    variables: dict[str, Any] = Field(default_factory=dict)
    graphql_errors: Literal["fail", "partial", "ignore"] = "fail"
    timeout_seconds: float = Field(default=10.0, gt=0)
    expect_status: list[int] | None = None
    idempotent: bool = False
    retry: RetryPolicy = Field(default_factory=RetryPolicy)
    error_map: dict[str, str] = Field(default_factory=dict)

    @model_validator(mode="after")
    def _kind(self) -> "RequestSpec":
        if self.kind == "rest":
            if self.method is None or not self.path:
                raise ValueError("rest requests need method and path")
            if self.document or self.operation_name or self.variables:
                raise ValueError("document, operation_name and variables are for graphql")
        else:
            if not self.document:
                raise ValueError("graphql requests need a document")
            if self.method not in (None, "POST") or self.body is not None:
                raise ValueError("graphql requests are POST and take no body")
            if self.query or self.path_params:
                raise ValueError("graphql requests take no query or path_params")
            self.method = "POST"
            self.path = self.path or "/graphql/"
        return self


class ActionCompensation(_Model):
    type: Literal["action"] = "action"
    action: str
    with_: dict[str, Any] = Field(default_factory=dict, alias="with")
    retry: RetryPolicy = Field(default_factory=_compensation_retry)


class RequestCompensation(RequestSpec):
    type: Literal["request"] = "request"
    retry: RetryPolicy = Field(default_factory=_compensation_retry)


Compensation = Annotated[
    Union[ActionCompensation, RequestCompensation],  # noqa: UP007
    Field(discriminator="type"),
]


# ----------------------------------------------------------------------------- steps


def _check_combinations(step: Any) -> None:
    if step.detach and (
        step.save or step.on_error is not None or step.compensate or step.no_return
    ):
        raise ValueError("a detached step cannot use save, on_error, compensate or no_return")
    if step.no_return and step.compensate:
        raise ValueError("a no_return step cannot have compensate, because it is never undone")
    _check_undo_reason(step)


def _check_undo_reason(step: Any) -> None:
    if step.undo is None:
        if step.undo_reason is not None:
            raise ValueError('undo_reason is only valid with undo: "none"')
        return
    if step.undo_reason is None:
        raise ValueError('undo_reason is required with undo: "none"')
    if step.no_return or getattr(step, "compensate", None):
        raise ValueError("undo cannot be combined with compensate or no_return")


class ActionStep(_Model):
    type: Literal["action"] = "action"
    action: str
    with_: dict[str, Any] = Field(default_factory=dict, alias="with")
    save: dict[VariableName, str] = Field(default_factory=dict)
    next: StepKey
    on_error: OnError = None
    compensate: Compensation | None = None
    no_return: bool = False
    undo: Literal["none"] | None = None
    undo_reason: UndoReason | None = None
    detach: bool = False

    @model_validator(mode="after")
    def _combinations(self) -> "ActionStep":
        _check_combinations(self)
        return self


class Confirm(_Model):
    """Asks the service whether an uncertain request took effect. The answer has the same shape
    as the one of the request, so ``save`` works on it."""

    method: Literal["GET"] = "GET"
    path: str = Field(min_length=1)
    path_params: dict[str, Any] = Field(default_factory=dict)
    query: dict[str, Any] = Field(default_factory=dict)
    headers: dict[str, str] = Field(default_factory=dict)
    timeout_seconds: float = Field(default=10.0, gt=0)


class RequestStep(RequestSpec):
    type: Literal["request"] = "request"
    save: dict[VariableName, str] = Field(default_factory=dict)
    next: StepKey
    on_error: OnError = None
    confirm: Confirm | None = None
    compensate: Compensation | None = None
    no_return: bool = False
    undo: Literal["none"] | None = None
    undo_reason: UndoReason | None = None
    detach: bool = False

    @model_validator(mode="after")
    def _combinations(self) -> "RequestStep":
        _check_combinations(self)
        return self

    def confirm_request(self) -> RequestSpec | None:
        """The question. A result that ``retry_when`` calls unfinished is no answer to it."""
        if self.confirm is None:
            return None
        return RequestSpec(
            connector=self.connector,
            auth=self.auth,
            kind="rest",
            retry=RetryPolicy(retry_when=self.retry.retry_when),
            **self.confirm.model_dump(),
        )

    def uses_own_result(self, part: BaseModel | None) -> bool:
        """Whether ``part`` of this step refers to a value that the step itself saves."""
        if part is None or not self.save:
            return False
        for ref in iter_refs(part.model_dump(by_alias=True)):
            try:
                tokens = parse_path(ref)
            except PathError:
                continue  # validation reports it
            if tokens[:1] == ["vars"] and (len(tokens) == 1 or tokens[1] in self.save):
                return True
        return False


class Case(_Model):
    when: dict[str, Any]
    goto: StepKey


class PublishStep(_Model):
    """Fire and forget to a message broker. The message is written to the outbox in the same
    transaction as the step, then delivered later by the relay (at least once)."""

    type: Literal["publish"] = "publish"
    topic: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
    key: str | None = None
    payload: dict[str, Any] = Field(default_factory=dict)
    headers: dict[str, str] = Field(default_factory=dict)
    next: StepKey
    on_error: OnError = None
    no_return: bool = False
    undo: Literal["none"] | None = None
    undo_reason: UndoReason | None = None

    @model_validator(mode="after")
    def _undo_reason(self) -> "PublishStep":
        _check_undo_reason(self)
        return self


class DecisionStep(_Model):
    type: Literal["decision"] = "decision"
    cases: list[Case] = Field(min_length=1)
    default: StepKey


class ComputeStep(_Model):
    type: Literal["compute"] = "compute"
    set: dict[VariableName, str] = Field(min_length=1)
    next: StepKey
    on_error: OnError = None


class DelayStep(_Model):
    type: Literal["delay"] = "delay"
    seconds: int = Field(ge=0)
    next: StepKey


class AwaitSignalStep(_Model):
    type: Literal["await_signal"] = "await_signal"
    signal: str = Field(pattern=r"^[a-z][a-z0-9_.-]{0,63}$")
    payload: InputSpec = Field(default_factory=InputSpec)
    send_permission: str | None = None
    timeout_seconds: int | None = Field(default=None, ge=1)
    on_timeout: StepKey | None = None
    save: dict[VariableName, str] = Field(default_factory=dict)
    next: StepKey


class BranchRef(_Model):
    start: StepKey


class Join(_Model):
    policy: Literal["all", "any", "quorum", "all_settled"] = "all"
    min_success: int | None = Field(default=None, ge=1)
    timeout_seconds: int | None = Field(default=None, ge=1)

    @model_validator(mode="after")
    def _quorum(self) -> "Join":
        if (self.policy == "quorum") != (self.min_success is not None):
            raise ValueError("min_success is required for quorum and only valid for quorum")
        return self


class ParallelStep(_Model):
    type: Literal["parallel"] = "parallel"
    branches: dict[VariableName, BranchRef]
    join: Join = Field(default_factory=Join)
    next: StepKey
    on_error: OnError = None


class ForEachStep(_Model):
    type: Literal["for_each"] = "for_each"
    items: str
    item_var: VariableName
    max_items: int = Field(ge=1)
    concurrency: int = Field(ge=1)
    body: BranchRef
    join: Join = Field(default_factory=Join)
    next: StepKey
    on_error: OnError = None


class BranchEndStep(_Model):
    type: Literal["branch_end"] = "branch_end"


class EndStep(_Model):
    type: Literal["end"] = "end"
    outcome: str = Field(pattern=r"^[a-z][a-z0-9_]{0,63}$")
    error_code: str | None = None


Step = Annotated[
    Union[  # noqa: UP007
        ActionStep,
        RequestStep,
        PublishStep,
        DecisionStep,
        ComputeStep,
        DelayStep,
        AwaitSignalStep,
        ParallelStep,
        ForEachStep,
        BranchEndStep,
        EndStep,
    ],
    Field(discriminator="type"),
]


class Limits(_Model):
    max_steps: int = Field(default=100, ge=1)
    deadline_seconds: int = Field(default=3600, ge=1)


class FlowDefinition(_Model):
    input: InputSpec = Field(default_factory=InputSpec)
    output: dict[str, str] = Field(default_factory=dict)
    limits: Limits = Field(default_factory=Limits)
    correlation: str | None = None
    # What happens to a start while another run has the same correlation. See engine/concurrency.py.
    concurrency: Literal["allow", "refuse", "queue", "latest"] = "allow"
    start: StepKey
    steps: dict[StepKey, Step]


def parse_definition(data: dict[str, Any]) -> FlowDefinition:
    return FlowDefinition.model_validate(data)


def required_actions(definition: FlowDefinition) -> set[str]:
    """The names of all actions a run of this definition may call, also to undo a step."""
    calls = [
        call
        for step in definition.steps.values()
        for call in (step, getattr(step, "compensate", None))
    ]
    return {call.action for call in calls if isinstance(call, (ActionStep, ActionCompensation))}


def routing_targets(on_error: OnError) -> list[str]:
    if on_error is None:
        return []
    return [on_error] if isinstance(on_error, str) else list(on_error.values())


def step_edges(step: Any) -> list[tuple[str, str]]:
    """Return ``(kind, target)`` edges. Kind ``branch`` marks the start of a fan-out chain."""
    edges: list[tuple[str, str]] = []
    if isinstance(
        step, (ActionStep, RequestStep, PublishStep, ComputeStep, DelayStep, AwaitSignalStep)
    ):
        edges.append(("next", step.next))
    elif isinstance(step, DecisionStep):
        edges.extend(("next", case.goto) for case in step.cases)
        edges.append(("next", step.default))
    elif isinstance(step, ParallelStep):
        edges.extend(("branch", ref.start) for ref in step.branches.values())
        edges.append(("next", step.next))
    elif isinstance(step, ForEachStep):
        edges.append(("branch", step.body.start))
        edges.append(("next", step.next))
    on_error = getattr(step, "on_error", None)
    edges.extend(("next", target) for target in routing_targets(on_error))
    if isinstance(step, AwaitSignalStep) and step.on_timeout:
        edges.append(("next", step.on_timeout))
    return edges
