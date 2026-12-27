"""Asks the service whether an uncertain request took effect (AD-33)."""

from dataclasses import dataclass
from typing import Any

from flow_common.errors import Failure
from flow_integrations.http.request_step import RequestResult, execute_request

from ..domain.schema.definition import RequestStep
from ..domain.semantics import steps
from ..models import FlowRun

# "There is no such thing." Any other failure says nothing about the request.
ABSENT = frozenset({404, 410})


@dataclass(frozen=True)
class Answer:
    result: RequestResult
    # What the step saves, if the service knows the result.
    saved: dict[str, Any] | None = None
    failure: Failure | None = None

    @property
    def absent(self) -> bool:
        return self.result.http_status in ABSENT


def ask(
    run: FlowRun,
    step: RequestStep,
    *,
    context: dict[str, Any],
    idempotency_key: str,
    seconds_remaining: float,
    traceparent: str = "",
) -> Answer | None:
    """One question, or None if the step has no ``confirm``."""
    request = step.confirm_request()
    if request is None:
        return None
    result = execute_request(
        request,
        context=context,
        scope=run.scope,
        idempotency_key=idempotency_key,
        seconds_remaining=seconds_remaining,
        traceparent=traceparent,
    )
    if not result.ok:
        return Answer(result, failure=result.failure)
    try:
        return Answer(result, saved=steps.save(step.save, result.response, {}))
    except steps.StepFailed as exc:
        return Answer(result, failure=exc.failure)
