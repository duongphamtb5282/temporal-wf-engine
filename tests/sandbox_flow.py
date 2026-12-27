"""Workflows for ``test_semantics_sandbox``. The sandbox loads this module again for each run,
so it imports nothing but what the flow needs."""

from dataclasses import asdict
from datetime import UTC, datetime
from random import random
from typing import Any

from temporalio import workflow

from flow_common.errors import ErrorCategory
from flow_core.domain.schema.definition import Join, RetryPolicy
from flow_core.domain.semantics import steps
from flow_core.domain.semantics.joins import JoinCounts, evaluate_join
from flow_core.domain.semantics.retry import Outcome, decide_retry


class Middle:
    def uniform(self, low: float, high: float) -> float:
        return (low + high) / 2


def decisions() -> dict[str, Any]:
    """One result of each kind of step, as JSON."""
    run_vars = steps.compute({"price_with_tax": "price * 1.1"}, {"price": "20"}, {})
    case = ({"ref": "$.vars.price_with_tax", "op": "gt", "value": 21}, "big")
    retry = decide_retry(
        RetryPolicy(max_attempts=3, initial_delay_seconds=10, jitter="full"),
        attempt=2,
        outcome=Outcome("response", status=503, category=ErrorCategory.UNAVAILABLE),
        method="GET",
        idempotent=False,
        max_attempts=10,
        max_delay_seconds=300,
        now=datetime(2026, 1, 1, tzinfo=UTC),
        rng=Middle(),
    )
    return {
        "compute": run_vars,
        "decision": steps.choose([case], "small", {"vars": run_vars}).target,
        "join": evaluate_join(Join(policy="quorum", min_success=2), JoinCounts(3, 2, 1, 0)),
        "retry": asdict(retry),
    }


@workflow.defn
class Decisions:
    @workflow.run
    async def run(self, expected: dict[str, Any]) -> None:
        found = decisions()
        if found != expected:
            raise RuntimeError(f"different in the sandbox: {found}")


@workflow.defn
class Random:
    @workflow.run
    async def run(self, _: dict[str, Any]) -> None:
        random()
