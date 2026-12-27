"""Retry decisions with this process's settings, clock and random source.

The rules are in ``flow_core.domain.semantics.retry``."""

import random
from datetime import datetime, timedelta

from flow_common import clock, conf
from flow_core.domain.schema.definition import RetryPolicy
from flow_core.domain.semantics import retry
from flow_core.domain.semantics.retry import SAFE_METHODS, Outcome, RetryDecision, status_category

__all__ = [
    "SAFE_METHODS",
    "Outcome",
    "RetryDecision",
    "decide_retry",
    "decide_undo_retry",
    "parse_retry_after",
    "resume_time",
    "status_category",
]


def parse_retry_after(value: str) -> float | None:
    return retry.parse_retry_after(value, clock.now())


def decide_retry(
    policy: RetryPolicy,
    *,
    attempt: int,
    outcome: Outcome,
    method: str,
    idempotent: bool,
    rng: random.Random | None = None,
) -> RetryDecision:
    return retry.decide_retry(
        policy,
        attempt=attempt,
        outcome=outcome,
        method=method,
        idempotent=idempotent,
        max_attempts=conf.get("MAX_ATTEMPTS"),
        max_delay_seconds=conf.get("MAX_RETRY_DELAY_SECONDS"),
        now=clock.now(),
        rng=rng or random,
    )


def decide_undo_retry(
    policy: RetryPolicy,
    *,
    attempt: int,
    outcome: Outcome,
    method: str,
    unavailable: bool,
    since: datetime,
) -> RetryDecision:
    """``since`` is when the first attempt to undo the step began."""
    now = clock.now()
    return retry.decide_undo_retry(
        policy,
        attempt=attempt,
        outcome=outcome,
        method=method,
        unavailable=unavailable,
        waited_seconds=(now - since).total_seconds(),
        keep_trying_seconds=conf.get("UNDO_RETRY_SECONDS"),
        max_attempts=conf.get("MAX_ATTEMPTS"),
        max_delay_seconds=conf.get("UNDO_MAX_RETRY_DELAY_SECONDS"),
        now=now,
        rng=random,
    )


def resume_time(delay_seconds: float) -> datetime:
    return clock.now() + timedelta(seconds=delay_seconds)
