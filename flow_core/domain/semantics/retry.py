"""Whether and when a failed request is tried again. A wait is returned, never slept."""

from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from typing import Any, Literal, Protocol

from flow_common.errors import ErrorCategory

from ..schema.definition import RetryPolicy
from .paths import MISSING, resolve_path

SAFE_METHODS = frozenset({"GET", "HEAD", "PUT", "DELETE", "OPTIONS"})


class RandomSource(Protocol):
    """Spreads retries. ``random`` and ``random.Random`` fit; the caller owns the source."""

    def uniform(self, low: float, high: float, /) -> float: ...


@dataclass
class Outcome:
    kind: Literal["response", "network", "timeout", "poll"]
    status: int | None = None
    headers: dict[str, str] = field(default_factory=dict)
    body: Any = None
    category: ErrorCategory | None = None
    graphql_codes: list[str] = field(default_factory=list)
    request_sent: bool = True


@dataclass(frozen=True)
class RetryDecision:
    retry: bool
    delay_seconds: float = 0.0
    reason: str = ""


def status_category(status: int) -> ErrorCategory:
    if status in (401, 403):
        return ErrorCategory.FORBIDDEN
    if status == 404:
        return ErrorCategory.NOT_FOUND
    if status == 409:
        return ErrorCategory.CONFLICT
    if status in (408, 425, 429, 502, 503, 504):
        return ErrorCategory.UNAVAILABLE
    if status >= 500:
        return ErrorCategory.INTERNAL
    return ErrorCategory.VALIDATION


def parse_retry_after(value: str, now: datetime) -> float | None:
    """Seconds to wait. A date without a zone (``-0000``) is UTC (RFC 5322, 3.3)."""
    value = value.strip()
    if value.isdigit():
        return float(value)
    try:
        moment = parsedate_to_datetime(value)
    except (TypeError, ValueError):
        return None
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=UTC)
    return max((moment - now).total_seconds(), 0.0)


def _server_delay(policy: RetryPolicy, outcome: Outcome, now: datetime) -> float | None:
    for source in policy.delay_from:
        kind, _, key = source.partition(":")
        value: Any = None
        if kind == "header":
            value = outcome.headers.get(key.lower())
        elif kind == "body" and outcome.body is not None:
            found = resolve_path(key, {"response": {"body": outcome.body}})
            value = None if found is MISSING else found
        if value is None:
            continue
        if kind == "header" and key.lower() == "retry-after":
            parsed = parse_retry_after(str(value), now)
            if parsed is not None:
                return parsed
            continue
        try:
            return max(float(value), 0.0)
        except (TypeError, ValueError):
            continue
    return None


def _matches(policy: RetryPolicy, outcome: Outcome) -> bool:
    rules = policy.retry_on
    if outcome.kind == "network":
        return rules.network_errors
    if outcome.kind == "timeout":
        return rules.timeouts
    if outcome.kind == "poll":
        return True
    if outcome.status is not None and outcome.status in rules.status:
        return True
    if outcome.category is not None and outcome.category in rules.categories:
        return True
    return any(code in rules.graphql_codes for code in outcome.graphql_codes)


def _safe_to_repeat(method: str, idempotent: bool, outcome: Outcome) -> bool:
    if idempotent or method in SAFE_METHODS or outcome.kind == "poll":
        return True
    if outcome.kind == "network":
        return not outcome.request_sent
    return outcome.status == 429


def decide_retry(
    policy: RetryPolicy,
    *,
    attempt: int,
    outcome: Outcome,
    method: str,
    idempotent: bool,
    max_attempts: int,
    max_delay_seconds: float,
    now: datetime,
    rng: RandomSource,
) -> RetryDecision:
    """``max_attempts`` and ``max_delay_seconds`` are the engine's limits. The stricter of them
    and the policy counts."""
    if attempt >= min(policy.max_attempts, max_attempts):
        return RetryDecision(False, reason="attempts_exhausted")
    if not _matches(policy, outcome):
        return RetryDecision(False, reason="not_retryable")
    if not _safe_to_repeat(method, idempotent, outcome):
        return RetryDecision(False, reason="unsafe_to_repeat")
    base = policy.initial_delay_seconds
    if policy.backoff == "exponential":
        base *= policy.factor ** (attempt - 1)
    cap = min(policy.max_delay_seconds, max_delay_seconds)
    delay = base
    if policy.respect_retry_after:
        server = _server_delay(policy, outcome, now)
        if server is not None:
            delay = server
    delay = min(delay, cap)
    if policy.jitter == "full":
        delay = rng.uniform(0, delay)
    elif policy.jitter:
        delay = delay * rng.uniform(1 - policy.jitter, 1 + policy.jitter)
    return RetryDecision(True, delay_seconds=min(max(delay, 0.0), cap))


def decide_undo_retry(
    policy: RetryPolicy,
    *,
    attempt: int,
    outcome: Outcome,
    method: str,
    unavailable: bool,
    waited_seconds: float,
    keep_trying_seconds: float,
    max_attempts: int,
    max_delay_seconds: float,
    now: datetime,
    rng: RandomSource,
) -> RetryDecision:
    """An undo is given up only when it was refused, or after ``keep_trying_seconds``.

    The policy decides about the first attempts. When it has no more, an undo that failed because
    the service was ``unavailable`` is tried again about every ``max_delay_seconds``, and a last
    time when the time is over."""
    left = keep_trying_seconds - waited_seconds
    if left <= 0:
        return RetryDecision(False, reason="time_exhausted")
    decision = decide_retry(
        policy,
        attempt=attempt,
        outcome=outcome,
        method=method,
        idempotent=True,
        max_attempts=max_attempts,
        max_delay_seconds=max_delay_seconds,
        now=now,
        rng=rng,
    )
    if not decision.retry:
        if not unavailable:
            return decision
        delay = max_delay_seconds * rng.uniform(0.8, 1)
        decision = RetryDecision(True, delay_seconds=delay)
    return replace(decision, delay_seconds=min(decision.delay_seconds, left))
