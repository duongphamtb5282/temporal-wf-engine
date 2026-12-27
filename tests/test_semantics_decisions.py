"""Retry and join decisions as functions of their arguments (AD-3, AD-17)."""

from datetime import UTC, datetime, timedelta
from email.utils import format_datetime

import pytest

from flow_common.errors import ErrorCategory
from flow_core.domain.schema.definition import Join, RetryPolicy
from flow_core.domain.semantics.joins import JoinCounts, evaluate_join
from flow_core.domain.semantics.retry import Outcome, RetryDecision, decide_retry, decide_undo_retry
from flow_core.models import RunStatus
from flow_integrations.http import retry as http_retry

NOW = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)
DOWN = {"kind": "response", "status": 503, "category": ErrorCategory.UNAVAILABLE}
EXACT = {"max_attempts": 5, "initial_delay_seconds": 10, "jitter": 0}


class Share:
    """A random source that always answers the same share of the range."""

    def __init__(self, share):
        self.share = share

    def uniform(self, low, high):
        return low + (high - low) * self.share


def _decide(policy, outcome=DOWN, *, attempt=1, share=0.5, method="GET", idempotent=False):
    return decide_retry(
        RetryPolicy(**policy),
        attempt=attempt,
        outcome=Outcome(**outcome),
        method=method,
        idempotent=idempotent,
        max_attempts=10,
        max_delay_seconds=300,
        now=NOW,
        rng=Share(share),
    )


def _after(value):
    return {**DOWN, "headers": {"retry-after": value}}


@pytest.mark.parametrize(
    ("_case", "policy", "outcome", "attempt", "share", "delay"),
    [
        ("first_attempt", EXACT, DOWN, 1, 0, 10),
        ("exponential", EXACT, DOWN, 3, 0, 40),
        ("exponential_up_to_the_policy", EXACT, DOWN, 4, 0, 60),
        ("fixed", {**EXACT, "backoff": "fixed"}, DOWN, 3, 0, 10),
        ("retry_after_seconds", EXACT, _after("30"), 1, 0, 30),
        ("retry_after_above_the_policy", EXACT, _after("90"), 1, 0, 60),
        ("retry_after_above_the_engine", {**EXACT, "max_delay_seconds": 900}, _after("900"))
        + (1, 0, 300),
        ("retry_after_date", EXACT, _after(format_datetime(NOW + timedelta(seconds=25))), 1, 0, 25),
        ("retry_after_past_date", EXACT, _after(format_datetime(NOW - timedelta(days=1))), 1, 0, 0),
        ("retry_after_date_without_zone", EXACT, _after("Thu, 01 Jan 2026 12:00:25 -0000"))
        + (1, 0, 25),
        ("retry_after_ignored", {**EXACT, "respect_retry_after": False}, _after("30"), 1, 0, 10),
        ("jitter_low", {**EXACT, "jitter": 0.2}, DOWN, 1, 0, 8),
        ("jitter_high", {**EXACT, "jitter": 0.2}, DOWN, 1, 1, 12),
        ("full_jitter", {**EXACT, "jitter": "full"}, DOWN, 1, 0.25, 2.5),
    ],
)
def test_retry_delay(_case, policy, outcome, attempt, share, delay):
    first = _decide(policy, outcome, attempt=attempt, share=share)
    second = _decide(policy, outcome, attempt=attempt, share=share)

    assert first == second == RetryDecision(True, delay_seconds=pytest.approx(delay))


@pytest.mark.parametrize(
    ("_case", "policy", "outcome", "attempt", "method", "reason"),
    [
        ("policy_used_up", EXACT, DOWN, 5, "GET", "attempts_exhausted"),
        ("engine_limit", {**EXACT, "max_attempts": 50}, DOWN, 10, "GET", "attempts_exhausted"),
        ("client_error", EXACT, {"kind": "response", "status": 422}, 1, "GET", "not_retryable"),
        ("unsafe_method", EXACT, DOWN, 1, "POST", "unsafe_to_repeat"),
    ],
)
def test_no_retry(_case, policy, outcome, attempt, method, reason):
    assert _decide(policy, outcome, attempt=attempt, method=method) == RetryDecision(
        False, reason=reason
    )


def test_unsafe_method_is_retried_when_declared_idempotent():
    assert _decide(EXACT, method="POST", idempotent=True).retry is True


def test_settings_do_not_change_the_decision(settings):
    before = _decide({**EXACT, "max_delay_seconds": 900}, _after("900"))
    settings.RULE_ENGINE_MAX_RETRY_DELAY_SECONDS = 1
    settings.RULE_ENGINE_MAX_ATTEMPTS = 1

    after = _decide({**EXACT, "max_delay_seconds": 900}, _after("900"))

    assert after == before == RetryDecision(True, delay_seconds=300)


@pytest.mark.parametrize(
    ("attempt", "expected"),
    [
        (1, RetryDecision(True, delay_seconds=7)),
        (2, RetryDecision(True, delay_seconds=7)),
        (3, RetryDecision(False, reason="attempts_exhausted")),
    ],
)
def test_engine_applies_its_own_limits(settings, attempt, expected):
    settings.RULE_ENGINE_MAX_RETRY_DELAY_SECONDS = 7
    settings.RULE_ENGINE_MAX_ATTEMPTS = 3

    decision = http_retry.decide_retry(
        RetryPolicy(**EXACT),
        attempt=attempt,
        outcome=Outcome(**DOWN),
        method="GET",
        idempotent=False,
    )

    assert decision == expected


# --------------------------------------------------------------------------------- joins


QUORUM = {"policy": "quorum", "min_success": 2}


@pytest.mark.parametrize(
    ("join", "total", "succeeded", "failed", "cancelled", "decision"),
    [
        ({"policy": "all"}, 3, 0, 0, 0, "open"),
        ({"policy": "all"}, 3, 2, 0, 0, "open"),
        ({"policy": "all"}, 3, 3, 0, 0, "ok"),
        ({"policy": "all"}, 3, 0, 1, 0, "fail"),
        ({"policy": "all"}, 3, 0, 3, 0, "fail"),
        ({"policy": "any"}, 3, 0, 0, 0, "open"),
        ({"policy": "any"}, 3, 0, 2, 0, "open"),
        ({"policy": "any"}, 3, 1, 0, 0, "ok"),
        ({"policy": "any"}, 3, 2, 1, 0, "ok"),
        ({"policy": "any"}, 3, 0, 3, 0, "fail"),
        ({"policy": "any"}, 3, 0, 1, 2, "fail"),
        (QUORUM, 3, 0, 0, 0, "open"),
        (QUORUM, 3, 1, 1, 0, "open"),
        (QUORUM, 3, 2, 0, 0, "ok"),
        (QUORUM, 3, 3, 0, 0, "ok"),
        (QUORUM, 3, 1, 2, 0, "fail"),
        (QUORUM, 3, 1, 1, 1, "fail"),
        (QUORUM, 2, 1, 0, 0, "open"),
        (QUORUM, 2, 2, 0, 0, "ok"),
        (QUORUM, 2, 1, 1, 0, "fail"),
        ({"policy": "all_settled"}, 3, 0, 0, 0, "open"),
        ({"policy": "all_settled"}, 3, 1, 1, 0, "open"),
        ({"policy": "all_settled"}, 3, 1, 1, 1, "ok"),
        ({"policy": "all_settled"}, 3, 0, 3, 0, "ok"),
    ],
)
def test_join_decision(join, total, succeeded, failed, cancelled, decision):
    counts = JoinCounts(total=total, succeeded=succeeded, failed=failed, cancelled=cancelled)

    assert evaluate_join(Join(**join), counts) == decision


@pytest.mark.parametrize(
    "join", [{"policy": "all"}, {"policy": "any"}, QUORUM, {"policy": "all_settled"}]
)
def test_loop_over_nothing_succeeds_for_every_policy(make_flow, start, settle, join):
    """Recorded from the engine before the decisions moved."""
    flow = make_flow(
        {
            "input": {"fields": [{"name": "ids", "type": "list", "required": True}]},
            "output": {"each": "$.vars.each"},
            "start": "each",
            "steps": {
                "each": {
                    "type": "for_each",
                    "items": "$.input.ids",
                    "item_var": "item",
                    "max_items": 5,
                    "concurrency": 1,
                    "body": {"start": "leave"},
                    "join": join,
                    "next": "done",
                },
                "leave": {"type": "branch_end"},
                "done": {"type": "end", "outcome": "ok"},
            },
        }
    )

    run = start(flow, {"ids": []})
    settle()
    run.refresh_from_db()

    assert (run.status, run.output) == (RunStatus.SUCCEEDED, {"each": []})


# ------------------------------------------------------------------------------ undoing a step

DAY = 24 * 3600


def _decide_undo(outcome, *, attempt=1, waited=0.0, share=1.0, unavailable=True, **policy):
    return decide_undo_retry(
        RetryPolicy(**{**EXACT, **policy}),
        attempt=attempt,
        outcome=Outcome(**outcome),
        method="POST",
        unavailable=unavailable,
        waited_seconds=waited,
        keep_trying_seconds=DAY,
        max_attempts=10,
        max_delay_seconds=300,
        now=NOW,
        rng=Share(share),
    )


@pytest.mark.parametrize(
    ("_case", "arguments", "delay"),
    [
        ("policy_of_the_step", {"attempt": 2}, 20),
        ("policy_is_capped", {"initial_delay_seconds": 900, "max_delay_seconds": 900}, 300),
        ("after_the_last_attempt", {"attempt": 5}, 300),
        ("much_later", {"attempt": 5000, "waited": DAY / 2}, 300),
        ("workers_do_not_come_back_together", {"attempt": 5, "share": 0.0}, 240),
        ("last_time_is_at_the_limit", {"attempt": 300, "waited": DAY - 7}, 7),
    ],
)
def test_unavailable_undo_is_repeated(_case, arguments, delay):
    assert _decide_undo(DOWN, **arguments) == RetryDecision(True, delay_seconds=delay)


@pytest.mark.parametrize(
    ("_case", "arguments", "reason"),
    [
        ("day_is_over", {"waited": DAY}, "time_exhausted"),
        ("refused", {"unavailable": False, "attempt": 5}, "attempts_exhausted"),
    ],
)
def test_undo_is_given_up(_case, arguments, reason):
    assert _decide_undo(DOWN, **arguments) == RetryDecision(False, reason=reason)


def test_undo_that_the_service_refused_is_not_repeated():
    refused = {"kind": "response", "status": 422, "category": ErrorCategory.VALIDATION}

    assert _decide_undo(refused, unavailable=False) == RetryDecision(False, reason="not_retryable")
