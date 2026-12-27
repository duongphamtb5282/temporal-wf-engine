"""Publish steps: the message is queued with the step and delivered later, at least once."""

from datetime import timedelta

import pytest
from django.db import connection
from django.test.utils import CaptureQueriesContext, override_settings

from flow_common import clock, tracing
from flow_common.errors import PublishError
from flow_core.models import FlowOutbox, OutboxStatus, RunStatus
from flow_integrations import outbox
from flow_legacy.scheduler import process_due

from . import hooks

TOPIC = "orders.events"


@pytest.fixture(autouse=True)
def _reset_publisher():
    hooks.SENT_MESSAGES.clear()
    hooks.FAILURES.clear()


def _flow(topic=TOPIC, key="$.input.order_id", **extra):
    return {
        "input": {"fields": [{"name": "order_id", "type": "string", "required": True}]},
        "output": {},
        "start": "announce",
        "steps": {
            "announce": {
                "type": "publish",
                "topic": topic,
                "key": key,
                "payload": {"order_id": "$.input.order_id", "kind": "created"},
                "headers": {"source": "flows"},
                "next": "done",
                **extra,
            },
            "done": {"type": "end", "outcome": "ok"},
        },
    }


def test_step_queues_a_message_without_calling_the_broker(make_flow, start):
    flow = make_flow(_flow())

    run = start(flow, {"order_id": "o-1"})

    assert run.status == RunStatus.SUCCEEDED
    assert hooks.SENT_MESSAGES == []
    message = FlowOutbox.objects.get()
    assert message.run_id == run.pk
    assert message.topic == TOPIC
    assert message.key == "o-1"
    assert message.payload == {"order_id": "o-1", "kind": "created"}
    assert message.status == OutboxStatus.PENDING
    assert message.headers["source"] == "flows"
    assert message.headers["x-run-id"] == str(run.pk)
    assert message.headers["x-step"] == "announce"
    assert message.headers["traceparent"] == tracing.format_traceparent(
        run.trace_id, tracing.span_id(run.pk, "", "announce", "FORWARD", 1)
    )


def test_relay_delivers_the_message_once_with_its_id(make_flow, start):
    flow = make_flow(_flow())
    start(flow, {"order_id": "o-1"})

    assert process_due() == 1
    assert process_due() == 0

    message = FlowOutbox.objects.get()
    assert message.status == OutboxStatus.SENT
    assert message.sent_at is not None
    sent = hooks.SENT_MESSAGES[0]
    assert len(hooks.SENT_MESSAGES) == 1
    assert (sent.id, sent.topic, sent.key, sent.value) == (
        str(message.pk),
        TOPIC,
        "o-1",
        {"order_id": "o-1", "kind": "created"},
    )
    assert sent.headers["message-id"] == str(message.pk)
    assert sent.attempt == 1


def test_retryable_failure_is_retried_with_backoff(make_flow, start, time_travel):
    flow = make_flow(_flow())
    start(flow, {"order_id": "o-1"})
    hooks.FAILURES.append(True)

    outbox.deliver_due()

    message = FlowOutbox.objects.get()
    assert message.status == OutboxStatus.PENDING
    assert message.attempts == 1
    assert message.last_error == "broker unavailable"
    assert message.next_attempt_at > clock.now()
    assert outbox.deliver_due() == 0
    time_travel(5)
    assert outbox.deliver_due() == 1
    message.refresh_from_db()
    assert message.status == OutboxStatus.SENT
    assert message.attempts == 2


def test_non_retryable_failure_goes_dead_at_once(make_flow, start):
    flow = make_flow(_flow())
    start(flow, {"order_id": "o-1"})
    hooks.FAILURES.append(False)

    outbox.deliver_due()

    message = FlowOutbox.objects.get()
    assert message.status == OutboxStatus.DEAD
    assert message.attempts == 1
    assert hooks.SENT_MESSAGES == []


@override_settings(RULE_ENGINE_OUTBOX_MAX_ATTEMPTS=2)
def test_message_goes_dead_after_the_maximum_attempts(make_flow, start, time_travel):
    flow = make_flow(_flow())
    start(flow, {"order_id": "o-1"})
    hooks.FAILURES.extend([True, True])

    outbox.deliver_due()
    time_travel(10)
    outbox.deliver_due()

    message = FlowOutbox.objects.get()
    assert message.status == OutboxStatus.DEAD
    assert message.attempts == 2


def test_dead_messages_can_be_requeued_and_delivered(make_flow, start):
    flow = make_flow(_flow())
    start(flow, {"order_id": "o-1"})
    hooks.FAILURES.append(False)
    outbox.deliver_due()
    message = FlowOutbox.objects.get()

    assert outbox.requeue_dead([message.pk]) == 1
    outbox.deliver_due()

    message.refresh_from_db()
    assert message.status == OutboxStatus.SENT
    assert len(hooks.SENT_MESSAGES) == 1


def test_a_crashed_relay_is_retried_after_its_lease(make_flow, start, time_travel):
    flow = make_flow(_flow())
    start(flow, {"order_id": "o-1"})
    claimed = outbox._claim(10)
    assert len(claimed) == 1
    assert outbox.deliver_due() == 0

    time_travel(61)

    assert outbox.deliver_due() == 1
    assert FlowOutbox.objects.get().attempts == 2


def test_purge_removes_only_old_sent_messages(make_flow, start, time_travel):
    flow = make_flow(_flow())
    start(flow, {"order_id": "o-1"})
    start(flow, {"order_id": "o-2"})
    outbox.deliver_due()
    time_travel(3600)
    start(flow, {"order_id": "o-3"})

    deleted = outbox.purge_sent(timedelta(minutes=30))

    assert deleted == 2
    assert [message.key for message in FlowOutbox.objects.all()] == ["o-3"]


def test_publish_to_an_unlisted_topic_is_rejected(make_flow):
    with pytest.raises(PublishError) as error:
        make_flow(_flow(topic="payments.secret"))

    assert error.value.errors == ["steps.announce: topic payments.secret is not allowed"]


def test_unknown_reference_in_the_payload_is_rejected_at_publish(make_flow):
    definition = _flow()
    definition["steps"]["announce"]["payload"] = {"x": "$.input.nope"}

    with pytest.raises(PublishError) as error:
        make_flow(definition)

    assert error.value.errors == ["steps.announce: unknown input field in $.input.nope"]


def test_catalog_lists_the_allowed_topics(client, db):
    response = client.get("/flows/catalog/", headers={"Authorization": "Bearer staff"})

    assert response.json()["topics"] == [TOPIC]


def test_trace_includes_the_queued_message(client, make_flow, start):
    flow = make_flow(_flow())
    run = start(flow, {"order_id": "o-1"})

    response = client.get(f"/flows/runs/{run.pk}/trace/", headers={"Authorization": "Bearer staff"})

    assert response.status_code == 200
    messages = response.json()["outbox"]
    assert len(messages) == 1
    assert messages[0]["topic"] == TOPIC
    assert messages[0]["key"] == "o-1"
    assert messages[0]["status"] == OutboxStatus.PENDING
    assert messages[0]["step"] == "announce"
    assert messages[0]["run_id"] == str(run.pk)


def test_dead_letters_are_listed_and_can_be_requeued(client, make_flow, start):
    flow = make_flow(_flow())
    start(flow, {"order_id": "o-1"})
    hooks.FAILURES.append(False)
    outbox.deliver_due()
    message = FlowOutbox.objects.get()

    listed = client.get("/flows/outbox/?status=DEAD", headers={"Authorization": "Bearer staff"})
    assert listed.status_code == 200
    assert listed.json()["messages"] == [
        {
            "id": str(message.pk),
            "run_id": str(message.run_id),
            "step": "announce",
            "branch": "",
            "topic": TOPIC,
            "key": "o-1",
            "status": OutboxStatus.DEAD,
            "attempts": 1,
            "last_error": "broker unavailable",
            "next_attempt_at": message.next_attempt_at.isoformat(),
            "created_at": message.created_at.isoformat(),
            "sent_at": None,
        }
    ]

    requeued = client.post(
        f"/flows/outbox/{message.pk}/requeue/", headers={"Authorization": "Bearer staff"}
    )
    assert requeued.status_code == 200
    assert requeued.json()["message"]["status"] == OutboxStatus.PENDING
    message.refresh_from_db()
    assert message.status == OutboxStatus.PENDING
    assert message.attempts == 0


def test_requeue_rejects_a_message_that_is_not_dead(client, make_flow, start):
    flow = make_flow(_flow())
    start(flow, {"order_id": "o-1"})
    message = FlowOutbox.objects.get()

    response = client.post(
        f"/flows/outbox/{message.pk}/requeue/", headers={"Authorization": "Bearer staff"}
    )

    assert response.status_code == 400
    assert response.json()["error"]["message"] == "Only dead messages can be requeued."
    message.refresh_from_db()
    assert message.status == OutboxStatus.PENDING


def test_outbox_list_rejects_an_unknown_status(client, db):
    response = client.get("/flows/outbox/?status=LOST", headers={"Authorization": "Bearer staff"})

    assert response.status_code == 400
    assert response.json()["error"]["message"] == "Unknown outbox status."


def test_outbox_list_does_not_return_another_scope(client, make_flow, start):
    flow = make_flow(_flow())
    start(flow, {"order_id": "o-1"})
    hooks.FAILURES.append(False)
    outbox.deliver_due()

    with override_settings(RULE_ENGINE_SCOPE_RESOLVER="tests.hooks.other_scope"):
        response = client.get(
            "/flows/outbox/?status=DEAD", headers={"Authorization": "Bearer staff"}
        )

    assert response.status_code == 200
    assert response.json()["messages"] == []


def test_relay_without_a_publisher_leaves_messages_queued(make_flow, start):
    flow = make_flow(_flow())
    start(flow, {"order_id": "o-1"})

    with override_settings(RULE_ENGINE_MESSAGE_PUBLISHER=None):
        assert outbox.deliver_due() == 0

    assert FlowOutbox.objects.get().status == OutboxStatus.PENDING


def test_relay_batch_uses_a_constant_number_of_queries(make_flow, start):
    flow = make_flow(_flow())
    for index in range(8):
        start(flow, {"order_id": f"o-{index}"})

    with CaptureQueriesContext(connection) as queries:
        delivered = outbox.deliver_due()

    assert delivered == 8
    claim_and_load = [q for q in queries if "FOR UPDATE" in q["sql"] or "SELECT" in q["sql"]]
    assert len(claim_and_load) == 2
