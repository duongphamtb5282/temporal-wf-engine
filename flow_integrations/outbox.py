"""Delivery of messages written by publish steps (the transactional outbox relay).

The step writes a ``FlowOutbox`` row in its own transaction. The relay claims due rows with
``FOR UPDATE SKIP LOCKED``, calls ``RULE_ENGINE_MESSAGE_PUBLISHER`` outside any lock, then marks
the row sent. A relay that dies after publishing but before marking sends the message again
once its lease runs out, so delivery is at least once: consumers drop duplicates by the
``message-id`` header. Messages of one key are not ordered across relays.
"""

import logging
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any

from django.db import transaction
from django.db.models import F

from flow_common import clock, conf
from flow_common.errors import DeliveryError
from flow_core.models import FlowOutbox, OutboxStatus

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class OutboundMessage:
    """What the publisher hook receives. ``value`` is JSON-serialisable."""

    id: str
    topic: str
    key: str
    value: dict[str, Any]
    headers: dict[str, str] = field(default_factory=dict)
    attempt: int = 1


def _claim(limit: int) -> list[FlowOutbox]:
    now = clock.now()
    lease = now + timedelta(seconds=conf.get("OUTBOX_LEASE_SECONDS"))
    with transaction.atomic():
        pks = list(
            FlowOutbox.objects.select_for_update(skip_locked=True, of=("self",))
            .filter(status=OutboxStatus.PENDING, next_attempt_at__lte=now)
            .order_by("next_attempt_at", "pk")
            .values_list("pk", flat=True)[:limit]
        )
        if not pks:
            return []
        FlowOutbox.objects.filter(pk__in=pks).update(
            attempts=F("attempts") + 1, next_attempt_at=lease
        )
    return list(FlowOutbox.objects.filter(pk__in=pks).order_by("next_attempt_at", "pk"))


def _retry_at(attempts: int, now: datetime) -> datetime:
    delay = min(2**attempts, conf.get("OUTBOX_MAX_RETRY_DELAY_SECONDS"))
    return now + timedelta(seconds=delay)


def _settle(row: FlowOutbox, error: DeliveryError | None) -> None:
    now = clock.now()
    queryset = FlowOutbox.objects.filter(pk=row.pk, status=OutboxStatus.PENDING)
    if error is None:
        queryset.update(status=OutboxStatus.SENT, sent_at=now, last_error="")
        return
    dead = not error.retryable or row.attempts >= conf.get("OUTBOX_MAX_ATTEMPTS")
    queryset.update(
        status=OutboxStatus.DEAD if dead else OutboxStatus.PENDING,
        next_attempt_at=now if dead else _retry_at(row.attempts, now),
        last_error=str(error)[:300],
    )


def deliver_due(limit: int | None = None) -> int:
    """Deliver one batch of due messages. Return how many were attempted."""
    publisher = conf.get_hook("MESSAGE_PUBLISHER")
    if publisher is None:
        return 0
    rows = _claim(limit or conf.get("OUTBOX_BATCH_SIZE"))
    for row in rows:
        message = OutboundMessage(
            id=str(row.pk),
            topic=row.topic,
            key=row.key,
            value=row.payload,
            headers={**row.headers, "message-id": str(row.pk)},
            attempt=row.attempts,
        )
        try:
            publisher(message)
        except DeliveryError as exc:
            _settle(row, exc)
        except Exception as exc:  # noqa: BLE001 - the publisher is host code; its bug must not stall the relay
            logger.exception("Message publisher failed for %s", row.pk)
            _settle(row, DeliveryError(f"{type(exc).__name__}: {exc}"))
        else:
            _settle(row, None)
    return len(rows)


def purge_sent(older_than: timedelta, batch: int = 1000) -> int:
    """Delete delivered messages older than ``older_than``, one bounded batch per call."""
    cutoff = clock.now() - older_than
    pks = list(
        FlowOutbox.objects.filter(status=OutboxStatus.SENT, sent_at__lt=cutoff).values_list(
            "pk", flat=True
        )[:batch]
    )
    deleted, _ = FlowOutbox.objects.filter(pk__in=pks).delete()
    return deleted


def requeue_dead(pks: list[Any]) -> int:
    """Give dead messages another round of attempts (an operator decision)."""
    return FlowOutbox.objects.filter(pk__in=pks, status=OutboxStatus.DEAD).update(
        status=OutboxStatus.PENDING, attempts=0, next_attempt_at=clock.now(), last_error=""
    )
