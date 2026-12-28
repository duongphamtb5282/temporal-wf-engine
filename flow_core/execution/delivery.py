"""Tells the runtime of a run what was written down for it (AD-4, ADR 0040).

The row comes first. A runtime other than ``postgres`` hears of it after the commit, once. If that
fails, the row has no acknowledgement and the caller still gets the normal answer. The sweeper of
the runtime calls ``deliver`` again for such a row until it is acknowledged."""

import logging
from enum import Enum
from functools import partial
from typing import NamedTuple

from django.db import transaction

from flow_common import clock, conf

from ..models import FlowRun, FlowSignal, RunStatus
from . import runtime

logger = logging.getLogger(__name__)


class _Kind(NamedTuple):
    method: str
    acknowledged: str


class Message(Enum):
    """What a runtime is told. The row is the run, or the signal."""

    START = _Kind("start", "runtime_ack_at")
    SIGNAL = _Kind("signal", "runtime_ack_at")
    CANCEL = _Kind("cancel", "cancel_ack_at")


class Delivery(Enum):
    """What came of telling a runtime. Only ``ACKNOWLEDGED`` changes the row."""

    ACKNOWLEDGED = "ACKNOWLEDGED"
    # The run waits for its key, so the runtime must not know it yet. Try again when it has it.
    HELD = "HELD"
    # The runtime has ended the run already.
    CLOSED = "CLOSED"
    # The runtime does not answer. The next row would most likely fail too.
    UNAVAILABLE = "UNAVAILABLE"
    # A person has to act, on the settings or the cluster.
    MISCONFIGURED = "MISCONFIGURED"
    # An error that no runtime should raise. It may be this row alone.
    FAILED = "FAILED"


def hand_over(message: Message, row: FlowRun | FlowSignal) -> None:
    """Call it in the transaction that writes the row, or right after it."""
    if _run_of(row).runtime == conf.POSTGRES_RUNTIME:
        getattr(runtime.POSTGRES, message.value.method)(row)
    else:
        # ``robust``: if the acknowledgement cannot be saved, the row was saved all the same.
        transaction.on_commit(partial(deliver, message, row), robust=True)


def deliver(message: Message, row: FlowRun | FlowSignal) -> Delivery:
    """Tell a runtime other than ``postgres`` once, and note on the row that it knows.

    The row must be committed. It may have been told before: runtimes accept a repeat. Errors are
    logged without what a runtime says beyond its own three errors, which hold no values."""
    run = _run_of(row)
    if run.status == RunStatus.QUEUED and _still_waits(run):
        return Delivery.HELD
    try:
        getattr(runtime.get_remote(run.runtime), message.value.method)(row)
    except runtime.RunClosed:
        return Delivery.CLOSED
    except runtime.RuntimeUnavailable as exc:
        _log(logging.WARNING, message, run, exc)
        return Delivery.UNAVAILABLE
    except runtime.RuntimeMisconfigured as exc:
        _log(logging.ERROR, message, run, exc)
        return Delivery.MISCONFIGURED
    except Exception as exc:  # noqa: BLE001 - whatever it is, the row is saved and the caller done
        _log(logging.ERROR, message, run, type(exc).__name__)
        return Delivery.FAILED
    acknowledge(message, row)
    return Delivery.ACKNOWLEDGED


def acknowledge(message: Message, row: FlowRun | FlowSignal) -> None:
    """Note that the runtime need not be told again. The first time stays."""
    column = message.value.acknowledged
    type(row).objects.filter(pk=row.pk, **{f"{column}__isnull": True}).update(
        **{column: clock.now()}
    )


def _still_waits(run: FlowRun) -> bool:
    """The caller may have read the run before it got its key. It never waits again after that."""
    return FlowRun.objects.filter(pk=run.pk, status=RunStatus.QUEUED).exists()


def _run_of(row: FlowRun | FlowSignal) -> FlowRun:
    return row.run if isinstance(row, FlowSignal) else row


def _log(level: int, message: Message, run: FlowRun, reason: object) -> None:
    logger.log(
        level,
        "Runtime %s did not take the %s of run %s: %s",
        run.runtime,
        message.value.method,
        run.pk,
        reason,
    )
