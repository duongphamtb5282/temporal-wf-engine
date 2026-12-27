"""Lifecycle events. Host projects receive them through ``RULE_ENGINE_EVENT_SINK``."""

import logging

from django.db import transaction

from . import conf

logger = logging.getLogger(__name__)

RUN_COMPLETED = "run.completed"
RUN_COMPENSATION_FAILED = "run.compensation_failed"


def emit(name: str, run_pk) -> None:
    """Call the sink after commit with ``(event_name, run_pk)``. What it raises is logged: the
    run is final by then, and the worker must go on."""
    sink = conf.get_hook("EVENT_SINK")
    if sink is None:
        return

    def call() -> None:
        try:
            sink(name, str(run_pk))
        except Exception:  # noqa: BLE001 - host code is untrusted at this boundary
            logger.exception("Event sink failed for %s of run %s", name, run_pk)

    transaction.on_commit(call)
