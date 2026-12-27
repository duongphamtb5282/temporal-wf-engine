"""Optional Celery wiring. Needs the ``celery`` extra.

Settings::

    RULE_ENGINE_DISPATCHER = "flow_legacy.celery_support.celery_dispatcher"

Schedule ``flow_legacy.celery_support.sweep`` every few seconds in Celery beat.
"""

from celery import shared_task

from .runner import advance_branch, advance_run
from .scheduler import process_due


@shared_task(name="rule_engine.advance_run")
def advance_run_task(pk: str) -> None:
    advance_run(pk)


@shared_task(name="rule_engine.advance_branch")
def advance_branch_task(pk: str) -> None:
    advance_branch(pk)


@shared_task(name="rule_engine.sweep")
def sweep() -> int:
    return process_due()


def celery_dispatcher(kind: str, pk: str) -> None:
    (advance_branch_task if kind == "branch" else advance_run_task).delay(pk)
