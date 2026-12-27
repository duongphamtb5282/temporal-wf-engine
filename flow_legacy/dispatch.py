"""Hooks that hand ready work to a worker. The database is the source of truth.

The default dispatcher does nothing: run ``manage.py rule_engine_process_due`` (or call
``flow_legacy.scheduler.process_due``) on a short interval. A Celery dispatcher is
available in ``flow_legacy.celery_support``.
"""

from django.db import transaction

from flow_common import conf


def noop_dispatcher(kind: str, pk: str) -> None:
    """``kind`` is ``"run"`` or ``"branch"``."""


def schedule(kind: str, pk) -> None:
    """Hand work to the dispatcher after the current transaction commits."""
    hook = conf.get_hook("DISPATCHER")
    transaction.on_commit(lambda: hook(kind, str(pk)))
