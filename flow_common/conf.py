"""Settings access. Every setting is read from ``RULE_ENGINE_<NAME>`` in Django settings."""

import re
from typing import Any

from django.conf import settings
from django.core.exceptions import ImproperlyConfigured
from django.utils.module_loading import import_string

UNKNOWN_BUILD = "unknown"
# Room for an image name with its digest.
MAX_BUILD_ID_LENGTH = 200
_BUILD_ID = re.compile(rf"[!-~]{{1,{MAX_BUILD_ID_LENGTH}}}")
# The runtime that is always there: the runner of this package.
POSTGRES_RUNTIME = "postgres"
MAX_RUNTIME_LENGTH = 64
# The cluster is part of the name, because a run ends on the cluster on which it started.
_REMOTE_RUNTIME = re.compile(r"temporal:[a-z0-9-]+")

DEFAULTS: dict[str, Any] = {
    # Limits
    "MAX_ATTEMPTS": 10,
    "MAX_RETRY_DELAY_SECONDS": 3600,
    # How long an undo is repeated while the service is unavailable, and the longest pause
    "UNDO_RETRY_SECONDS": 24 * 3600,
    "UNDO_MAX_RETRY_DELAY_SECONDS": 300,
    "MAX_BRANCHES": 10,
    "MAX_ITEMS": 100,
    "MAX_CONCURRENCY": 10,
    "MAX_WAIT_SECONDS": 30 * 24 * 3600,
    "DEFAULT_JOIN_TIMEOUT_SECONDS": 900,
    "MAX_STEPS": 200,
    "SYNC_TIMEOUT_SECONDS": 10,
    "DEFAULT_DEADLINE_SECONDS": 3600,
    "MAX_DEADLINE_SECONDS": 30 * 24 * 3600,
    "TASK_TIME_BUDGET_SECONDS": 30,
    "STALE_CLAIM_SECONDS": 300,
    "MAX_REQUEUES": 5,
    "DRAIN_POLL_SECONDS": 2,
    "CLAIM_BATCH_SIZE": 5,
    # The image digest or commit of the worker, for the audit. Empty means unknown.
    "BUILD_ID": "",
    # Admission control: asynchronous starts are refused (HTTP 429) while this many runs of the
    # scope are waiting for a worker. 0 turns the check off.
    "MAX_PENDING_RUNS_PER_SCOPE": 10000,
    "RETRY_AFTER_SECONDS": 5,
    # ``callable(scope) -> int | None``: None lets an asynchronous start in, a number refuses it for
    # so many seconds. It takes the place of ``MAX_PENDING_RUNS_PER_SCOPE``.
    "ADMISSION": None,
    # Runtimes besides ``postgres``: {"temporal:<cluster>": {"CLASS": "dotted.path", ...options}}.
    # Each process calls the class once, with the name and a dict of the options.
    "RUNTIMES": {},
    # Runs of one flow that may wait for the run that works on the same record
    "MAX_WAITING_RUNS_PER_KEY": 100,
    # Outbox relay (publish steps)
    "OUTBOX_BATCH_SIZE": 50,
    "OUTBOX_LEASE_SECONDS": 60,
    "OUTBOX_MAX_ATTEMPTS": 10,
    "OUTBOX_MAX_RETRY_DELAY_SECONDS": 600,
    # Whole months that audit trails are kept online before their partition may be dropped
    "AUDIT_RETENTION_MONTHS": 13,
    # How far the clock of a process may be behind that of the database, before the times it
    # writes count as wrong
    "AUDIT_CLOCK_SKEW_SECONDS": 300,
    # HTTP
    "ALLOW_PRIVATE_NETWORKS": False,
    "ALLOW_INSECURE_HTTP": False,
    "HTTP_SENDER": "flow_integrations.http.sender.RequestsSender",
    # Secrets
    "SECRET_KEYS": [],
    "ENV_SECRETS": {},
    # Integration hooks (dotted paths or callables)
    "DISPATCHER": "flow_legacy.dispatch.noop_dispatcher",
    "AUTHENTICATOR": "flow_api.views.deny_all_authenticator",
    "SCOPE_RESOLVER": "flow_api.views.default_scope_resolver",
    "PRINCIPAL_LOADER": None,
    # ``callable(scope)`` that returns a context manager in which the host's tenant context is the
    # scope's. A runtime with workers of its own enters it around every call. Required on a
    # multi-tenant host that runs flows on Temporal.
    "SCOPE_CONTEXT": None,
    "EVENT_SINK": None,
    "TRACE_ID_PROVIDER": None,
    "TRACE_EXPORTER": None,
    # ``callable(dict)`` that stores a copy of an audit anchor where nobody can change it, or raises.
    # It may get the same anchor twice.
    "AUDIT_ANCHOR_STORE": None,
    # ``callable(OutboundMessage)``; raise ``DeliveryError`` to fail. Needed to deliver publish steps.
    "MESSAGE_PUBLISHER": None,
    # Topics a flow may publish to. A publish step naming any other topic is rejected at publish time.
    "PUBLISH_TOPICS": [],
    "ACTION_MODULES": [],
    # Permission a principal needs to author flows and read runs through the JSON API
    "AUTHOR_PERMISSION": "rule_engine.author",
    # Permission a principal needs to submit a flow without raw steps (see limited_authors.py)
    "COMPOSE_PERMISSION": "rule_engine.compose",
    # Permission a principal needs to approve or reject a submission. It is also enough to read
    # a flow with its draft.
    "APPROVE_PERMISSION": "rule_engine.approve",
    # Only a second person can make a version live. Off, authors publish alone, and the approval
    # record and the change history say so.
    "REQUIRE_APPROVAL": True,
    # Permission a principal needs to cancel a run
    "OPERATE_PERMISSION": "rule_engine.operate",
    # Permission a principal needs to read the sealed trails and the change history
    "AUDIT_PERMISSION": "rule_engine.audit",
}


def get(name: str) -> Any:
    return getattr(settings, f"RULE_ENGINE_{name}", DEFAULTS[name])


def build_id() -> str:
    """The build of this process. ``ready`` calls it too, so that a process with a value that
    cannot be stored does not start. Its runs could never end."""
    value = get("BUILD_ID")
    if value is None or value == "":
        return UNKNOWN_BUILD
    if not isinstance(value, str) or not _BUILD_ID.fullmatch(value):
        raise ImproperlyConfigured(
            f"RULE_ENGINE_BUILD_ID must be a text of at most {MAX_BUILD_ID_LENGTH} visible"
            " ASCII characters."
        )
    return value


def runtimes() -> dict[str, dict[str, Any]]:
    """The runtimes besides ``postgres``. ``ready`` calls it too, so that a process with a setting
    that cannot be right does not start."""
    value = get("RUNTIMES")
    if not isinstance(value, dict):
        raise ImproperlyConfigured("RULE_ENGINE_RUNTIMES must be a dict.")
    for name, entry in value.items():
        if name == POSTGRES_RUNTIME:
            raise ImproperlyConfigured(
                "RULE_ENGINE_RUNTIMES cannot have postgres, which is always there."
            )
        if (
            not isinstance(name, str)
            or len(name) > MAX_RUNTIME_LENGTH
            or not _REMOTE_RUNTIME.fullmatch(name)
        ):
            raise ImproperlyConfigured(
                f"RULE_ENGINE_RUNTIMES: {name!r} must be temporal:<cluster>, where the cluster has"
                f" only a-z, 0-9 and -, with at most {MAX_RUNTIME_LENGTH} characters in all."
            )
        if not isinstance(entry, dict) or not isinstance(entry.get("CLASS"), str):
            raise ImproperlyConfigured(
                f"RULE_ENGINE_RUNTIMES: {name} needs a CLASS, the dotted path of its class."
            )
    return value


def get_hook(name: str) -> Any:
    """Return the callable configured for ``name`` or ``None`` when unset."""
    value = get(name)
    if value is None:
        return None
    if isinstance(value, str):
        return import_string(value)
    return value
