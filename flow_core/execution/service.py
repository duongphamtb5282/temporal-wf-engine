"""The public API of the library. Views, admin and host projects call these functions."""

import uuid
from datetime import timedelta
from typing import Any

from django.db import IntegrityError, transaction
from pydantic import ValidationError

from flow_common import clock, conf, tracing
from flow_common.errors import (
    ContractMismatch,
    ErrorCategory,
    Failure,
    FlowInactive,
    FlowNotFound,
    IdempotencyConflict,
    ImmutableVersionError,
    InvalidInput,
    InvalidMode,
    InvalidSignal,
    KeyNotReleasable,
    NotCancellable,
    Overloaded,
    PermissionDenied,
    VersionChanged,
)
from flow_common.hashing import canonical_hash as _canonical_hash
from flow_common.principal import SYSTEM, Principal
from flow_integrations.http import auth as auth_module
from flow_integrations.secrets import secret_exists
from flow_legacy.runner import RUN_CANCELLED, advance_run

from ..audit import seal as audit
from ..authoring import lifecycle
from ..authoring.lifecycle import lock_flow
from ..domain.schema.definition import AwaitSignalStep, FlowDefinition, parse_definition
from ..domain.schema.inputs import compile_input_model
from ..domain.schema.validate import read_definition
from ..domain.semantics.paths import MISSING, resolve_path
from ..models import (
    OPEN_VERSION_STATUSES,
    TERMINAL_RUN_STATUSES,
    ControlAction,
    Flow,
    FlowChangeAction,
    FlowConnector,
    FlowControlEvent,
    FlowRun,
    FlowSignal,
    FlowVersion,
    KeyState,
    RunStatus,
    VersionStatus,
)
from . import concurrency, finalize, no_return
from . import runtime as runtimes
from .delivery import Message, hand_over

MODES = ("auto", "sync", "async")
SUPERSEDED = Failure("SUPERSEDED", ErrorCategory.CONFLICT)


class ConnectorError(ValueError):
    def __init__(self, errors: list[str]):
        super().__init__("; ".join(errors))
        self.errors = errors


def _error_list(exc: ValidationError) -> list[dict[str, str]]:
    return [
        {"field": ".".join(str(part) for part in error["loc"]), "message": error["msg"]}
        for error in exc.errors()
    ]


# ----------------------------------------------------------------------------- authoring


# Every function here that changes a flow records who did it (``audit.record_change``).

SETTINGS = ("name", "description", "enabled", "run_permission")


def _settings_hash(flow: Flow) -> str:
    """The runtime counts only if it is not ``postgres``, so that the hashes from before there was
    a choice still hold."""
    settings = {name: getattr(flow, name) for name in SETTINGS}
    if flow.runtime != conf.POSTGRES_RUNTIME:
        settings["runtime"] = flow.runtime
    return _canonical_hash(settings)


def create_flow(
    scope: str,
    slug: str,
    *,
    name: str = "",
    description: str = "",
    run_permission: str = "",
    principal: Principal = SYSTEM,
) -> Flow:
    with transaction.atomic():
        flow = Flow.objects.create(
            scope=scope,
            slug=slug,
            name=name,
            description=description,
            run_permission=run_permission,
        )
        audit.record_change(
            flow,
            FlowChangeAction.CREATE,
            principal=principal,
            before="",
            after=_settings_hash(flow),
        )
    return flow


def set_enabled(
    flow: Flow, enabled: bool, *, principal: Principal = SYSTEM, reason: str = ""
) -> Flow:
    """Allow or refuse new runs. Runs that have started go on."""
    action = FlowChangeAction.ENABLE if enabled else FlowChangeAction.DISABLE
    return _change_flow(flow, action, {"enabled": enabled}, principal, reason)


def save_settings(
    flow: Flow,
    *,
    name: str | None = None,
    description: str | None = None,
    run_permission: str | None = None,
    runtime: str | None = None,
    principal: Principal = SYSTEM,
    reason: str = "",
) -> Flow:
    """Change the settings that are given. ``None`` leaves one as it is.

    ``runtime`` is where new asynchronous runs are executed. Runs that have started stay where
    they are. Raises ``InvalidInput`` with every reason why the live version cannot run there."""
    given = {
        "name": name,
        "description": description,
        "run_permission": run_permission,
        "runtime": runtime,
    }
    changes = {field: value for field, value in given.items() if value is not None}
    return _change_flow(flow, FlowChangeAction.SETTINGS, changes, principal, reason)


def _change_flow(
    flow: Flow,
    action: FlowChangeAction,
    changes: dict[str, Any],
    principal: Principal,
    reason: str,
) -> Flow:
    with transaction.atomic():
        locked = lock_flow(flow)
        before = _settings_hash(locked)
        reasons = why_not_on(locked, changes.get("runtime", locked.runtime))
        if reasons:
            raise InvalidInput([{"field": "runtime", "message": reason} for reason in reasons])
        for field, value in changes.items():
            setattr(locked, field, value)
        after = _settings_hash(locked)
        if after != before:
            locked.save(update_fields=tuple(changes))
            audit.record_change(
                locked, action, principal=principal, before=before, after=after, reason=reason
            )
    return locked


def why_not_on(flow: Flow, runtime: str) -> list[str]:
    """Why the flow cannot change to this runtime. Its drafts are checked when they go live."""
    if runtime == flow.runtime:
        return []
    if flow.active_version is None:
        return runtimes.why_not(runtime, None)
    definition, errors = read_definition(flow.active_version.definition)
    return errors or runtimes.why_not(runtime, definition)


def create_draft(
    flow: Flow,
    definition: dict[str, Any],
    layout: dict[str, Any] | None = None,
    *,
    principal: Principal = SYSTEM,
) -> FlowVersion:
    """Store a new draft. Drafts may be incomplete: submitting and publishing check them."""
    with transaction.atomic():
        return _add_draft(lock_flow(flow), definition, layout or {}, principal)


def save_draft(
    flow: Flow,
    definition: dict[str, Any],
    layout: dict[str, Any] | None = None,
    *,
    principal: Principal = SYSTEM,
) -> FlowVersion:
    """Overwrite the newest draft of the flow, or store the first one. If it was submitted, it
    becomes a draft again."""
    with transaction.atomic():
        locked = lock_flow(flow)
        draft = lifecycle.newest_open(locked)
        if draft is None:
            return _add_draft(locked, definition, layout or {}, principal)
        return _overwrite(locked, draft, definition, layout or {}, principal)


def edit_draft(
    version: FlowVersion,
    definition: dict[str, Any],
    layout: dict[str, Any] | None = None,
    *,
    principal: Principal = SYSTEM,
) -> FlowVersion:
    """Overwrite this draft. If it was submitted, it becomes a draft again."""
    with transaction.atomic():
        locked = lock_flow(version.flow)
        draft = locked.versions.get(pk=version.pk)
        if draft.status not in OPEN_VERSION_STATUSES:
            raise ImmutableVersionError("Only a draft can be edited.")
        return _overwrite(locked, draft, definition, layout or {}, principal)


def _add_draft(
    flow: Flow, definition: dict[str, Any], layout: dict[str, Any], principal: Principal
) -> FlowVersion:
    latest = flow.versions.order_by("-number").values_list("number", flat=True).first()
    draft = FlowVersion(flow=flow, number=(latest or 0) + 1)
    return _write_draft(flow, draft, definition, layout, principal)


def _overwrite(
    flow: Flow,
    draft: FlowVersion,
    definition: dict[str, Any],
    layout: dict[str, Any],
    principal: Principal,
) -> FlowVersion:
    before = _draft_hashes(draft)
    if before == (_canonical_hash(definition), _canonical_hash(layout)):
        return draft
    reopened = lifecycle.reopen(draft)
    return _write_draft(
        flow, draft, definition, layout, principal, before=before, reopened=reopened
    )


def _write_draft(
    flow: Flow,
    draft: FlowVersion,
    definition: dict[str, Any],
    layout: dict[str, Any],
    principal: Principal,
    before: tuple[str, str] = ("", ""),
    reopened: bool = False,
) -> FlowVersion:
    """Postgres can store a number in another form than it was sent in, so the hashes are taken
    of what it stored. Otherwise the next edit would start from another hash."""
    draft.definition = definition
    draft.layout = layout
    draft.save(update_fields=None if draft.pk is None else ("definition", "layout"))
    draft.refresh_from_db(fields=("definition", "layout"))
    after = _draft_hashes(draft)
    if reopened or after != before:
        lifecycle.remember_editor(draft, principal)
        audit.record_change(
            flow,
            FlowChangeAction.EDIT,
            principal=principal,
            version=draft,
            before=before[0],
            after=after[0],
        )
    return draft


def _draft_hashes(draft: FlowVersion) -> tuple[str, str]:
    return _canonical_hash(draft.definition), _canonical_hash(draft.layout)


def publish_version(
    version: FlowVersion, *, acknowledge_breaking: bool = False, principal: Principal = SYSTEM
) -> FlowVersion:
    """Validate a draft and make it the active version. Publishing the active version again
    changes nothing, unless this release reads its definition differently.

    A draft or a submission is refused with ``ApprovalRequired`` while ``REQUIRE_APPROVAL`` is on:
    ``lifecycle.approve`` publishes it. A version that was live before can go live again if
    ``lifecycle.has_valid_approval``.

    What is published is what the database has. Raises ``VersionChanged`` if somebody edited or
    submitted the version after ``version`` was read, ``PublishError`` for an invalid definition,
    and ``BreakingChangeError`` when the contract changes incompatibly and
    ``acknowledge_breaking`` is False.
    """
    with transaction.atomic():
        locked = lock_flow(version.flow)
        stored = locked.versions.get(pk=version.pk)
        basis = lifecycle.basis_without_approver(stored)
        _refuse_if_changed(version, stored)
        version.refresh_from_db()
        lifecycle.put_live(
            locked,
            version,
            basis=basis,
            principal=principal,
            acknowledge_breaking=acknowledge_breaking,
        )
    return version


def _refuse_if_changed(version: FlowVersion, stored: FlowVersion) -> None:
    """The caller decided to publish what it has read, and nothing else.

    If only the defaults were written out meanwhile, or a draft got its number, somebody
    submitted or published the same content. That is no reason to refuse."""
    is_draft = version.status == VersionStatus.DRAFT
    same_number = is_draft or stored.semantics_version == version.semantics_version
    if same_number and _written_out(stored.definition) == _written_out(version.definition):
        return
    if stored.status not in OPEN_VERSION_STATUSES:
        raise ImmutableVersionError("Only a draft can be edited.")
    raise VersionChanged(f"Version {stored.number} was changed meanwhile. Read it again.")


def _written_out(definition: dict[str, Any]) -> dict[str, Any]:
    """With all defaults. A draft that cannot be read stays as it is."""
    try:
        return parse_definition(definition).model_dump(mode="json", by_alias=True)
    except ValidationError:
        return definition


def save_connector(
    scope: str,
    name: str,
    *,
    base_url: str,
    allowed_methods: list[str],
    allowed_path_prefixes: list[str],
    auth_profiles: dict[str, dict[str, Any]] | None = None,
    **options: Any,
) -> FlowConnector:
    """Create or update a connector. Auth profiles and their secret references are checked."""
    profiles = auth_profiles or {}
    errors: list[str] = []
    for profile_name, raw in profiles.items():
        try:
            parsed = auth_module.parse_profile(raw)
        except ValueError as exc:
            errors.append(f"{profile_name}: {exc}")
            continue
        for key, ref in parsed.model_dump().items():
            if (key.endswith("_ref") or key == "secret") and not secret_exists(scope, ref):
                errors.append(f"{profile_name}: secret not found for {key}")
    if errors:
        raise ConnectorError(errors)
    connector, _ = FlowConnector.objects.update_or_create(
        scope=scope,
        name=name,
        defaults={
            "base_url": base_url,
            "allowed_methods": [method.upper() for method in allowed_methods],
            "allowed_path_prefixes": allowed_path_prefixes,
            "auth_profiles": profiles,
            **options,
        },
    )
    return connector


# ----------------------------------------------------------------------------- running


def _validate_input(definition: FlowDefinition, raw: dict[str, Any]) -> dict[str, Any]:
    model = compile_input_model(definition.input.fields)
    try:
        return model.model_validate(raw).model_dump(mode="json")
    except ValidationError as exc:
        raise InvalidInput(_error_list(exc)) from exc


def start_run(
    scope: str,
    slug: str,
    input: dict[str, Any],  # noqa: A002
    *,
    principal: Principal,
    mode: str = "auto",
    idempotency_key: str | None = None,
    contract_major: int | None = None,
    trace_id: str = "",
    traceparent: str = "",
    trigger_kind: str = "API",
) -> FlowRun:
    """Start a run. Sync mode executes inline; async returns a pending run.

    A valid W3C ``traceparent`` sets the trace id and the parent span. Otherwise ``trace_id``
    (or the configured provider) is used when it is a 32-hex id; any other value is kept as
    ``request_ref`` and a new trace id is created."""
    if mode not in MODES:
        raise InvalidMode(f"Unknown mode: {mode}")
    flow = Flow.objects.select_related("active_version").filter(scope=scope, slug=slug).first()
    if flow is None:
        raise FlowNotFound(f"Flow not found: {slug}")
    version = flow.active_version
    if not flow.enabled or version is None:
        raise FlowInactive(f"Flow is not active: {slug}")
    if not principal.has(flow.run_permission):
        raise PermissionDenied("Permission denied.")
    if contract_major is not None and contract_major != version.contract_major:
        raise ContractMismatch(
            f"Flow contract is major {version.contract_major}, caller expects {contract_major}"
        )
    if mode == "sync" and version.requires_async:
        raise InvalidMode("This flow waits, calls out or fans out and cannot run synchronously.")
    definition = parse_definition(version.definition)
    clean_input = _validate_input(definition, input)
    input_hash = _canonical_hash(clean_input)

    existing = _started_by(flow, idempotency_key)
    if existing is not None:
        return _same_request(existing, input_hash, principal)

    run_inline = mode == "sync" or (mode == "auto" and not version.requires_async)
    if not run_inline:
        _admit(scope)
    trace, parent_span, request_ref = _resolve_trace(traceparent, trace_id)
    now = clock.now()
    correlation = _correlation(definition, clean_input)
    try:
        with transaction.atomic():
            place = concurrency.NO_KEY
            if definition.concurrency != "allow":
                concurrency.lock_key(scope, flow.pk, correlation)
                existing = _started_by(flow, idempotency_key)
                if existing is not None:
                    return _same_request(existing, input_hash, principal)
                if definition.concurrency == "latest":
                    for older in concurrency.waiting_runs(flow.pk, correlation):
                        finalize.end_waiting_run(older, SUPERSEDED)
                place = concurrency.enter(definition.concurrency, flow.pk, correlation)
            run = FlowRun.objects.create(
                flow=flow,
                version=version,
                semantics_version=version.semantics_version,
                scope=scope,
                runtime=conf.POSTGRES_RUNTIME if run_inline else flow.runtime,
                current_step=definition.start,
                input=clean_input,
                input_hash=input_hash,
                idempotency_key=idempotency_key or None,
                correlation_key=correlation,
                status=place.status,
                key_state=place.key_state,
                key_position=place.position,
                trace_id=trace,
                parent_span_id=parent_span,
                request_ref=request_ref,
                requested_by_kind=principal.kind,
                requested_by_id=principal.id,
                principal_permissions=sorted(principal.permissions),
                trigger_kind=trigger_kind,
                deadline_at=now + timedelta(seconds=definition.limits.deadline_seconds),
            )
    except IntegrityError:
        existing = _started_by(flow, idempotency_key)
        if existing is None:
            raise
        return _same_request(existing, input_hash, principal)

    if run_inline:
        advance_run(run.pk)
        return FlowRun.objects.get(pk=run.pk)
    if place.status == RunStatus.PENDING:
        hand_over(Message.START, run)
    return run


def _started_by(flow: Flow, idempotency_key: str | None) -> FlowRun | None:
    if not idempotency_key:
        return None
    return FlowRun.objects.filter(flow=flow, idempotency_key=idempotency_key).first()


def _correlation(definition: FlowDefinition, clean_input: dict[str, Any]) -> str:
    """The record that the run is about, or "". It must be usable as a key if the flow limits
    the runs of a record: a key that is empty or cut off would stand for several records."""
    if not definition.correlation:
        return ""
    found = resolve_path(definition.correlation, {"input": clean_input, "vars": {}})
    correlation = "" if found is MISSING or found is None else str(found)
    longest = FlowRun._meta.get_field("correlation_key").max_length
    if definition.concurrency == "allow" or 0 < len(correlation) <= longest:
        return correlation
    message = (
        f"Must have at most {longest} characters."
        if correlation
        else "Must not be empty: the flow allows one run at a time for each value."
    )
    field = definition.correlation.removeprefix("$.input.")
    raise InvalidInput([{"field": field, "message": message}])


def _admit(scope: str) -> None:
    """Refuse new asynchronous work of the scope if the host says so, or else while it already has
    too many runs waiting for a worker.

    The count stops at the limit, so it reads at most that many index entries. Concurrent
    starts can overshoot the limit slightly; it protects the database, it is not a quota."""
    admission = conf.get_hook("ADMISSION")
    if admission is not None:
        retry_after = admission(scope)
        if retry_after is not None:
            raise Overloaded(
                "Too many runs were started. Try again later.", retry_after=retry_after
            )
        return
    limit = conf.get("MAX_PENDING_RUNS_PER_SCOPE")
    if not limit:
        return
    pending = FlowRun.objects.filter(scope=scope, status=RunStatus.PENDING)[:limit].count()
    if pending >= limit:
        raise Overloaded(
            "Too many runs are waiting to be processed. Try again shortly.",
            retry_after=conf.get("RETRY_AFTER_SECONDS"),
        )


def _can_read_run(principal: Principal, run: FlowRun) -> bool:
    """The caller who started the run may read it, and so may authors and operators.

    The scope is not checked here: callers look the run up within the principal's scope."""
    started_it = bool(principal.id) and (principal.kind, principal.id) == (
        run.requested_by_kind,
        run.requested_by_id,
    )
    return (
        started_it
        or principal.has(conf.get("AUTHOR_PERMISSION"))
        or principal.has(conf.get("OPERATE_PERMISSION"))
    )


def get_run(scope: str, run_pk: Any, *, principal: Principal) -> FlowRun:
    """A run of the scope with its flow and version, for a caller who may read it."""
    run = FlowRun.objects.select_related("flow", "version").filter(pk=run_pk, scope=scope).first()
    if run is None:
        raise FlowNotFound("Run not found.")
    if not _can_read_run(principal, run):
        raise PermissionDenied("Permission denied.")
    return run


def cancel_run(scope: str, run_pk: Any, *, principal: Principal, reason: str = "") -> FlowRun:
    """Ask a run to stop. It fails with ``RUN_CANCELLED`` and its compensations run.

    On ``postgres``, a waiting or pending run is woken at once. A run a worker holds stops at the
    next point where the worker hands the run back (a wait, a retry delay or the time budget); a
    step already in flight finishes first. Any other runtime is told after the commit. A run also
    stops right before a step marked ``no_return``. From the moment such a step may have happened,
    a cancel is refused. A run that waits for its key ends here. Cancelling twice is accepted and
    recorded once per call, until the run has ended."""
    if not principal.has(conf.get("OPERATE_PERMISSION")):
        raise PermissionDenied("Permission denied.")
    # A waiting run may get its key at any moment, but a run never goes back to waiting.
    run = (
        _cancel_started_run(scope, run_pk, principal, reason)
        or _cancel_waiting_run(scope, run_pk, principal, reason)
        or _cancel_started_run(scope, run_pk, principal, reason)
    )
    if run is None:
        raise FlowNotFound("Run not found.")
    run.refresh_from_db()
    return run


def _cancel_started_run(
    scope: str, run_pk: Any, principal: Principal, reason: str
) -> FlowRun | None:
    """None if there is no such run, or if it waits for its key. Such a run is not locked here,
    because its key comes before its row (see ``concurrency``)."""
    with transaction.atomic():
        runs = FlowRun.objects.filter(pk=run_pk, scope=scope).exclude(key_state=KeyState.WAITING)
        run = runs.select_for_update().first()
        if run is None:
            return None
        if run.status in TERMINAL_RUN_STATUSES:
            raise NotCancellable("The run has finished.")
        if no_return.passed(run, parse_definition(run.version.definition)):
            raise NotCancellable("The run has passed its point of no return.")
        if run.status == RunStatus.COMPENSATING:
            raise NotCancellable("The run is already being rolled back.")
        _record_control(run, ControlAction.CANCEL, principal, reason)
        fields: dict[str, Any] = {"cancel_requested": True, "runtime_queued_at": clock.now()}
        if run.runtime == conf.POSTGRES_RUNTIME and run.status in runtimes.WOKEN_BY_CANCEL:
            fields["resume_at"] = clock.now()
        FlowRun.objects.filter(pk=run.pk).update(**fields)
    hand_over(Message.CANCEL, run)
    return run


def _cancel_waiting_run(
    scope: str, run_pk: Any, principal: Principal, reason: str
) -> FlowRun | None:
    """None if there is no such run, or if it does not wait for its key any more."""
    found = FlowRun.objects.filter(pk=run_pk, scope=scope)
    key = found.values_list("flow_id", "correlation_key").first()
    if key is None:
        return None
    with transaction.atomic():
        concurrency.lock_key(scope, *key)
        run = found.filter(key_state=KeyState.WAITING).select_for_update().first()
        if run is None:
            # Gives the key back, also if the caller has a transaction open.
            transaction.set_rollback(True)
            return None
        _record_control(run, ControlAction.CANCEL, principal, reason)
        finalize.end_waiting_run(run, RUN_CANCELLED, cancel_requested=True)
    return run


def release_key(scope: str, run_pk: Any, *, principal: Principal, reason: str = "") -> FlowRun:
    """Let the next run work on the record of a run that ended and needs attention. The run
    itself stays as it is. If it does not hold its key any more, nothing changes."""
    if not principal.has(conf.get("OPERATE_PERMISSION")):
        raise PermissionDenied("Permission denied.")
    runs = FlowRun.objects.filter(pk=run_pk, scope=scope)
    with transaction.atomic():
        # A run that waits is not locked here, because its key comes before its row.
        run = runs.filter(status__in=TERMINAL_RUN_STATUSES).select_for_update().first()
        if run is None:
            if runs.exists():
                raise KeyNotReleasable("The run has not finished.")
            raise FlowNotFound("Run not found.")
        if run.key_state == KeyState.HOLDING:
            _record_control(run, ControlAction.RELEASE_KEY, principal, reason)
            concurrency.give_up_key(run)
    return run


def _record_control(run: FlowRun, action: ControlAction, principal: Principal, reason: str) -> None:
    FlowControlEvent.objects.create(
        run_id=run.pk,
        action=action,
        actor_kind=principal.kind,
        actor_id=principal.id,
        reason=reason[:500],
        status_before=run.status,
        trace_id=run.trace_id,
    )


def _same_request(existing: FlowRun, input_hash: str, principal: Principal) -> FlowRun:
    """The run an idempotency key already started, for a caller who may read it.

    Anyone else gets one answer whatever their input, so it does not tell them what the
    other caller sent."""
    if not _can_read_run(principal, existing):
        raise IdempotencyConflict("The idempotency key was used by another caller.")
    if existing.input_hash != input_hash:
        raise IdempotencyConflict("The idempotency key was used with different input.")
    return existing


def _resolve_trace(traceparent: str, trace_id: str) -> tuple[str, str, str]:
    """Return ``(trace_id, parent_span_id, request_ref)`` for a new run."""
    parsed = tracing.parse_traceparent(traceparent)
    if parsed is not None:
        return parsed[0], parsed[1], trace_id[:200]
    if trace_id and tracing.is_trace_id(trace_id):
        return trace_id, "", ""
    provider = conf.get_hook("TRACE_ID_PROVIDER")
    provided = provider() if provider else ""
    if provided and tracing.is_trace_id(provided):
        return provided, "", trace_id[:200]
    return tracing.new_trace_id(), "", (trace_id or provided)[:200]


def send_signal(
    scope: str,
    run_pk: Any,
    name: str,
    payload: dict[str, Any],
    *,
    principal: Principal,
    dedupe_key: str | None = None,
) -> FlowSignal:
    """Deliver a signal. It is buffered, so it may arrive before the run reaches the wait.

    The permission and the payload are checked before the run's status, so those refusals do
    not show whether the run has finished. Only a permitted sender with a valid signal is told
    that it is too late."""
    run = FlowRun.objects.select_related("version").filter(pk=run_pk, scope=scope).first()
    if run is None:
        raise FlowNotFound("Run not found.")
    definition = parse_definition(run.version.definition)
    waits = [step for step in definition.steps.values() if isinstance(step, AwaitSignalStep)]
    step = next((step for step in waits if step.signal == name), None)
    if step is None:
        may_send_another = any(principal.has(wait.send_permission) for wait in waits)
        if not may_send_another and not _can_read_run(principal, run):
            raise PermissionDenied("Permission denied.")
        raise InvalidSignal(f"The flow does not wait for signal {name}.")
    if not principal.has(step.send_permission):
        raise PermissionDenied("Permission denied.")
    try:
        model = compile_input_model(step.payload.fields, "SignalPayload")
        clean = model.model_validate(payload).model_dump(mode="json")
    except ValidationError as exc:
        raise InvalidInput(_error_list(exc)) from exc
    if run.status in TERMINAL_RUN_STATUSES:
        raise InvalidSignal("The run has finished.")
    key = dedupe_key or uuid.uuid4().hex
    try:
        with transaction.atomic():
            signal = FlowSignal.objects.create(
                run=run,
                runtime=run.runtime,
                scope=run.scope,
                name=name,
                payload=clean,
                dedupe_key=key,
                sender_kind=principal.kind,
                sender_id=principal.id,
            )
    except IntegrityError:
        return FlowSignal.objects.get(run=run, name=name, dedupe_key=key)
    hand_over(Message.SIGNAL, signal)
    return signal
