"""Persistence. Every table is scoped by ``scope`` so one database can serve many tenants."""

import uuid

from django.db import models
from django.db.models import F, Q
from django.db.models.functions import Coalesce

from flow_common import conf
from flow_common.errors import ImmutableVersionError


class Flow(models.Model):
    scope = models.CharField(max_length=100, default="default")
    slug = models.SlugField(max_length=100)
    name = models.CharField(max_length=200, blank=True)
    description = models.TextField(blank=True)
    enabled = models.BooleanField(default=True)
    run_permission = models.CharField(max_length=100, blank=True, default="")
    # Where new asynchronous runs are executed. See ``runtime``. The defaults for runtimes are in
    # the database too, so that a row written by SQL, or by a process that leaves them out, gets the same value.
    runtime = models.CharField(
        max_length=conf.MAX_RUNTIME_LENGTH,
        default=conf.POSTGRES_RUNTIME,
        db_default=conf.POSTGRES_RUNTIME,
    )
    active_version = models.ForeignKey(
        "FlowVersion", null=True, blank=True, on_delete=models.SET_NULL, related_name="+"
    )
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        constraints = [models.UniqueConstraint(fields=["scope", "slug"], name="flow_scope_slug")]

    def __str__(self) -> str:
        return f"{self.scope}/{self.slug}"


class VersionStatus(models.TextChoices):
    """See ``flow_core.authoring.lifecycle`` for how a version gets from one to the next."""

    DRAFT = "DRAFT"
    SUBMITTED = "SUBMITTED"
    PUBLISHED = "PUBLISHED"
    ARCHIVED = "ARCHIVED"


# Not live yet, so they can still be edited. An edit makes a submitted version a draft again.
OPEN_VERSION_STATUSES = (VersionStatus.DRAFT, VersionStatus.SUBMITTED)


class FlowVersion(models.Model):
    FROZEN = ("definition", "semantics_version")

    # The audit names versions, so a flow that has one cannot be deleted. Disable it instead.
    flow = models.ForeignKey(Flow, on_delete=models.PROTECT, related_name="versions")
    number = models.PositiveIntegerField()
    status = models.CharField(
        max_length=10, choices=VersionStatus.choices, default=VersionStatus.DRAFT
    )
    definition = models.JSONField(default=dict)
    definition_hash = models.CharField(max_length=64, blank=True, default="")
    manifest = models.JSONField(default=dict, blank=True)
    layout = models.JSONField(default=dict, blank=True)
    contract_major = models.PositiveIntegerField(default=1)
    requires_async = models.BooleanField(default=False)
    # See flow_core.domain.semantics.versions. Set when the version is submitted or published.
    semantics_version = models.SmallIntegerField(default=1, db_default=1)
    # Of the submission that is open or was published. The defaults are in the database too,
    # so that a row written by SQL, or by a process that leaves them out, gets the same value.
    submitted_by_kind = models.CharField(max_length=20, blank=True, default="", db_default="")
    submitted_by_id = models.CharField(max_length=100, blank=True, default="", db_default="")
    submitted_at = models.DateTimeField(null=True, blank=True)
    published_at = models.DateTimeField(null=True, blank=True)
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        constraints = [
            models.UniqueConstraint(fields=["flow", "number"], name="flowversion_flow_number")
        ]

    def save(self, *args, **kwargs):
        if self.pk:
            previous = type(self).objects.filter(pk=self.pk).values(*self.FROZEN, "status").first()
            if (
                previous
                and previous["status"] != VersionStatus.DRAFT
                and any(previous[name] != getattr(self, name) for name in self.FROZEN)
            ):
                raise ImmutableVersionError("Only a draft can be edited.")
        super().save(*args, **kwargs)


class FlowDraftEditor(models.Model):
    """Someone who edited a version before it was published. They may not approve it (AD-23).

    The change history names them too. But it is an audit record: it is kept for a limited time
    and is not there to be asked by the engine. This list lives as long as the version."""

    version = models.ForeignKey(FlowVersion, on_delete=models.CASCADE, related_name="editors")
    editor_kind = models.CharField(max_length=20)
    editor_id = models.CharField(max_length=100, blank=True)

    class Meta:
        constraints = [
            models.UniqueConstraint(
                fields=["version", "editor_kind", "editor_id"], name="flowdrafteditor_once"
            )
        ]


class ApprovalBasis(models.TextChoices):
    """Why a version may be live."""

    # Only ``APPROVED`` may ever be shown as approved by a person.
    BEFORE_APPROVAL = "BEFORE_APPROVAL", "Went live without passing the engine"
    APPROVED = "APPROVED", "Approved by a second person"
    APPROVAL_OFF = "APPROVAL_OFF", "Published while approval was off"


class FlowApproval(models.Model):
    """Allows one version, with exactly this hash, to be live. At most one for each version.

    ``lifecycle.put_live`` writes it before the version goes live. A trigger on the flows writes
    one for a version that goes live without, for example through a SQL statement. Nobody approved
    such a version, so the database has the defaults."""

    version = models.OneToOneField(FlowVersion, on_delete=models.CASCADE, related_name="approval")
    definition_hash = models.CharField(max_length=64)
    basis = models.CharField(max_length=20, choices=ApprovalBasis.choices)
    approved_by_kind = models.CharField(max_length=20, blank=True, default="", db_default="")
    approved_by_id = models.CharField(max_length=100, blank=True, default="", db_default="")
    created_at = models.DateTimeField()

    class Meta:
        constraints = [
            models.CheckConstraint(condition=~Q(definition_hash=""), name="flowapproval_has_hash"),
            models.CheckConstraint(
                condition=(Q(basis=ApprovalBasis.APPROVED) & ~Q(approved_by_id=""))
                | (~Q(basis=ApprovalBasis.APPROVED) & Q(approved_by_id="")),
                name="flowapproval_names_approver",
            ),
        ]


class FlowConnector(models.Model):
    scope = models.CharField(max_length=100, default="default")
    name = models.SlugField(max_length=100)
    base_url = models.URLField(max_length=500)
    allowed_methods = models.JSONField(default=list)
    allowed_path_prefixes = models.JSONField(default=list)
    auth_profiles = models.JSONField(default=dict)
    require_auth = models.BooleanField(default=True)
    default_headers = models.JSONField(default=dict, blank=True)
    max_timeout_seconds = models.PositiveIntegerField(default=30)
    max_response_bytes = models.PositiveIntegerField(default=1_000_000)
    idempotency_header = models.CharField(max_length=64, blank=True, default="Idempotency-Key")
    enabled = models.BooleanField(default=True)

    class Meta:
        constraints = [
            models.UniqueConstraint(fields=["scope", "name"], name="flowconnector_scope_name")
        ]

    def __str__(self) -> str:
        return f"{self.scope}/{self.name}"


class FlowSecret(models.Model):
    """An encrypted value. It is written, never read back through any API."""

    scope = models.CharField(max_length=100, default="default")
    name = models.CharField(max_length=100)
    ciphertext = models.TextField()
    created_at = models.DateTimeField(auto_now_add=True)
    rotated_at = models.DateTimeField(null=True, blank=True)

    class Meta:
        constraints = [
            models.UniqueConstraint(fields=["scope", "name"], name="flowsecret_scope_name")
        ]

    def __str__(self) -> str:
        return f"{self.scope}/{self.name}"


class RunStatus(models.TextChoices):
    PENDING = "PENDING"
    # Waits for the run before it, see ``KeyState``. It is not due and no worker may have it. It is
    # a status of its own so that whatever looks for work or counts it need not know about keys.
    QUEUED = "QUEUED"
    RUNNING = "RUNNING"
    WAITING = "WAITING"
    FORKED = "FORKED"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    COMPENSATING = "COMPENSATING"
    COMPENSATED = "COMPENSATED"
    COMPENSATION_FAILED = "COMPENSATION_FAILED"


TERMINAL_RUN_STATUSES = (
    RunStatus.SUCCEEDED,
    RunStatus.FAILED,
    RunStatus.COMPENSATED,
    RunStatus.COMPENSATION_FAILED,
)


# A runtime knows a run in one of these, or should.
STARTED_RUN_STATUSES = (
    RunStatus.PENDING,
    RunStatus.RUNNING,
    RunStatus.WAITING,
    RunStatus.FORKED,
    RunStatus.COMPENSATING,
)


class JoinState(models.TextChoices):
    NONE = "NONE"
    OPEN = "OPEN"
    CLOSED = "CLOSED"


class KeyState(models.TextChoices):
    """What a run has to do with the correlation key of its flow. See ``engine/concurrency.py``."""

    NONE = "", "None"
    HOLDING = "HOLDING"
    WAITING = "WAITING"  # always together with ``RunStatus.QUEUED``


DUE_RESUME_RUN_STATUSES = ("PENDING", "WAITING", "FORKED", "COMPENSATING")
DUE_DEADLINE_RUN_STATUSES = ("WAITING", "FORKED")
DUE_HEARTBEAT_RUN_STATUSES = ("RUNNING", "COMPENSATING")


class FlowRun(models.Model):
    id = models.UUIDField(primary_key=True, default=uuid.uuid4, editable=False)
    flow = models.ForeignKey(Flow, on_delete=models.PROTECT, related_name="runs")
    version = models.ForeignKey(FlowVersion, on_delete=models.PROTECT, related_name="runs")
    semantics_version = models.SmallIntegerField(default=1, db_default=1)
    scope = models.CharField(max_length=100)
    # Set at the start and never changed (AD-2). The next five are only used by a runtime other
    # than ``postgres``.
    runtime = models.CharField(
        max_length=conf.MAX_RUNTIME_LENGTH,
        default=conf.POSTGRES_RUNTIME,
        db_default=conf.POSTGRES_RUNTIME,
    )
    # When the runtime accepted the start, and the cancel. See ``engine/delivery.py``.
    runtime_ack_at = models.DateTimeField(null=True, blank=True)
    cancel_ack_at = models.DateTimeField(null=True, blank=True)
    # The place of the run among those that the sweeper tells the runtime about, if it is not
    # ``created_at``. In the future while a sweeper works on the run, or after an error.
    runtime_queued_at = models.DateTimeField(null=True, blank=True)
    # What the runtime calls the execution that owns the run. Empty until that has begun.
    runtime_run_id = models.CharField(max_length=64, blank=True, default="", db_default="")
    status = models.CharField(max_length=20, choices=RunStatus.choices, default=RunStatus.PENDING)
    outcome = models.CharField(max_length=64, blank=True, default="")
    current_step = models.CharField(max_length=64)
    step_attempt = models.PositiveIntegerField(default=1)
    input = models.JSONField(default=dict)
    vars = models.JSONField(default=dict)
    output = models.JSONField(default=dict)
    error_code = models.CharField(max_length=100, blank=True, default="")
    error_category = models.CharField(max_length=20, blank=True, default="")
    failed_step = models.CharField(max_length=64, blank=True, default="")
    resume_at = models.DateTimeField(null=True, blank=True)
    wait_deadline = models.DateTimeField(null=True, blank=True)
    awaiting_signal = models.CharField(max_length=64, blank=True, default="")
    heartbeat_at = models.DateTimeField(null=True, blank=True)
    claim_epoch = models.PositiveIntegerField(default=0)
    requeues = models.PositiveIntegerField(default=0)
    deadline_at = models.DateTimeField()
    join_state = models.CharField(max_length=6, choices=JoinState.choices, default=JoinState.NONE)
    join_deadline = models.DateTimeField(null=True, blank=True)
    idempotency_key = models.CharField(max_length=200, null=True, blank=True)
    input_hash = models.CharField(max_length=64, blank=True, default="")
    correlation_key = models.CharField(max_length=200, blank=True, default="", db_index=True)
    # The default is in the database too, so that a row written by SQL, or by a process that leaves them out, gets the same value.
    key_state = models.CharField(
        max_length=7, choices=KeyState.choices, blank=True, default=KeyState.NONE, db_default=""
    )
    # The place of a waiting run in the queue. Not a time: the clocks of two machines differ.
    key_position = models.IntegerField(null=True, blank=True)
    trace_id = models.CharField(max_length=64, blank=True, default="")
    parent_span_id = models.CharField(max_length=16, blank=True, default="")
    request_ref = models.CharField(max_length=200, blank=True, default="")
    requested_by_kind = models.CharField(max_length=20, blank=True, default="")
    requested_by_id = models.CharField(max_length=100, blank=True, default="")
    principal_permissions = models.JSONField(default=list)
    trigger_kind = models.CharField(max_length=20, default="API")
    parent_run = models.ForeignKey(
        "self", null=True, blank=True, on_delete=models.SET_NULL, related_name="detached_runs"
    )
    detached_step = models.CharField(max_length=64, blank=True, default="")
    replay_of = models.ForeignKey(
        "self", null=True, blank=True, on_delete=models.SET_NULL, related_name="replays"
    )
    cancel_requested = models.BooleanField(default=False)
    # The engine stopped where only a person can go on. Never cleared by the engine. The default
    # is in the database too, so that a row written by SQL gets the same value.
    needs_attention = models.BooleanField(default=False, db_default=False)
    created_at = models.DateTimeField(auto_now_add=True)
    finished_at = models.DateTimeField(null=True, blank=True)

    class Meta:
        constraints = [
            models.UniqueConstraint(
                fields=["flow", "idempotency_key"],
                condition=Q(idempotency_key__isnull=False),
                name="flowrun_flow_idempotency_key",
            ),
            models.UniqueConstraint(
                fields=["flow", "correlation_key"],
                condition=Q(key_state="HOLDING"),
                name="flowrun_key_holder",
            ),
        ]
        indexes = [
            models.Index(fields=["flow", "created_at"], name="flowrun_flow_created"),
            models.Index(fields=["scope", "-created_at"], name="flowrun_scope_created"),
            models.Index(
                F("resume_at").asc(nulls_first=True),
                name="flowrun_due_resume",
                condition=Q(status__in=DUE_RESUME_RUN_STATUSES),
            ),
            models.Index(
                fields=["deadline_at"],
                name="flowrun_due_deadline",
                condition=Q(status__in=DUE_DEADLINE_RUN_STATUSES),
            ),
            models.Index(
                fields=["heartbeat_at"],
                name="flowrun_due_heartbeat",
                condition=Q(status__in=DUE_HEARTBEAT_RUN_STATUSES, resume_at__isnull=True),
            ),
            # The same three for the runner of this release, which leaves out what waits for another
            # runtime. The three above come from the engine this project was copied from. TMP-12
            # drops all six with the runner.
            models.Index(
                F("resume_at").asc(nulls_first=True),
                name="flowrun_postgres_resume",
                condition=Q(status__in=DUE_RESUME_RUN_STATUSES, runtime=conf.POSTGRES_RUNTIME),
            ),
            models.Index(
                fields=["deadline_at"],
                name="flowrun_postgres_deadline",
                condition=Q(status__in=DUE_DEADLINE_RUN_STATUSES, runtime=conf.POSTGRES_RUNTIME),
            ),
            models.Index(
                fields=["heartbeat_at"],
                name="flowrun_postgres_heartbeat",
                condition=Q(
                    status__in=DUE_HEARTBEAT_RUN_STATUSES,
                    resume_at__isnull=True,
                    runtime=conf.POSTGRES_RUNTIME,
                ),
            ),
            # For the sweeper of the other runtimes: what they were not told, and which runs it has not
            # seen there for the longest time.
            models.Index(
                F("runtime"),
                F("scope"),
                Coalesce("runtime_queued_at", "created_at"),
                name="flowrun_remote_untold",
                condition=~Q(runtime=conf.POSTGRES_RUNTIME)
                & Q(status__in=STARTED_RUN_STATUSES)
                & (
                    Q(runtime_ack_at__isnull=True)
                    | Q(cancel_requested=True, cancel_ack_at__isnull=True)
                ),
            ),
            models.Index(
                F("runtime"),
                Coalesce("heartbeat_at", "runtime_ack_at"),
                name="flowrun_remote_seen",
                condition=~Q(runtime=conf.POSTGRES_RUNTIME)
                & Q(status__in=STARTED_RUN_STATUSES, runtime_ack_at__isnull=False),
            ),
            models.Index(
                fields=["scope"],
                name="flowrun_scope_pending",
                condition=Q(status="PENDING"),
            ),
            models.Index(
                fields=["flow", "correlation_key", "key_position"],
                name="flowrun_key_waiting",
                condition=Q(key_state="WAITING"),
            ),
            models.Index(
                fields=["trace_id"],
                name="flowrun_trace",
                condition=~Q(trace_id=""),
            ),
        ]

    def __str__(self) -> str:
        return f"{self.flow_id}:{self.pk}"


class BranchStatus(models.TextChoices):
    HELD = "HELD"
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    WAITING = "WAITING"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"


TERMINAL_BRANCH_STATUSES = (
    BranchStatus.SUCCEEDED,
    BranchStatus.FAILED,
    BranchStatus.CANCELLED,
)


class FlowBranchRun(models.Model):
    id = models.UUIDField(primary_key=True, default=uuid.uuid4, editable=False)
    run = models.ForeignKey(FlowRun, on_delete=models.CASCADE, related_name="branches")
    step_key = models.CharField(max_length=64)
    branch_key = models.CharField(max_length=100)
    item_index = models.PositiveIntegerField(null=True, blank=True)
    status = models.CharField(
        max_length=10, choices=BranchStatus.choices, default=BranchStatus.PENDING
    )
    current_step = models.CharField(max_length=64)
    step_attempt = models.PositiveIntegerField(default=1)
    vars = models.JSONField(default=dict)
    error_code = models.CharField(max_length=100, blank=True, default="")
    resume_at = models.DateTimeField(null=True, blank=True)
    wait_deadline = models.DateTimeField(null=True, blank=True)
    heartbeat_at = models.DateTimeField(null=True, blank=True)
    claim_epoch = models.PositiveIntegerField(default=0)
    requeues = models.PositiveIntegerField(default=0)
    cancel_requested = models.BooleanField(default=False)
    finished_at = models.DateTimeField(null=True, blank=True)

    class Meta:
        constraints = [
            models.UniqueConstraint(
                fields=["run", "step_key", "branch_key"], name="flowbranch_run_step_branch"
            )
        ]
        indexes = [
            models.Index(
                F("resume_at").asc(nulls_first=True),
                name="flowbranch_due_resume",
                condition=Q(status__in=("PENDING", "WAITING")),
            ),
            models.Index(
                fields=["heartbeat_at"],
                name="flowbranch_due_heartbeat",
                condition=Q(status="RUNNING"),
            ),
        ]


class StepKind(models.TextChoices):
    FORWARD = "FORWARD"
    COMPENSATION = "COMPENSATION"
    # The question before an undo: did the request take effect?
    CONFIRM = "CONFIRM"


class StepStatus(models.TextChoices):
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    RETRYING = "RETRYING"
    FORKED = "FORKED"
    TIMED_OUT = "TIMED_OUT"
    # An undo that was not needed: the service says that there is nothing to undo.
    SKIPPED = "SKIPPED"


class FlowStepRun(models.Model):
    """One row per attempt. Request and response bodies are never stored."""

    run = models.ForeignKey(FlowRun, on_delete=models.CASCADE, related_name="steps")
    branch_key = models.CharField(max_length=100, blank=True, default="")
    step_key = models.CharField(max_length=64)
    kind = models.CharField(max_length=12, choices=StepKind.choices, default=StepKind.FORWARD)
    attempt = models.PositiveIntegerField(default=1)
    status = models.CharField(max_length=10, choices=StepStatus.choices)
    error_category = models.CharField(max_length=20, blank=True, default="")
    error_code = models.CharField(max_length=100, blank=True, default="")
    http_status = models.PositiveIntegerField(null=True, blank=True)
    duration_ms = models.PositiveIntegerField(default=0)
    retry_delay_ms = models.PositiveIntegerField(null=True, blank=True)
    next_step_key = models.CharField(max_length=64, blank=True, default="")
    # Of a decision: the case that held, from 0 (None is the default), and what each check gave.
    # See ``semantics.steps.Decision``.
    case = models.PositiveIntegerField(null=True, blank=True)
    checks = models.TextField(blank=True, default="", db_default="")
    started_at = models.DateTimeField(null=True, blank=True)
    claimed_by = models.CharField(max_length=16, blank=True, default="")
    # Of a step with an effect: the build that ran it. Empty for any other step.
    build_id = models.CharField(
        max_length=conf.MAX_BUILD_ID_LENGTH, blank=True, default="", db_default=""
    )
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        constraints = [
            models.UniqueConstraint(
                fields=["run", "branch_key", "step_key", "kind", "attempt"],
                name="flowstep_run_branch_step_kind_attempt",
            )
        ]
        ordering = ["pk"]


class ReceiptState(models.TextChoices):
    SENT = "SENT", "Sent, no answer recorded yet"
    DONE = "DONE", "Done"
    UNKNOWN = "UNKNOWN", "May have taken effect"
    VOID = "VOID", "Certainly had no effect"
    # Written in the place of a worker that was lost, so that it cannot act any more.
    ABANDONED = "ABANDONED", "Had no effect and must not have one"


WITHOUT_EFFECT_RECEIPT_STATES = (ReceiptState.VOID, ReceiptState.ABANDONED)


class StepReceipt(models.Model):
    """Written before a request that can change something is sent. See ``engine/receipts.py``.

    A runtime that has no step rows also writes one with each effect in the database, and one with
    each effect that undoes a step. The runner of this package writes only ``FORWARD`` ones."""

    run = models.ForeignKey(FlowRun, on_delete=models.CASCADE, related_name="receipts")
    branch_key = models.CharField(max_length=100, blank=True, default="")
    step_key = models.CharField(max_length=64)
    kind = models.CharField(
        max_length=12,
        choices=StepKind.choices,
        default=StepKind.FORWARD,
        db_default=StepKind.FORWARD,
    )
    attempt = models.PositiveIntegerField(default=1)
    state = models.CharField(max_length=10, choices=ReceiptState.choices)
    saved = models.JSONField(default=dict)
    # The build that sent the request last.
    build_id = models.CharField(
        max_length=conf.MAX_BUILD_ID_LENGTH, blank=True, default="", db_default=""
    )
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        constraints = [
            models.UniqueConstraint(
                fields=["run", "branch_key", "step_key", "kind", "attempt"],
                name="stepreceipt_run_branch_step_kind_attempt",
            )
        ]


class RuntimeOutage(models.Model):
    """A time in which a runtime did not answer. Limits of its runs are extended by it (AD-35)."""

    runtime = models.CharField(max_length=conf.MAX_RUNTIME_LENGTH)
    started_at = models.DateTimeField()
    # Empty while it lasts.
    ended_at = models.DateTimeField(null=True, blank=True)

    class Meta:
        constraints = [
            # Many processes notice an outage at once. It is still one row.
            models.UniqueConstraint(
                fields=["runtime"],
                condition=Q(ended_at__isnull=True),
                name="runtimeoutage_one_open",
            )
        ]


class RuntimeBudget(models.Model):
    """How much one kind of work all sweepers together have done for a runtime, as a time: until
    then the allowed rate is used up."""

    runtime = models.CharField(max_length=conf.MAX_RUNTIME_LENGTH)
    work = models.CharField(max_length=20)
    used_until = models.DateTimeField()

    class Meta:
        constraints = [
            models.UniqueConstraint(fields=["runtime", "work"], name="runtimebudget_runtime_work")
        ]


class FlowSignal(models.Model):
    run = models.ForeignKey(FlowRun, on_delete=models.CASCADE, related_name="signals")
    # Copies from the run, so that the index of what a runtime was not told can hold them.
    runtime = models.CharField(
        max_length=conf.MAX_RUNTIME_LENGTH,
        default=conf.POSTGRES_RUNTIME,
        db_default=conf.POSTGRES_RUNTIME,
    )
    scope = models.CharField(max_length=100, default="", db_default="")
    name = models.CharField(max_length=64)
    payload = models.JSONField(default=dict)
    dedupe_key = models.CharField(max_length=200)
    sender_kind = models.CharField(max_length=20, blank=True, default="")
    sender_id = models.CharField(max_length=100, blank=True, default="")
    received_at = models.DateTimeField(auto_now_add=True)
    consumed_at = models.DateTimeField(null=True, blank=True)
    # When the runtime of the run accepted it. Stays empty on ``postgres``, which reads this row.
    runtime_ack_at = models.DateTimeField(null=True, blank=True)
    # As in ``FlowRun``, if it is not ``received_at``.
    runtime_queued_at = models.DateTimeField(null=True, blank=True)

    class Meta:
        constraints = [
            models.UniqueConstraint(
                fields=["run", "name", "dedupe_key"], name="flowsignal_run_name_dedupe"
            )
        ]
        indexes = [
            models.Index(
                F("runtime"),
                F("scope"),
                Coalesce("runtime_queued_at", "received_at"),
                name="flowsignal_remote_untold",
                condition=~Q(runtime=conf.POSTGRES_RUNTIME) & Q(runtime_ack_at__isnull=True),
            ),
        ]


class ControlAction(models.TextChoices):
    CANCEL = "CANCEL"
    RELEASE_KEY = "RELEASE"


class FlowControlEvent(models.Model):
    """Append-only record of what an operator did to a run, who did it and why.

    Rows are only ever inserted. The actor is stored as a reference, never as a name or email.
    It outlives the run, so the run is a plain id and no foreign key."""

    run_id = models.UUIDField()
    action = models.CharField(max_length=10, choices=ControlAction.choices)
    actor_kind = models.CharField(max_length=20, blank=True, default="")
    actor_id = models.CharField(max_length=100, blank=True, default="")
    reason = models.CharField(max_length=500, blank=True, default="")
    status_before = models.CharField(max_length=20)
    trace_id = models.CharField(max_length=64, blank=True, default="")
    created_at = models.DateTimeField(auto_now_add=True)
    # Set by a trigger when the row is inserted, whatever is given. See ``anchors``.
    transaction_id = models.BigIntegerField(db_default=0, editable=False)
    transaction_started_at = models.DateTimeField(null=True, editable=False)

    class Meta:
        indexes = [
            models.Index(fields=["run_id", "created_at"], name="flowcontrol_run_created"),
            models.Index(fields=["transaction_id"], name="flowcontrol_transaction"),
        ]


class FlowChangeAction(models.TextChoices):
    CREATE = "CREATE"
    EDIT = "EDIT"
    SUBMIT = "SUBMIT"
    REJECT = "REJECT"
    PUBLISH = "PUBLISH"
    RESTORE = "RESTORE"
    ENABLE = "ENABLE"
    DISABLE = "DISABLE"
    SETTINGS = "SETTINGS"


class FlowChangeEvent(models.Model):
    """Append-only record of who changed a flow, and when. See ``audit.record_change``.

    An event that names a version has the hashes of the definition of that version. Any other
    has the hashes of the settings of the flow. Empty before means that there was none. It
    outlives the flow, so it holds plain ids and no foreign keys."""

    scope = models.CharField(max_length=100)
    flow_id = models.BigIntegerField()
    flow_slug = models.CharField(max_length=100)
    version_id = models.BigIntegerField(null=True)
    version_number = models.PositiveIntegerField(null=True)
    action = models.CharField(max_length=20, choices=FlowChangeAction.choices)
    hash_before = models.CharField(max_length=64, blank=True)
    hash_after = models.CharField(max_length=64)
    actor_kind = models.CharField(max_length=20)
    actor_id = models.CharField(max_length=100, blank=True)
    reason = models.CharField(max_length=500, blank=True)
    created_at = models.DateTimeField()
    # Set by a trigger when the row is inserted, whatever is given. See ``anchors``.
    transaction_id = models.BigIntegerField(db_default=0, editable=False)
    transaction_started_at = models.DateTimeField(null=True, editable=False)

    class Meta:
        indexes = [
            models.Index(fields=["scope", "flow_slug", "id"], name="flowchange_scope_flow"),
            models.Index(fields=["transaction_id"], name="flowchange_transaction"),
        ]


class FlowAudit(models.Model):
    """One row for each finished run, written in the transaction that ends it. See ``audit``.

    It outlives the run and its flow, so it holds plain ids and no foreign keys. The table is
    partitioned by the month of ``finished_at`` (UTC). Postgres wants that column in the primary
    key, which is ``(run_id, finished_at)`` there; a run ends once, so its id is enough here."""

    run_id = models.UUIDField(primary_key=True)
    finished_at = models.DateTimeField()
    started_at = models.DateTimeField()
    flow_id = models.BigIntegerField()
    version_id = models.BigIntegerField()
    parent_run_id = models.UUIDField(null=True)
    replay_of_id = models.UUIDField(null=True)
    trace_id = models.UUIDField(null=True)
    version_number = models.PositiveIntegerField()
    semantics_version = models.SmallIntegerField()
    needs_attention = models.BooleanField()
    scope = models.CharField(max_length=100)
    flow_slug = models.CharField(max_length=100)
    version_hash = models.BinaryField()
    status = models.CharField(max_length=20, choices=RunStatus.choices)
    outcome = models.CharField(max_length=64)
    error_code = models.CharField(max_length=100)
    failed_step = models.CharField(max_length=64)
    trigger_kind = models.CharField(max_length=20)
    requested_by_kind = models.CharField(max_length=20)
    requested_by_id = models.CharField(max_length=100)
    # See ``semantics.trail``. Read it with ``audit.read_trail``.
    trail = models.BinaryField()
    # Set by a trigger when the row is inserted, whatever is given. See ``anchors``.
    transaction_id = models.BigIntegerField(db_default=0, editable=False)
    transaction_started_at = models.DateTimeField(null=True, editable=False)

    class Meta:
        indexes = [models.Index(fields=["transaction_id"], name="flowaudit_transaction")]


class AuditAnchor(models.Model):
    """Shows that the audit rows saved since the anchor before are unchanged. See ``anchors``."""

    number = models.PositiveBigIntegerField(primary_key=True)
    # The hour in which it was made, by the clock of the database.
    hour = models.DateTimeField(unique=True)
    # Which columns were hashed. See ``anchors.FORMATS``.
    format = models.PositiveSmallIntegerField()
    # The transactions that were finished, as Postgres writes a snapshot.
    snapshot = models.TextField()
    # For each record and month: how many rows, and their hash.
    parts = models.JSONField()
    previous_root = models.CharField(max_length=64, blank=True)
    root = models.CharField(max_length=64)
    # Empty until the hook of the host has it.
    handed_over_at = models.DateTimeField(null=True)


class OutboxStatus(models.TextChoices):
    PENDING = "PENDING"
    SENT = "SENT"
    DEAD = "DEAD"


class FlowOutbox(models.Model):
    """A message a publish step wants delivered. Written in the step's own transaction, so a
    message exists exactly when the step succeeded. The relay delivers it at least once; the
    message id travels as a header so consumers can drop duplicates."""

    id = models.UUIDField(primary_key=True, default=uuid.uuid4, editable=False)
    run = models.ForeignKey(FlowRun, on_delete=models.CASCADE, related_name="outbox")
    branch_key = models.CharField(max_length=130, blank=True, default="")
    step_key = models.CharField(max_length=64)
    scope = models.CharField(max_length=100)
    topic = models.CharField(max_length=128)
    key = models.CharField(max_length=200, blank=True, default="")
    payload = models.JSONField(default=dict)
    headers = models.JSONField(default=dict)
    status = models.CharField(
        max_length=7, choices=OutboxStatus.choices, default=OutboxStatus.PENDING
    )
    attempts = models.PositiveIntegerField(default=0)
    next_attempt_at = models.DateTimeField()
    last_error = models.CharField(max_length=300, blank=True, default="")
    created_at = models.DateTimeField(auto_now_add=True)
    sent_at = models.DateTimeField(null=True, blank=True)

    class Meta:
        constraints = [
            models.UniqueConstraint(
                fields=["run", "branch_key", "step_key"], name="flowoutbox_run_step"
            )
        ]
        indexes = [
            models.Index(
                fields=["next_attempt_at"],
                name="flowoutbox_due",
                condition=Q(status="PENDING"),
            ),
            models.Index(
                fields=["sent_at"],
                name="flowoutbox_sent",
                condition=Q(status="SENT"),
            ),
        ]
