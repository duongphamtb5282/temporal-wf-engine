"""How a version gets from draft to live (AD-23, ADR 0045).

Every change of status is made here. The flow is locked before anything is read, so an edit, a
submission and a publication of one flow happen one after the other."""

from dataclasses import dataclass
from typing import Any

from django.db import transaction
from django.db.models import Exists, Max, OuterRef, Q, QuerySet

from flow_common import clock, conf
from flow_common.errors import (
    AlreadySubmitted,
    ApprovalRequired,
    BreakingChangeError,
    FlowNotFound,
    InvalidDefinition,
    InvalidInput,
    NotRestorable,
    NotSubmitted,
    PermissionDenied,
    PublishError,
    SelfApproval,
    VersionChanged,
)
from flow_common.hashing import canonical_hash
from flow_common.principal import Principal
from flow_integrations.registry import all_actions

from ..audit import seal as audit
from ..domain.schema.definition import FlowDefinition
from ..domain.schema.manifest import build_manifest, diff_manifests
from ..domain.schema.validate import check_definition, needs_async, read_definition
from ..domain.semantics import versions
from ..execution import runtime
from ..models import (
    OPEN_VERSION_STATUSES,
    ApprovalBasis,
    Flow,
    FlowApproval,
    FlowChangeAction,
    FlowChangeEvent,
    FlowDraftEditor,
    FlowVersion,
    VersionStatus,
)
from . import limited_authors
from .diff import Change, compare

MOVES = {
    VersionStatus.DRAFT: {VersionStatus.SUBMITTED, VersionStatus.PUBLISHED},
    VersionStatus.SUBMITTED: {VersionStatus.DRAFT, VersionStatus.PUBLISHED},
    VersionStatus.PUBLISHED: {VersionStatus.PUBLISHED, VersionStatus.ARCHIVED},
    VersionStatus.ARCHIVED: {VersionStatus.PUBLISHED},
}


def lock_flow(flow: Flow) -> Flow:
    """The flow as it is now, locked, so that changes to it are made one after the other.

    ``no_key`` lets runs of the flow start meanwhile."""
    return Flow.objects.select_for_update(no_key=True).get(pk=flow.pk)


def move(version: FlowVersion, status: VersionStatus) -> None:
    """Set the status. The caller saves it."""
    if status not in MOVES[version.status]:
        raise ValueError(f"A version cannot go from {version.status} to {status}.")
    version.status = status


def newest_open(flow: Flow) -> FlowVersion | None:
    """The version that people work on: the newest one that is a draft or is submitted."""
    return flow.versions.filter(status__in=OPEN_VERSION_STATUSES).order_by("-number").first()


def semantics_of(version: FlowVersion) -> int:
    """The behaviour that ``version`` has, or gets when it is submitted or published now.

    A version that was published and set back to a draft keeps its number."""
    is_new = version.status == VersionStatus.DRAFT and version.published_at is None
    return versions.LATEST if is_new else version.semantics_version


def submit(flow: Flow, *, principal: Principal) -> FlowVersion:
    """Freeze the newest draft, with its hash and who submits it, until it is approved.

    Everything is read and checked under the lock. So what is frozen is what was checked, and an
    edit comes either before that or cancels the submission. Without the author permission,
    ``principal`` may submit only the steps that ``limited_authors`` lists."""
    if not principal.id:
        raise PermissionDenied("A submission needs a principal with an id.")
    with transaction.atomic():
        locked = lock_flow(flow)
        draft = newest_open(locked)
        if draft is None:
            raise FlowNotFound("There is no draft to submit.")
        if draft.status == VersionStatus.SUBMITTED:
            raise AlreadySubmitted(f"Version {draft.number} is already submitted.")
        before = canonical_hash(draft.definition)
        _freeze(draft, locked.scope, principal)
        _add_editors(draft, editors(draft))
        move(draft, VersionStatus.SUBMITTED)
        draft.submitted_by_kind = principal.kind
        draft.submitted_by_id = principal.id
        draft.submitted_at = clock.now()
        _save_submission(draft)
        audit.record_change(
            locked,
            FlowChangeAction.SUBMIT,
            principal=principal,
            version=draft,
            before=before,
            after=draft.definition_hash,
        )
    return draft


def reopen(version: FlowVersion) -> bool:
    """Make a submitted version a draft again. False if it is one. The flow must be locked."""
    if version.status == VersionStatus.DRAFT:
        return False
    move(version, VersionStatus.DRAFT)
    version.definition_hash = ""
    version.submitted_by_kind = version.submitted_by_id = ""
    version.submitted_at = None
    _save_submission(version)
    return True


def approve(
    flow: Flow, definition_hash: str, *, principal: Principal, acknowledge_breaking: bool = False
) -> FlowVersion:
    """Publish the submission that has this hash, exactly as it was frozen.

    ``principal`` is the second person: they neither submitted nor edited it. Everything is read
    and checked under the lock, so of two approvals one finds no submission any more. Raises
    ``PublishError`` and ``BreakingChangeError`` as ``publish_version`` does."""
    _require_approver(principal)
    _require("definition_hash", definition_hash)
    with transaction.atomic():
        locked = lock_flow(flow)
        version = _submission(locked)
        _refuse_self_approval(version, principal)
        # The hash is taken again, because SQL can change the definition without changing it.
        if not definition_hash == version.definition_hash == canonical_hash(version.definition):
            raise VersionChanged(
                f"The submission of version {version.number} has another hash. Read it again."
            )
        put_live(
            locked,
            version,
            basis=ApprovalBasis.APPROVED,
            principal=principal,
            acknowledge_breaking=acknowledge_breaking,
        )
    return version


def reject(flow: Flow, reason: str, *, principal: Principal) -> FlowVersion:
    """Make the submission a draft again, and record why. Nothing goes live, so whoever may
    approve may also reject what they wrote themselves."""
    _require_approver(principal)
    _require("reason", reason)
    with transaction.atomic():
        locked = lock_flow(flow)
        version = _submission(locked)
        frozen = version.definition_hash
        reopen(version)
        audit.record_change(
            locked,
            FlowChangeAction.REJECT,
            principal=principal,
            version=version,
            before=frozen,
            after=canonical_hash(version.definition),
            reason=reason,
        )
    return version


def restore(
    flow: Flow,
    number: int,
    reason: str,
    *,
    principal: Principal,
    acknowledge_breaking: bool = False,
) -> FlowVersion:
    """Make a version that was live before the active one again. One operator may do that, because
    ``has_valid_approval`` says that it needs no new approval.

    Everything is read and checked under the lock. The version that is live already is returned as
    it is, without an event. Raises ``PublishError`` and ``BreakingChangeError`` as ``approve``
    does."""
    require_operator(principal, reason)
    with transaction.atomic():
        locked = lock_flow(flow)
        version = locked.versions.filter(number=number).first()
        if version is None:
            raise FlowNotFound(f"The flow has no version {number}.")
        if version.status in OPEN_VERSION_STATUSES:
            raise NotRestorable(
                f"Version {number} is not published."
                " Only a version that was live before can be restored."
            )
        if version.pk == locked.active_version_id:
            return version
        if not has_valid_approval(version):
            raise _no_valid_approval(version)
        put_live(
            locked,
            version,
            basis=None,
            principal=principal,
            acknowledge_breaking=acknowledge_breaking,
            action=FlowChangeAction.RESTORE,
            reason=reason,
        )
    return version


def require_operator(principal: Principal, reason: str) -> None:
    """What disabling, enabling and restoring a flow have in common: one person with the
    permission does it, and says why."""
    if not principal.has(conf.get("OPERATE_PERMISSION")):
        raise PermissionDenied("Permission denied.")
    if not principal.id:
        raise PermissionDenied("To disable, enable or restore a flow, a principal needs an id.")
    _require("reason", reason)


def _require_approver(principal: Principal) -> None:
    if not principal.has(conf.get("APPROVE_PERMISSION")):
        raise PermissionDenied("Permission denied.")
    if not principal.id:
        raise PermissionDenied("An approval or rejection needs a principal with an id.")


def _require(field: str, value: Any) -> None:
    """``value`` is what the caller sent, so it can be anything that JSON has."""
    if value is None or (isinstance(value, str) and not value.strip()):
        message = "This field is required."
    elif not isinstance(value, str) or not _can_be_stored(value):
        message = "This must be a text without NUL or broken characters."
    else:
        return
    raise InvalidInput([{"field": field, "message": message}])


def _can_be_stored(text: str) -> bool:
    """Postgres refuses NUL, and half of a surrogate pair, which JSON can have, is no UTF-8."""
    return "\0" not in text and not any("\ud800" <= char <= "\udfff" for char in text)


def _submission(flow: Flow) -> FlowVersion:
    """The newest open version, because that is what ``diff/`` and the flow show the approver."""
    version = newest_open(flow)
    if version is None or version.status != VersionStatus.SUBMITTED:
        raise NotSubmitted("The newest version is not submitted for approval.")
    return version


def _refuse_self_approval(version: FlowVersion, principal: Principal) -> None:
    """If nobody was named for an edit, the approver may have made it. So nobody can approve."""
    submitter = Principal(kind=version.submitted_by_kind, id=version.submitted_by_id)
    people = [submitter, *editors(version)]
    if any(_is_same(person, principal) for person in people):
        raise SelfApproval(
            f"You submitted version {version.number}, or edited it or another draft of this flow."
            " An unfinished draft keeps its editors from approving until it is published."
            " Another person must approve this version."
        )
    if not all(person.id for person in people):
        raise SelfApproval(
            f"Version {version.number} or another draft of this flow was edited without naming a"
            " person. Nobody can approve it, because it may be their own work."
        )


def _is_same(stored: Principal, principal: Principal) -> bool:
    """A host may use a number as the id. The database has it as text."""
    return stored.kind == principal.kind and stored.id == str(principal.id)


def has_valid_approval(version: FlowVersion) -> bool:
    """Whether a version that was live before may go live again with the hash it has now.

    ``APPROVAL_OFF`` means that nobody approved it, so it counts only while approval is off."""
    records = FlowApproval.objects.filter(version=version, definition_hash=version.definition_hash)
    if conf.get("REQUIRE_APPROVAL"):
        records = records.exclude(basis=ApprovalBasis.APPROVAL_OFF)
    return records.exists()


def _no_valid_approval(version: FlowVersion) -> ApprovalRequired:
    return ApprovalRequired(
        f"Version {version.number} has no approval that counts now."
        " Save its definition as a new draft and submit it."
    )


def basis_without_approver(version: FlowVersion) -> ApprovalBasis | None:
    """Why ``version``, as it is stored, may go live although nobody approves it now.

    ``None`` means that the record it has allows it. The flow must be locked."""
    is_open = version.status in OPEN_VERSION_STATUSES
    if not is_open and has_valid_approval(version):
        return None
    if not conf.get("REQUIRE_APPROVAL"):
        return ApprovalBasis.APPROVAL_OFF
    if is_open:
        raise ApprovalRequired(
            f"Version {version.number} must be submitted, and then approved by a second person."
        )
    raise _no_valid_approval(version)


# What publishing sets. Who submitted the version, and when, stays as it is.
PUBLISHED_FIELDS = (
    "status",
    "definition",
    "definition_hash",
    "semantics_version",
    "manifest",
    "requires_async",
    "contract_major",
    "published_at",
)


def put_live(
    flow: Flow,
    version: FlowVersion,
    *,
    basis: ApprovalBasis | None,
    principal: Principal,
    acknowledge_breaking: bool,
    action: FlowChangeAction = FlowChangeAction.PUBLISH,
    reason: str = "",
) -> None:
    """Make ``version`` the active one. This is the only way to do that.

    ``basis`` says why it may be live, and ``None`` that its approval record still holds. The
    caller has decided that, has locked the flow, and has read ``version`` since. What was
    submitted is checked again, but not changed. The change is recorded as ``action``, with
    ``reason`` or else the label of ``basis``."""
    before = _published_values(version)
    was_live = version.published_at is not None
    hash_before = version.definition_hash if was_live else canonical_hash(version.definition)
    semantics_version = semantics_of(version)
    definition, errors = check_definition(
        version.definition, scope=flow.scope, semantics_version=semantics_version
    )
    errors = errors or runtime.why_not(flow.runtime, definition)
    if errors:
        raise PublishError(errors)
    manifest = build_manifest(definition)
    major = _contract_major(flow, version, manifest, acknowledge_breaking)
    if version.status == VersionStatus.DRAFT:
        version.semantics_version = semantics_version
        version.definition = _with_defaults(definition)
        version.definition_hash = ""
    # A version of an old release may have no hash either.
    version.definition_hash = version.definition_hash or canonical_hash(version.definition)
    version.manifest = manifest
    version.requires_async = needs_async(definition)
    version.contract_major = major
    move(version, VersionStatus.PUBLISHED)
    if flow.active_version_id == version.pk and _published_values(version) == before:
        return
    version.published_at = clock.now()
    version.save(update_fields=PUBLISHED_FIELDS)
    if basis is not None:
        _record_approval(version, basis, principal)
    _make_active(flow, version)
    audit.record_change(
        flow,
        action,
        principal=principal,
        version=version,
        before=hash_before,
        after=version.definition_hash,
        reason=reason or (basis.label if basis else ""),
    )


def _published_values(version: FlowVersion) -> list[Any]:
    return [getattr(version, name) for name in PUBLISHED_FIELDS]


def _contract_major(
    flow: Flow, version: FlowVersion, manifest: dict[str, Any], acknowledge_breaking: bool
) -> int:
    """The number that callers send to say which contract they know.

    A version that goes live again keeps the one it had, so the callers of that time work again.
    A number never stands for a second contract, so a new one comes after all that the flow had."""
    current = flow.active_version
    changes = diff_manifests(current.manifest, manifest) if current else []
    if changes and not acknowledge_breaking:
        raise BreakingChangeError(changes)
    goes_live_again = version.status not in OPEN_VERSION_STATUSES
    if goes_live_again and not diff_manifests(version.manifest, manifest):
        return version.contract_major
    if current is None:
        return 1
    if not changes:
        return current.contract_major
    return flow.versions.aggregate(highest=Max("contract_major"))["highest"] + 1


def _record_approval(version: FlowVersion, basis: ApprovalBasis, principal: Principal) -> None:
    """Before the version goes live, or the trigger would mark it as published before approval.

    A version that was set back to a draft has a record already, for what it was."""
    is_approved = basis == ApprovalBasis.APPROVED
    FlowApproval.objects.update_or_create(
        version=version,
        defaults={
            "definition_hash": version.definition_hash,
            "basis": basis,
            "approved_by_kind": principal.kind if is_approved else "",
            "approved_by_id": principal.id if is_approved else "",
            "created_at": clock.now(),
        },
    )


def _make_active(flow: Flow, version: FlowVersion) -> None:
    """New runs start with ``version``, which was just published. The flow must be locked.

    It is not open any more, but another draft may hold a copy of what it once was, so its editors
    are added to those of the open versions."""
    previous = flow.active_version_id
    if previous is not None and previous != version.pk:
        FlowVersion.objects.filter(pk=previous).update(status=VersionStatus.ARCHIVED)
    Flow.objects.filter(pk=flow.pk).update(active_version=version)
    editors_so_far = editors(version)
    for other in flow.versions.filter(status__in=OPEN_VERSION_STATUSES).order_by("pk"):
        _add_editors(other, editors_so_far)


def remember_editor(version: FlowVersion, principal: Principal) -> None:
    """Rows are only ever added, so no later edit or change of status removes an editor."""
    FlowDraftEditor.objects.get_or_create(
        version=version, editor_kind=principal.kind, editor_id=principal.id
    )


def _add_editors(version: FlowVersion, people: list[Principal]) -> None:
    FlowDraftEditor.objects.bulk_create(
        [FlowDraftEditor(version=version, editor_kind=p.kind, editor_id=p.id) for p in people],
        ignore_conflicts=True,
    )


def editors(version: FlowVersion) -> list[Principal]:
    """Everyone who may have written part of ``version``, in the order of their first edit.

    A definition can be copied from one draft to another, which nobody can see. So the editors of
    every version of the flow that is not published yet count too. An editor with the kind
    ``system`` is code of the host that named nobody.

    Code that writes past the engine may leave an edit only in the change history. That is kept
    for a limited time, so it is asked in addition to the list."""
    flow = version.flow
    counting = flow.versions.filter(Q(pk=version.pk) | Q(status__in=OPEN_VERSION_STATUSES))
    version_ids = list(counting.values_list("pk", flat=True))
    listed = FlowDraftEditor.objects.filter(version__in=version_ids)
    recorded = FlowChangeEvent.objects.filter(
        scope=flow.scope,
        flow_slug=flow.slug,
        action=FlowChangeAction.EDIT,
        version_id__in=version_ids,
    )
    found = [
        *listed.order_by("pk").values_list("editor_kind", "editor_id"),
        *recorded.order_by("pk").values_list("actor_kind", "actor_id"),
    ]
    return [Principal(kind=kind, id=editor_id) for kind, editor_id in dict.fromkeys(found)]


def live_without_approval() -> QuerySet[Flow]:
    """Flows whose active version has no approval record for the hash it has."""
    approval = FlowApproval.objects.filter(
        version_id=OuterRef("active_version_id"),
        definition_hash=OuterRef("active_version__definition_hash"),
    )
    return (
        Flow.objects.filter(~Exists(approval), active_version__isnull=False)
        .select_related("active_version")
        .order_by("scope", "slug")
    )


@dataclass(frozen=True)
class Comparison:
    draft: FlowVersion
    live: FlowVersion | None
    changes: list[Change]


def compare_with_live(flow: Flow) -> Comparison:
    """What changes for new runs when the newest draft goes live.

    A live version that this release cannot read is compared as it is stored, because the draft
    may be what repairs it."""
    draft = newest_open(flow)
    if draft is None:
        raise FlowNotFound("There is no draft to compare.")
    definition, errors = read_definition(draft.definition)
    if definition is None:
        raise InvalidDefinition(errors)
    live = flow.active_version
    before = None
    if live is not None:
        readable, _ = read_definition(live.definition)
        before = live.definition if readable is None else _with_defaults(readable)
    permissions = {name: spec.permission for name, spec in all_actions().items()}
    return Comparison(draft, live, compare(before, _with_defaults(definition), permissions))


def _with_defaults(definition: FlowDefinition) -> dict[str, Any]:
    """As it is stored once it is frozen."""
    return definition.model_dump(mode="json", by_alias=True)


def _freeze(draft: FlowVersion, scope: str, principal: Principal) -> None:
    """Postgres can store a number in another form than it was sent in, so the hash is taken of
    what it stored."""
    number = semantics_of(draft)
    definition, errors = check_definition(draft.definition, scope=scope, semantics_version=number)
    if definition is not None:
        limited_authors.check_steps(definition, principal)
    if errors:
        raise InvalidDefinition(errors)
    draft.semantics_version = number
    draft.definition = _with_defaults(definition)
    draft.save(update_fields=("definition", "semantics_version"))
    draft.refresh_from_db(fields=("definition",))
    draft.definition_hash = canonical_hash(draft.definition)


def _save_submission(version: FlowVersion) -> None:
    version.save(
        update_fields=(
            "status",
            "definition_hash",
            "submitted_by_kind",
            "submitted_by_id",
            "submitted_at",
        )
    )
