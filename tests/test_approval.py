"""A second person approves what goes live (AD-23, ADR 0045)."""

import json

import pytest
from django.db import IntegrityError, connection, transaction

from flow_common import clock
from flow_common.errors import (
    ApprovalRequired,
    FlowErrorCode,
    NotSubmitted,
    PermissionDenied,
    SelfApproval,
)
from flow_common.hashing import canonical_hash
from flow_common.principal import SYSTEM, Principal
from flow_core.authoring import lifecycle
from flow_core.execution import service
from flow_core.models import (
    ApprovalBasis,
    Flow,
    FlowApproval,
    FlowChangeAction,
    FlowChangeEvent,
    FlowDraftEditor,
    FlowVersion,
    VersionStatus,
)

from .hooks import APPROVER, AUTHOR_AND_APPROVER, SECOND_AUTHOR, STAFF
from .migrations_helper import migrate_to, migrate_to_latest, tables_as_of
from .second_person import publish
from .threads import crew

SLUG = "order"
BEFORE = "0023_approve_existing_versions"
REASON = "The price is wrong."
WITH_INPUT = {
    "input": {"fields": [{"name": "a", "type": "string"}]},
    "start": "e",
    "steps": {"e": {"type": "end", "outcome": "ok"}},
}
SECOND_APPROVER = Principal(kind="user", id="9", permissions=APPROVER.permissions)


def _content(name):
    """Differs in one variable, which is no change of the contract."""
    return {
        "start": "c",
        "steps": {
            "c": {"type": "compute", "set": {name: "1"}, "next": "e"},
            "e": {"type": "end", "outcome": "ok"},
        },
    }


def _call(client, method, path, data=None, token="approver"):
    return getattr(client, method)(
        f"/flows/flows/{SLUG}/{path}",
        headers={"Authorization": f"Bearer {token}"} if token else {},
        **(
            {}
            if method == "get"
            else {"data": json.dumps(data or {}), "content_type": "application/json"}
        ),
    )


def _approve(client, version, token="approver", **data):
    return _call(
        client, "post", "approve/", {"definition_hash": version.definition_hash, **data}, token
    )


def _stored():
    return [
        list(model.objects.order_by("pk").values())
        for model in (Flow, FlowVersion, FlowDraftEditor, FlowApproval, FlowChangeEvent)
    ]


def _record(version):
    record = FlowApproval.objects.get(version=version)
    return (
        record.definition_hash,
        record.basis,
        record.approved_by_kind,
        record.approved_by_id,
    )


@pytest.fixture
def flow(db, scope):
    """A flow with a live version."""
    flow = service.create_flow(scope, SLUG)
    publish(flow, _content("live"))
    return flow


@pytest.fixture
def submitted(flow):
    service.create_draft(flow, _content("new"), principal=SECOND_AUTHOR)
    version = lifecycle.submit(flow, principal=STAFF)
    FlowChangeEvent.objects.all().delete()
    return version


# ------------------------------------------------------------------------------- approving


def test_approval_publishes_what_was_submitted_and_says_who_and_when(
    client, flow, submitted, time_travel
):
    old = flow.versions.get(number=1)
    time_travel(60)

    response = _approve(client, submitted)

    version = FlowVersion.objects.get(pk=submitted.pk)
    flow.refresh_from_db()
    old.refresh_from_db()
    assert response.status_code == 200
    assert response.json()["version"]["status"] == VersionStatus.PUBLISHED
    assert response.json()["version"]["definition_hash"] == submitted.definition_hash
    assert (flow.active_version_id, old.status) == (version.pk, VersionStatus.ARCHIVED)
    assert version.definition == submitted.definition
    assert version.definition_hash == submitted.definition_hash
    assert version.semantics_version == submitted.semantics_version
    assert version.submitted_by_id == STAFF.id
    assert _record(version) == (
        submitted.definition_hash,
        ApprovalBasis.APPROVED,
        APPROVER.kind,
        APPROVER.id,
    )
    assert version.approval.created_at == clock.now()
    event = FlowChangeEvent.objects.get()
    assert (event.action, event.version_id) == (FlowChangeAction.PUBLISH, version.pk)
    assert (event.actor_kind, event.actor_id) == (APPROVER.kind, APPROVER.id)
    assert (event.hash_before, event.hash_after) == (submitted.definition_hash,) * 2
    assert event.reason == ApprovalBasis.APPROVED.label


MAY = [
    ("nobody", None, "acme_scope", 401),
    ("may_only_run", "viewer", "acme_scope", 403),
    ("author", "second-author", "acme_scope", 403),
    ("composer", "composer", "acme_scope", 403),
    ("operator", "operator", "acme_scope", 403),
    ("auditor", "auditor", "acme_scope", 403),
    ("approver_of_another_scope", "approver", "other_scope", 404),
    ("approver", "approver", "acme_scope", 200),
]


@pytest.mark.parametrize("path", ["approve/", "reject/"])
@pytest.mark.parametrize(("_case", "token", "scope_resolver", "status"), MAY)
def test_who_may_decide(client, submitted, settings, path, _case, token, scope_resolver, status):
    settings.RULE_ENGINE_SCOPE_RESOLVER = f"tests.hooks.{scope_resolver}"
    before = _stored()
    data = {"definition_hash": submitted.definition_hash, "reason": REASON}

    response = _call(client, "post", path, data, token)

    assert response.status_code == status
    assert ("version" in response.json()) is (status == 200)
    assert (_stored() == before) is (status != 200)


@pytest.mark.parametrize("path", ["approve/", "reject/"])
def test_who_may_not_decide_does_not_learn_which_flows_exist(client, db, path):
    assert _call(client, "post", path, token="viewer").status_code == 403
    assert _call(client, "post", path, token="approver").status_code == 404


@pytest.mark.parametrize(
    ("_case", "token", "scope_resolver", "status"),
    [
        ("nobody", None, "acme_scope", 401),
        ("may_only_run", "viewer", "acme_scope", 403),
        ("composer", "composer", "acme_scope", 403),
        ("operator", "operator", "acme_scope", 403),
        ("auditor", "auditor", "acme_scope", 403),
        ("approver_of_another_scope", "approver", "other_scope", 404),
        ("author", "staff", "acme_scope", 200),
        ("approver", "approver", "acme_scope", 200),
    ],
)
def test_who_may_read_the_whole_flow(
    client, submitted, settings, _case, token, scope_resolver, status
):
    settings.RULE_ENGINE_SCOPE_RESOLVER = f"tests.hooks.{scope_resolver}"

    response = _call(client, "get", "", token=token)

    body = response.json()
    assert response.status_code == status
    assert ("draft" in body, "versions" in body) == (status == 200,) * 2
    if status == 200:
        assert body["draft"]["definition"] == submitted.definition


def test_approver_cannot_write(client, flow, submitted):
    before = _stored()

    draft = _call(client, "put", "draft/", {"definition": _content("mine")})
    submit = _call(client, "post", "submit/")
    publication = _call(client, "post", "publish/")

    assert [draft.status_code, submit.status_code, publication.status_code] == [403] * 3
    assert _stored() == before


# -------------------------------------------------------------------- not their own work

OWN_WORK = (
    "You submitted version 2, or edited it or another draft of this flow."
    " An unfinished draft keeps its editors from approving until it is published."
    " Another person must approve this version."
)
UNNAMED = (
    "Version 2 or another draft of this flow was edited without naming a person."
    " Nobody can approve it, because it may be their own work."
)


def _submitted_it(flow):
    service.create_draft(flow, _content("new"), principal=STAFF)
    lifecycle.submit(flow, principal=AUTHOR_AND_APPROVER)


def _edited_early_on(flow):
    service.create_draft(flow, _content("first"), principal=AUTHOR_AND_APPROVER)
    service.save_draft(flow, _content("second"), principal=STAFF)
    lifecycle.submit(flow, principal=STAFF)
    service.save_draft(flow, _content("new"), principal=SECOND_AUTHOR)
    lifecycle.submit(flow, principal=STAFF)


def _edited_the_layout(flow):
    service.create_draft(flow, _content("new"), principal=STAFF)
    service.save_draft(flow, _content("new"), {"x": 1}, principal=AUTHOR_AND_APPROVER)
    lifecycle.submit(flow, principal=STAFF)


def _edited_during_the_deploy(flow):
    """A worker of the previous release writes the event only."""
    _edited_early_on(flow)
    FlowDraftEditor.objects.filter(editor_id=AUTHOR_AND_APPROVER.id).delete()


@pytest.mark.parametrize(
    "prepare", [_submitted_it, _edited_early_on, _edited_the_layout, _edited_during_the_deploy]
)
def test_whoever_took_part_cannot_approve(client, flow, prepare):
    prepare(flow)
    submitted = flow.versions.get(number=2)
    before = _stored()

    response = _approve(client, submitted, "author-and-approver")

    assert response.status_code == 403
    assert response.json()["error"] == {
        "code": FlowErrorCode.SELF_APPROVAL,
        "message": OWN_WORK,
    }
    assert _stored() == before
    assert submitted.status == VersionStatus.SUBMITTED
    assert FlowApproval.objects.filter(version=submitted).exists() is False
    assert _approve(client, submitted, "approver").status_code == 200


def test_author_of_an_unfinished_draft_cannot_approve_a_copy_of_it(client, flow):
    service.create_draft(flow, _content("new"), principal=AUTHOR_AND_APPROVER)
    service.create_draft(flow, _content("new"), principal=STAFF)
    submitted = lifecycle.submit(flow, principal=STAFF)

    response = _approve(client, submitted, "author-and-approver")

    assert (response.status_code, response.json()["error"]["code"]) == (
        403,
        FlowErrorCode.SELF_APPROVAL,
    )


def test_id_that_is_a_number_is_the_same_person(flow, submitted):
    """The database has the id as text, and the host gives what it likes."""
    same = Principal(kind=STAFF.kind, id=int(STAFF.id), permissions=APPROVER.permissions)
    before = _stored()

    with pytest.raises(SelfApproval):
        lifecycle.approve(flow, submitted.definition_hash, principal=same)

    assert _stored() == before


def test_same_id_of_another_kind_is_another_principal(client, flow):
    app = Principal(kind="app", id=APPROVER.id, permissions=STAFF.permissions)
    service.create_draft(flow, _content("new"), principal=app)
    submitted = lifecycle.submit(flow, principal=app)

    response = _approve(client, submitted)

    assert response.status_code == 200
    events = FlowChangeEvent.objects.filter(version_id=submitted.pk).order_by("pk")
    assert list(events.values_list("action", "actor_kind", "actor_id")) == [
        (FlowChangeAction.EDIT, "app", APPROVER.id),
        (FlowChangeAction.SUBMIT, "app", APPROVER.id),
        (FlowChangeAction.PUBLISH, "user", APPROVER.id),
    ]
    assert _record(submitted)[2:] == ("user", APPROVER.id)


@pytest.mark.parametrize("nobody", [SYSTEM, Principal(kind="user", id="")])
def test_nobody_can_approve_an_edit_without_a_name(client, flow, nobody):
    """The approver may have made it, through code of the host that does not say who it works for."""
    service.create_draft(flow, _content("new"), principal=STAFF)
    service.save_draft(flow, _content("other"), principal=nobody)
    service.save_draft(flow, _content("new"), principal=STAFF)
    submitted = lifecycle.submit(flow, principal=STAFF)
    before = _stored()

    response = _approve(client, submitted)

    assert response.status_code == 403
    assert response.json()["error"] == {"code": FlowErrorCode.SELF_APPROVAL, "message": UNNAMED}
    assert _stored() == before


@pytest.mark.parametrize(
    "decide",
    [
        lambda flow, version, who: lifecycle.approve(flow, version.definition_hash, principal=who),
        lambda flow, version, who: lifecycle.reject(flow, REASON, principal=who),
    ],
    ids=["approve", "reject"],
)
@pytest.mark.parametrize(
    ("_case", "principal", "message"),
    [
        (
            "without_an_id",
            Principal(kind="user", id="", permissions=APPROVER.permissions),
            "An approval or rejection needs a principal with an id.",
        ),
        ("without_the_permission", SECOND_AUTHOR, "Permission denied."),
    ],
)
def test_the_service_asks_who_decides(flow, submitted, decide, _case, principal, message):
    before = _stored()

    with pytest.raises(PermissionDenied) as caught:
        decide(flow, submitted, principal)

    assert caught.value.message == message
    assert _stored() == before


# ------------------------------------------------------------------ exactly what was submitted


def _refused(response, status, code, message, stored):
    assert response.status_code == status
    assert response.json()["error"] == {"code": code, "message": message}
    assert _stored() == stored


def test_hash_of_an_earlier_submission_is_refused(client, flow, submitted):
    service.save_draft(flow, _content("newer"), principal=SECOND_AUTHOR)
    lifecycle.submit(flow, principal=STAFF)
    before = _stored()

    response = _approve(client, submitted)

    message = "The submission of version 2 has another hash. Read it again."
    _refused(response, 409, FlowErrorCode.VERSION_CHANGED, message, before)


def test_definition_that_sql_changed_after_the_submission_is_refused(client, submitted):
    FlowVersion.objects.filter(pk=submitted.pk).update(definition=_content("smuggled"))
    before = _stored()

    response = _approve(client, submitted)

    message = "The submission of version 2 has another hash. Read it again."
    _refused(response, 409, FlowErrorCode.VERSION_CHANGED, message, before)


def _edit(flow):
    service.save_draft(flow, _content("newer"), principal=SECOND_AUTHOR)


def _start_a_newer_draft(flow):
    """``diff/`` shows this one now, so nobody could see what they approve."""
    service.create_draft(flow, _content("newer"), principal=SECOND_AUTHOR)


def _approve_before(flow):
    lifecycle.approve(flow, flow.versions.get(number=2).definition_hash, principal=SECOND_APPROVER)


@pytest.mark.parametrize("happens", [_edit, _start_a_newer_draft, _approve_before])
@pytest.mark.parametrize("path", ["approve/", "reject/"])
def test_what_is_not_submitted_any_more_cannot_be_decided(client, flow, submitted, happens, path):
    happens(flow)
    before = _stored()
    data = {"definition_hash": submitted.definition_hash, "reason": REASON}

    response = _call(client, "post", path, data)

    message = "The newest version is not submitted for approval."
    _refused(response, 409, FlowErrorCode.NOT_SUBMITTED, message, before)


@pytest.mark.parametrize(
    ("path", "field", "value"),
    [
        ("approve/", "definition_hash", {}),
        ("approve/", "definition_hash", {"definition_hash": None}),
        ("approve/", "definition_hash", {"definition_hash": ""}),
        ("reject/", "reason", {}),
        ("reject/", "reason", {"reason": None}),
        ("reject/", "reason", {"reason": " \n"}),
    ],
)
def test_hash_and_reason_are_required(client, submitted, path, field, value):
    before = _stored()

    response = _call(client, "post", path, value)

    assert response.status_code == 400
    assert response.json()["error"] == {
        "code": FlowErrorCode.INVALID_INPUT,
        "message": "Invalid input.",
        "errors": [{"field": field, "message": "This field is required."}],
    }
    assert _stored() == before


def test_submission_that_became_invalid_is_not_published(client, flow, connector):
    call = {
        "type": "request",
        "connector": connector.name,
        "kind": "rest",
        "method": "GET",
        "path": "/api/x",
        "next": "c",
    }
    definition = {"start": "call", "steps": {"call": call, **_content("new")["steps"]}}
    service.create_draft(flow, definition, principal=STAFF)
    submitted = lifecycle.submit(flow, principal=STAFF)
    connector.delete()
    before = _stored()

    response = _approve(client, submitted)

    assert (response.status_code, response.json()["error"]["code"]) == (422, "PUBLISH_INVALID")
    assert _stored() == before


@pytest.mark.parametrize("value", [None, False, "false", 1])
def test_breaking_change_must_be_acknowledged_by_the_approver(client, flow, value):
    publish(flow, WITH_INPUT)
    service.create_draft(flow, _content("live"), principal=STAFF)
    submitted = lifecycle.submit(flow, principal=STAFF)
    before = _stored()

    refused = _approve(client, submitted, acknowledge_breaking=value)

    assert refused.status_code == 409
    assert refused.json()["error"] == {
        "code": "BREAKING_CHANGE",
        "message": "The change breaks the current contract.",
        "changes": ["input field removed: a"],
    }
    assert _stored() == before
    accepted = _approve(client, submitted, acknowledge_breaking=True)
    assert (accepted.status_code, accepted.json()["version"]["contract_major"]) == (200, 2)


# ------------------------------------------------------------------------------- rejecting


@pytest.mark.parametrize("token", ["approver", "author-and-approver"])
def test_rejection_returns_the_submission_to_a_draft(client, flow, token):
    """Also by someone who edited it: that makes nothing live."""
    service.create_draft(flow, _content("new"), principal=AUTHOR_AND_APPROVER)
    submitted = lifecycle.submit(flow, principal=STAFF)
    FlowChangeEvent.objects.all().delete()

    response = _call(client, "post", "reject/", {"reason": REASON}, token)

    version = FlowVersion.objects.get(pk=submitted.pk)
    assert response.status_code == 200
    assert response.json()["version"]["status"] == VersionStatus.DRAFT
    assert (version.status, version.definition_hash) == (VersionStatus.DRAFT, "")
    assert (version.submitted_at, version.submitted_by_id) == (None, "")
    assert version.definition == submitted.definition
    assert FlowApproval.objects.filter(version=version).exists() is False
    assert Flow.objects.get().active_version.number == 1
    event = FlowChangeEvent.objects.get()
    assert (event.action, event.version_id, event.reason) == (
        FlowChangeAction.REJECT,
        version.pk,
        REASON,
    )
    assert (event.hash_before, event.hash_after) == (submitted.definition_hash,) * 2


@pytest.mark.parametrize(
    ("_case", "reason"),
    [
        ("nul", "a\0b"),
        ("half_a_character", "a\ud800b"),
        ("number", 7),
        ("zero", 0),
        ("false", False),
        ("list", []),
        ("object", {"a": 1}),
    ],
)
def test_reason_must_be_a_text_that_can_be_stored(client, submitted, _case, reason):
    before = _stored()

    response = _call(client, "post", "reject/", {"reason": reason})

    assert response.status_code == 400
    assert response.json()["error"]["code"] == FlowErrorCode.INVALID_INPUT.value
    assert response.json()["error"]["errors"] == [
        {"field": "reason", "message": "This must be a text without NUL or broken characters."}
    ]
    assert _stored() == before


def test_rejected_draft_can_be_submitted_and_approved(client, flow, submitted):
    _call(client, "post", "reject/", {"reason": REASON})
    again = lifecycle.submit(flow, principal=STAFF)

    assert _approve(client, again).status_code == 200


# ------------------------------------------------------------------------------- publish/

REFUSAL = "must be submitted, and then approved by a second person."


@pytest.mark.parametrize("is_submitted", [False, True])
def test_authors_cannot_publish(client, flow, is_submitted):
    draft = service.create_draft(flow, _content("new"), principal=STAFF)
    if is_submitted:
        lifecycle.submit(flow, principal=STAFF)
    before = _stored()

    response = _call(client, "post", "publish/", token="staff")

    _refused(response, 409, FlowErrorCode.APPROVAL_REQUIRED, f"Version 2 {REFUSAL}", before)
    with pytest.raises(ApprovalRequired) as caught:
        service.publish_version(draft, principal=AUTHOR_AND_APPROVER)
    assert caught.value.message == f"Version 2 {REFUSAL}"
    assert _stored() == before


@pytest.mark.parametrize("is_submitted", [False, True])
def test_with_approval_off_authors_publish_and_the_records_say_so(
    client, flow, approval_off, is_submitted
):
    draft = service.create_draft(flow, _content("new"), principal=STAFF)
    if is_submitted:
        lifecycle.submit(flow, principal=STAFF)
    FlowChangeEvent.objects.all().delete()

    response = _call(client, "post", "publish/", token="staff")

    version = FlowVersion.objects.get(pk=draft.pk)
    assert response.status_code == 200
    assert Flow.objects.get().active_version_id == version.pk
    assert _record(version) == (version.definition_hash, ApprovalBasis.APPROVAL_OFF, "", "")
    event = FlowChangeEvent.objects.get()
    assert (event.action, event.reason) == (
        FlowChangeAction.PUBLISH,
        "Published while approval was off",
    )
    assert (event.actor_kind, event.actor_id) == (STAFF.kind, STAFF.id)


def test_new_flow_needs_an_approval_by_default(db, scope):
    flow = service.create_flow(scope, SLUG)
    draft = service.create_draft(flow, _content("new"), principal=STAFF)

    with pytest.raises(ApprovalRequired):
        service.publish_version(draft, principal=STAFF)

    flow.refresh_from_db()
    assert flow.active_version_id is None


# ------------------------------------------------------- a version that was live goes live again


def test_older_version_can_go_live_again_with_its_record(flow, submitted):
    old = flow.versions.get(number=1)
    lifecycle.approve(flow, submitted.definition_hash, principal=APPROVER)
    record = _record(old)
    old.refresh_from_db()
    FlowChangeEvent.objects.all().delete()

    service.publish_version(old, principal=STAFF)

    assert Flow.objects.get().active_version_id == old.pk
    assert _record(old) == record
    assert FlowChangeEvent.objects.get().reason == ""


@pytest.mark.parametrize(
    ("_case", "break_it"),
    [
        ("no_record", lambda old: FlowApproval.objects.filter(version=old).delete()),
        (
            "record_of_another_hash",
            lambda old: FlowApproval.objects.filter(version=old).update(definition_hash="ab" * 32),
        ),
        (
            "set_back_to_a_draft",
            lambda old: FlowVersion.objects.filter(pk=old.pk).update(status=VersionStatus.DRAFT),
        ),
    ],
)
def test_older_version_without_a_matching_record_cannot(flow, submitted, _case, break_it):
    old = flow.versions.get(number=1)
    lifecycle.approve(flow, submitted.definition_hash, principal=APPROVER)
    break_it(old)
    old.refresh_from_db()
    before = _stored()

    with pytest.raises(ApprovalRequired):
        service.publish_version(old, principal=STAFF)

    assert _stored() == before


def test_archived_version_without_a_hash_gets_one_with_approval_off(flow, submitted, approval_off):
    old = flow.versions.get(number=1)
    lifecycle.approve(flow, submitted.definition_hash, principal=APPROVER)
    FlowApproval.objects.filter(version=old).delete()
    FlowVersion.objects.filter(pk=old.pk).update(definition_hash="")
    old.refresh_from_db()

    service.publish_version(old, principal=STAFF)

    assert _record(old) == (canonical_hash(old.definition), ApprovalBasis.APPROVAL_OFF, "", "")
    assert lifecycle.live_without_approval().exists() is False


def test_new_content_of_a_version_that_was_set_back_needs_a_new_approval(flow):
    version = flow.versions.get()
    FlowVersion.objects.filter(pk=version.pk).update(status=VersionStatus.DRAFT)
    service.save_draft(flow, _content("changed"), principal=STAFF)
    submitted = lifecycle.submit(flow, principal=STAFF)

    lifecycle.approve(flow, submitted.definition_hash, principal=SECOND_APPROVER)

    assert submitted.pk == version.pk
    assert _record(version) == (
        submitted.definition_hash,
        ApprovalBasis.APPROVED,
        SECOND_APPROVER.kind,
        SECOND_APPROVER.id,
    )


# --------------------------------------------------------------------------- two at once


@pytest.mark.django_db(transaction=True)
def test_two_approvals_at_once_publish_once(flow, submitted):
    def approve(principal):
        try:
            lifecycle.approve(flow, submitted.definition_hash, principal=principal)
        except NotSubmitted:
            return None
        return principal.id

    with crew(2) as at_once:
        results = at_once(lambda: approve(APPROVER), lambda: approve(SECOND_APPROVER))

    (winner,) = [result for result in results if result]
    assert _record(submitted) == (
        submitted.definition_hash,
        ApprovalBasis.APPROVED,
        "user",
        winner,
    )
    event = FlowChangeEvent.objects.get()
    assert (event.action, event.actor_id) == (FlowChangeAction.PUBLISH, winner)
    assert Flow.objects.get().active_version_id == submitted.pk


@pytest.mark.django_db(transaction=True)
def test_approve_and_edit_at_once_never_publish_something_else(scope):
    flow = service.create_flow(scope, SLUG)
    approved_so_far = None

    def approve(definition_hash):
        try:
            lifecycle.approve(flow, definition_hash, principal=APPROVER)
        except NotSubmitted:
            return False
        return True

    with crew(2) as at_once:
        for number in range(50):
            service.save_draft(flow, _content(f"seen_{number}"), principal=STAFF)
            seen = lifecycle.submit(flow, principal=STAFF)

            is_approved, edited = at_once(
                lambda seen=seen: approve(seen.definition_hash),
                lambda number=number: service.save_draft(
                    flow, _content(f"edited_{number}"), principal=STAFF
                ),
            )

            if is_approved:
                approved_so_far = seen
            # The edit came first and cancelled the submission, or it went into a new draft.
            assert (edited.pk != seen.pk) is is_approved
            active = Flow.objects.select_related("active_version").get().active_version
            assert (active and active.pk) == (approved_so_far and approved_so_far.pk)
            if active:
                assert active.definition == approved_so_far.definition
                assert active.definition_hash == canonical_hash(active.definition)
                assert _record(active)[:2] == (active.definition_hash, ApprovalBasis.APPROVED)
    assert lifecycle.live_without_approval().exists() is False


# ----------------------------------------------------------------- migration and rolling deploy


def _publish_like_the_previous_release(flow, version):
    """It sets no approval, and the trigger of 0022 does not know who approves."""
    with connection.cursor() as cursor:
        cursor.execute(
            "UPDATE rule_engine_flowversion SET status = 'PUBLISHED', definition_hash = %s,"
            " published_at = now() WHERE id = %s",
            [canonical_hash(version.definition), version.pk],
        )
        cursor.execute(
            "UPDATE rule_engine_flow SET active_version_id = %s WHERE id = %s",
            [version.pk, flow.pk],
        )


def test_previous_release_can_still_publish(flow):
    draft = service.create_draft(flow, _content("new"))

    _publish_like_the_previous_release(flow, draft)

    assert _record(draft) == (
        canonical_hash(draft.definition),
        ApprovalBasis.BEFORE_APPROVAL,
        "",
        "",
    )


@pytest.mark.django_db(transaction=True)
def test_migration_takes_editors_from_the_history_again(flow, submitted):
    service.create_draft(flow, _content("newer"), principal=AUTHOR_AND_APPROVER)
    before = set(FlowDraftEditor.objects.values_list("version_id", "editor_kind", "editor_id"))
    live = flow.versions.get(number=1)
    FlowDraftEditor.objects.filter(editor_id=AUTHOR_AND_APPROVER.id).delete()
    assert FlowDraftEditor.objects.filter(version=submitted).exists() is True

    with tables_as_of(BEFORE):
        pass

    after = FlowDraftEditor.objects.values_list("version_id", "editor_kind", "editor_id")
    assert set(after) == before
    assert len(after) == len(before)
    assert FlowDraftEditor.objects.filter(version=live).count() == 1


@pytest.mark.django_db(transaction=True)
def test_going_back_leaves_no_record_that_claims_an_unknown_approver(flow):
    version = flow.versions.get()
    try:
        migrate_to(BEFORE)
        with connection.cursor() as cursor:
            cursor.execute("SELECT basis FROM rule_engine_flowapproval")
            assert cursor.fetchall() == [(ApprovalBasis.BEFORE_APPROVAL,)]
    finally:
        migrate_to_latest()

    assert _record(version) == (version.definition_hash, ApprovalBasis.BEFORE_APPROVAL, "", "")


@pytest.mark.parametrize(
    "values",
    [
        {"basis": ApprovalBasis.APPROVED, "approved_by_id": ""},
        {"basis": ApprovalBasis.APPROVAL_OFF},
        {"basis": ApprovalBasis.BEFORE_APPROVAL},
    ],
)
def test_database_wants_a_name_exactly_when_a_person_approved(flow, values):
    before = _stored()

    with pytest.raises(IntegrityError), transaction.atomic():
        FlowApproval.objects.update(**values)

    assert _stored() == before
