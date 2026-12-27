"""From draft to submission (AD-23, ADR 0045)."""

import copy
import json
import threading
from concurrent.futures import ThreadPoolExecutor

import pytest
from django.contrib.auth.models import User
from django.db import connection, connections, transaction

from flow_common import clock
from flow_common.errors import (
    AlreadySubmitted,
    FlowErrorCode,
    FlowNotFound,
    ImmutableVersionError,
    InvalidDefinition,
    PermissionDenied,
    VersionChanged,
)
from flow_common.hashing import canonical_hash
from flow_common.principal import SYSTEM, Principal
from flow_core.authoring import lifecycle
from flow_core.domain.semantics import versions
from flow_core.execution import service
from flow_core.models import (
    Flow,
    FlowChangeAction,
    FlowChangeEvent,
    FlowDraftEditor,
    FlowVersion,
    VersionStatus,
)

from . import hooks
from .flows import NOT_UNDONE
from .migrations_helper import migrate_to, migrate_to_latest
from .second_person import publish, publish_draft
from .threads import in_own_connection, wait_until_blocked

SIMPLE = {"start": "e", "steps": {"e": {"type": "end", "outcome": "ok"}}}
OTHER = {"start": "e", "steps": {"e": {"type": "end", "outcome": "other"}}}
INVALID = {
    "start": "a",
    "steps": {
        "a": {"type": "delay", "seconds": 1, "next": "x"},
        "b": {"type": "delay", "seconds": 1, "next": "y"},
    },
}
INVALID_ERRORS = ["steps.a: unknown step: x", "steps.b: unknown step: y"]
ANNA = Principal(kind="user", id="anna")
BEN = Principal(kind="user", id="ben")
CARA = Principal(kind="user", id="cara")
SLUG = "order"


def _call(client, method, path, data=None, token="staff"):
    return getattr(client, method)(
        f"/flows/flows/{SLUG}/{path}",
        headers={"Authorization": f"Bearer {token}"} if token else {},
        **(
            {"data": json.dumps(data or {}), "content_type": "application/json"}
            if method != "get"
            else {}
        ),
    )


def _save(client, definition, token="staff", layout=None):
    response = _call(
        client, "put", "draft/", {"definition": definition, "layout": layout or {}}, token
    )
    assert response.status_code == 200
    return response.json()["version"]


@pytest.fixture
def flow(db, scope):
    return service.create_flow(scope, SLUG)


@pytest.fixture
def draft(flow):
    """A draft that Anna wrote, and an empty history."""
    draft = service.create_draft(flow, SIMPLE, principal=ANNA)
    FlowChangeEvent.objects.all().delete()
    return draft


@pytest.fixture
def submitted(flow, draft):
    version = lifecycle.submit(flow, principal=BEN)
    FlowChangeEvent.objects.all().delete()
    return version


def _stored():
    return [
        list(model.objects.order_by("pk").values())
        for model in (Flow, FlowVersion, FlowDraftEditor, FlowChangeEvent)
    ]


def _result(version):
    """The outcome of the last step, which is what the definitions here differ in."""
    return version.definition["steps"]["e"]["outcome"]


def _people(*principals):
    """As ``lifecycle.editors`` names them: without their permissions, first edit first."""
    return [Principal(kind=principal.kind, id=principal.id) for principal in principals]


# ------------------------------------------------------------------------------- submitting


def test_submission_freezes_the_draft_and_names_everyone_involved(client, flow, time_travel):
    _save(client, OTHER, "staff")
    _save(client, SIMPLE, "second-author")
    FlowChangeEvent.objects.all().delete()
    time_travel(60)

    response = _call(client, "post", "submit/")

    version = FlowVersion.objects.get()
    assert response.status_code == 200
    assert version.status == VersionStatus.SUBMITTED
    assert _result(version) == "ok"
    assert version.definition_hash == canonical_hash(version.definition)
    assert version.semantics_version == versions.LATEST
    assert version.submitted_at == clock.now()
    assert (version.submitted_by_kind, version.submitted_by_id) == (
        hooks.STAFF.kind,
        hooks.STAFF.id,
    )
    assert lifecycle.editors(version) == _people(hooks.STAFF, hooks.SECOND_AUTHOR)
    assert response.json() == {
        "version": {
            "number": 1,
            "status": VersionStatus.SUBMITTED,
            "contract_major": 1,
            "requires_async": False,
            "published_at": None,
            "definition_hash": version.definition_hash,
            "submitted_at": version.submitted_at.isoformat(),
            "submitted_by": {"kind": hooks.STAFF.kind, "id": hooks.STAFF.id},
        },
        "editors": [
            {"kind": hooks.STAFF.kind, "id": hooks.STAFF.id},
            {"kind": hooks.SECOND_AUTHOR.kind, "id": hooks.SECOND_AUTHOR.id},
        ],
    }
    flow.refresh_from_db()
    assert flow.active_version_id is None


def test_submission_writes_one_event(flow, draft, time_travel):
    time_travel(60)

    version = lifecycle.submit(flow, principal=BEN)

    event = FlowChangeEvent.objects.get()
    assert event.action == FlowChangeAction.SUBMIT
    assert (event.actor_kind, event.actor_id) == (BEN.kind, BEN.id)
    assert (event.version_id, event.version_number) == (version.pk, version.number)
    assert event.created_at == clock.now()
    assert (event.hash_before, event.hash_after) == (
        canonical_hash(SIMPLE),
        version.definition_hash,
    )


def test_hash_is_that_of_the_stored_definition_also_if_postgres_changes_a_number(flow, connector):
    call = {
        "type": "request",
        "connector": connector.name,
        "kind": "rest",
        "method": "GET",
        "path": "/api/x",
        "retry": {"factor": 1e16},
        "next": "e",
    }
    definition = {"start": "c", "steps": {"c": call, **SIMPLE["steps"]}}
    service.create_draft(flow, definition, principal=ANNA)

    lifecycle.submit(flow, principal=hooks.STAFF)

    stored = FlowVersion.objects.get()
    assert stored.definition_hash == canonical_hash(stored.definition)


def _nothing(flow):
    pass


def _published(flow):
    publish(flow, SIMPLE)


@pytest.mark.parametrize(
    ("_case", "prepare", "status", "error"),
    [
        (
            "invalid",
            lambda flow: service.create_draft(flow, INVALID),
            400,
            {
                "code": FlowErrorCode.INVALID_DEFINITION,
                "message": "The definition is not valid.",
                "errors": INVALID_ERRORS,
            },
        ),
        (
            "not_a_definition",
            lambda flow: service.create_draft(flow, {"steps": {}}),
            400,
            {
                "code": FlowErrorCode.INVALID_DEFINITION,
                "message": "The definition is not valid.",
                "errors": ["start: Field required"],
            },
        ),
        (
            "no_version",
            _nothing,
            404,
            {"code": FlowErrorCode.NOT_FOUND, "message": "There is no draft to submit."},
        ),
        (
            "only_a_published_version",
            _published,
            404,
            {"code": FlowErrorCode.NOT_FOUND, "message": "There is no draft to submit."},
        ),
    ],
)
def test_refused_submission_changes_nothing(client, flow, _case, prepare, status, error):
    prepare(flow)
    before = _stored()

    response = _call(client, "post", "submit/")

    assert (response.status_code, response.json()) == (status, {"error": error})
    assert _stored() == before


def test_second_submission_is_refused_and_keeps_the_first(client, flow, submitted):
    service.create_draft(flow, OTHER)  # an older draft must not be submitted instead
    FlowVersion.objects.filter(pk=submitted.pk).update(number=9)
    before = _stored()

    response = _call(client, "post", "submit/")

    assert response.status_code == 409
    assert response.json()["error"] == {
        "code": FlowErrorCode.ALREADY_SUBMITTED,
        "message": "Version 9 is already submitted.",
    }
    assert _stored() == before


def test_unknown_flow_is_not_found(client, db):
    response = _call(client, "post", "submit/")

    assert response.status_code == 404
    assert response.json()["error"]["message"] == "Flow not found."


@pytest.mark.parametrize(
    ("_case", "token", "scope_resolver", "status"),
    [
        ("nobody", None, "acme_scope", 401),
        ("may_only_run", "viewer", "acme_scope", 403),
        ("approver", "approver", "acme_scope", 403),
        ("composer", "composer", "acme_scope", 200),
        ("author_of_another_scope", "staff", "other_scope", 404),
        ("author", "staff", "acme_scope", 200),
    ],
)
def test_who_may_submit(client, draft, settings, _case, token, scope_resolver, status):
    settings.RULE_ENGINE_SCOPE_RESOLVER = f"tests.hooks.{scope_resolver}"
    before = _stored()

    response = _call(client, "post", "submit/", token=token)

    assert response.status_code == status
    assert ("version" in response.json()) is (status == 200)
    assert (_stored() == before) is (status != 200)


@pytest.mark.parametrize("nobody", [SYSTEM, Principal(kind="user", id="")])
def test_submitter_must_have_an_id(flow, draft, nobody):
    """Otherwise nobody could tell later whether the approver is the same person."""
    before = _stored()

    with pytest.raises(PermissionDenied, match="^A submission needs a principal with an id.$"):
        lifecycle.submit(flow, principal=nobody)

    assert _stored() == before


# ------------------------------------------------------------------- editing a submission


def test_edit_after_submission_returns_it_to_draft(client, flow):
    _save(client, SIMPLE, "second-author")
    submitted = _call(client, "post", "submit/").json()["version"]
    FlowChangeEvent.objects.all().delete()

    edited = _save(client, OTHER, "staff")

    version = FlowVersion.objects.get()
    assert (edited["number"], edited["status"]) == (submitted["number"], VersionStatus.DRAFT)
    assert (edited["definition_hash"], edited["submitted_at"], edited["submitted_by"]) == (
        None,
        None,
        None,
    )
    assert (version.status, version.definition) == (VersionStatus.DRAFT, OTHER)
    assert (version.definition_hash, version.submitted_at) == ("", None)
    assert (version.submitted_by_kind, version.submitted_by_id) == ("", "")
    assert lifecycle.editors(version) == _people(hooks.SECOND_AUTHOR, hooks.STAFF)
    event = FlowChangeEvent.objects.get()
    assert (event.action, event.hash_before, event.hash_after) == (
        FlowChangeAction.EDIT,
        submitted["definition_hash"],
        canonical_hash(OTHER),
    )


@pytest.fixture
def admin(client, db):
    client.force_login(User.objects.create_superuser("root"))
    return client


def _by_admin(flow, version, admin):
    response = admin.post(
        f"/admin/rule_engine/flowversion/{version.pk}/change/",
        {"definition": json.dumps(OTHER), "layout": "{}", "submitted_by_id": "forged"},
    )
    assert response.status_code == 302


@pytest.mark.parametrize(
    ("_case", "edit"),
    [
        ("save_draft", lambda flow, v, _: service.save_draft(flow, OTHER, principal=CARA)),
        ("edit_draft", lambda flow, v, _: service.edit_draft(v, OTHER, principal=CARA)),
        (
            "layout_only",
            lambda flow, v, _: service.save_draft(flow, v.definition, {"x": 1}, principal=CARA),
        ),
        ("admin", _by_admin),
    ],
)
def test_every_way_to_edit_cancels_the_submission(flow, submitted, admin, _case, edit):
    edit(flow, submitted, admin)

    version = FlowVersion.objects.get()
    assert (version.status, version.definition_hash) == (VersionStatus.DRAFT, "")
    assert (version.submitted_at, version.submitted_by_id) == (None, "")
    assert FlowChangeEvent.objects.get().action == FlowChangeAction.EDIT
    assert FlowDraftEditor.objects.filter(version=version).count() == 2


def test_save_that_changes_nothing_keeps_the_submission(flow, submitted):
    before = _stored()

    service.save_draft(flow, submitted.definition, submitted.layout, principal=CARA)

    assert _stored() == before


def test_submitted_definition_cannot_be_changed_past_the_service(submitted):
    submitted.definition = OTHER

    with pytest.raises(ImmutableVersionError):
        submitted.save()

    assert _result(FlowVersion.objects.get()) == "ok"


def test_flow_detail_shows_the_submission_as_the_draft(client, flow, submitted):
    body = _call(client, "get", "").json()

    assert body["draft"] == {"definition": submitted.definition, "layout": {}}
    assert body["versions"][0]["submitted_by"] == {"kind": BEN.kind, "id": BEN.id}


# ----------------------------------------------------------------- who counts as an editor


def test_editor_stays_after_others_edit_and_after_every_submission(flow, draft):
    lifecycle.submit(flow, principal=BEN)
    service.save_draft(flow, OTHER, principal=BEN)
    lifecycle.submit(flow, principal=BEN)
    service.save_draft(flow, SIMPLE, principal=CARA)
    version = lifecycle.submit(flow, principal=CARA)

    assert lifecycle.editors(version) == _people(ANNA, BEN, CARA)


def test_editor_stays_when_the_definition_is_copied_to_a_new_draft(flow, draft):
    copy = service.create_draft(flow, OTHER, principal=BEN)
    service.edit_draft(draft, SIMPLE, {"later": 1}, principal=CARA)
    service.edit_draft(copy, SIMPLE, principal=BEN)

    submitted = lifecycle.submit(flow, principal=BEN)

    assert submitted.pk == copy.pk
    assert lifecycle.editors(submitted) == _people(ANNA, BEN, CARA)


def test_editors_of_what_is_live_do_not_count_for_the_next_version(flow, draft):
    publish_draft(flow)
    following = service.create_draft(flow, OTHER, principal=BEN)

    assert lifecycle.editors(following) == _people(BEN)
    draft.refresh_from_db()
    assert lifecycle.editors(draft) == _people(ANNA, BEN)


@pytest.mark.usefixtures("approval_off")
@pytest.mark.parametrize("submit_first", [True, False])
def test_editor_stays_when_the_draft_that_was_copied_goes_live(flow, draft, submit_first):
    """What Anna wrote may be in the copy only: she may have changed her own draft since."""
    copy = service.create_draft(flow, SIMPLE, principal=BEN)
    if submit_first:
        lifecycle.submit(flow, principal=BEN)
    service.publish_version(draft)
    if not submit_first:
        lifecycle.submit(flow, principal=BEN)

    assert lifecycle.editors(copy) == _people(BEN, ANNA)


def test_submission_keeps_the_editors_of_a_draft_that_is_deleted(flow, draft):
    copy = service.create_draft(flow, SIMPLE, principal=BEN)
    lifecycle.submit(flow, principal=BEN)

    draft.delete()

    assert set(lifecycle.editors(copy)) == set(_people(ANNA, BEN))


def test_edit_without_a_person_is_remembered_as_such(flow, draft):
    service.save_draft(flow, OTHER)

    assert lifecycle.editors(draft) == _people(ANNA, SYSTEM)


def test_same_id_of_another_kind_is_another_editor(flow, draft):
    app = Principal(kind="app", id=ANNA.id)
    service.save_draft(flow, OTHER, principal=app)

    assert lifecycle.editors(draft) == _people(ANNA, app)


def test_save_that_changes_nothing_makes_nobody_an_editor(flow, draft):
    service.save_draft(flow, SIMPLE, principal=BEN)

    assert lifecycle.editors(draft) == _people(ANNA)


# -------------------------------------------------------- what changes before approving


REVIEWED = {
    "input": {
        "fields": [
            {"name": "order_id", "type": "string"},
            {"name": "amount", "type": "integer"},
        ]
    },
    "start": "check",
    "steps": {
        "check": {
            "type": "decision",
            "cases": [{"when": {"ref": "$.input.amount", "op": "gt", "value": 10}, "goto": "load"}],
            "default": "note",
        },
        "load": {
            "type": "request",
            "connector": "shop",
            "kind": "rest",
            "method": "GET",
            "path": "/api/x",
            "next": "wait",
        },
        "wait": {
            "type": "await_signal",
            "signal": "go",
            "send_permission": "flows.signal",
            "next": "note",
        },
        "note": {
            "type": "action",
            "action": "test.reserve",
            "with": {"sku": "a", "quantity": 1},
            "undo": "none",
            "undo_reason": "stock is counted every night",
            "next": "e",
        },
        **SIMPLE["steps"],
    },
}


@pytest.fixture
def second_connector(connector):
    return service.save_connector(
        connector.scope,
        "second-shop",
        base_url=connector.base_url,
        allowed_methods=connector.allowed_methods,
        allowed_path_prefixes=connector.allowed_path_prefixes,
        auth_profiles=connector.auth_profiles,
    )


def _five_edits(connector_name):
    """The path of each edit, and its area and values in ``REVIEWED`` and in the new version."""
    return {
        ("input", "fields", "amount", "type"): ("CONTRACT", "integer", "decimal"),
        ("steps", "check", "cases", 0, "when", "value"): ("STEP", 10, 500),
        ("steps", "load", "connector"): ("CONNECTOR", "shop", connector_name),
        ("steps", "wait", "send_permission"): ("PERMISSION", "flows.signal", "flows.admin"),
        ("steps", "note", "undo_reason"): ("UNDO", "stock is counted every night", "too small"),
    }


def _edited(edits):
    definition = copy.deepcopy(REVIEWED)
    for path, (_, _, value) in edits.items():
        part = definition
        for key in path[:-1]:
            named = isinstance(part, list) and isinstance(key, str)
            part = next(item for item in part if item["name"] == key) if named else part[key]
        part[path[-1]] = value
    return definition


@pytest.mark.parametrize("is_submitted", [False, True])
def test_diff_shows_exactly_what_was_edited(client, flow, second_connector, is_submitted):
    """The live version has every default written out and the draft has not. That is no change."""
    live = publish(flow, REVIEWED)
    edits = _five_edits(second_connector.name)
    draft = service.create_draft(flow, _edited(edits), principal=ANNA)
    if is_submitted:
        draft = lifecycle.submit(flow, principal=hooks.STAFF)
    before = _stored()

    response = _call(client, "get", "diff/", token="approver")

    body = response.json()
    assert response.status_code == 200
    assert sorted(body) == ["changes", "draft", "live"]
    assert (body["live"]["number"], body["live"]["definition_hash"]) == (
        live.number,
        live.definition_hash,
    )
    assert (body["draft"]["number"], body["draft"]["status"]) == (draft.number, draft.status)
    assert body["draft"]["definition_hash"] == (draft.definition_hash or None)
    shown = {
        tuple(change["path"]): (change["area"], change["before"], change["after"])
        for change in body["changes"]
    }
    assert shown == edits
    assert [change["change"] for change in body["changes"]] == ["CHANGED"] * len(edits)
    assert _stored() == before


def test_diff_of_the_first_version_shows_everything_as_added(client, flow, connector):
    service.create_draft(flow, REVIEWED, principal=ANNA)

    body = _call(client, "get", "diff/").json()

    assert body["live"] is None
    assert {(change["change"], change["before"]) for change in body["changes"]} == {("ADDED", None)}
    paths = [tuple(change["path"]) for change in body["changes"]]
    assert len(paths) == len(set(paths))
    assert set(paths) == {
        ("limits",),
        ("correlation",),
        ("concurrency",),
        ("start",),
        ("input", "fields", "order_id"),
        ("input", "fields", "amount"),
        *(("steps", key) for key in REVIEWED["steps"]),
        ("steps", "load", "connector"),
        ("steps", "wait", "signal"),
        ("steps", "wait", "payload"),
        ("steps", "wait", "send_permission"),
        ("steps", "note", "undo"),
        ("steps", "note", "undo_reason"),
        ("steps", "e", "outcome"),
    }


def test_diff_of_two_identical_versions_is_empty(client, flow, connector):
    publish(flow, REVIEWED)
    service.create_draft(flow, REVIEWED, {"moved": 1}, principal=ANNA)

    response = _call(client, "get", "diff/")

    assert (response.status_code, response.json()["changes"]) == (200, [])


def test_diff_shows_the_permission_that_an_action_needs(client, flow):
    call = {"type": "action", "action": "test.protected", **NOT_UNDONE, "next": "e"}
    publish(flow, SIMPLE)
    service.create_draft(flow, {"start": "p", "steps": {"p": call, **SIMPLE["steps"]}})

    changes = _call(client, "get", "diff/").json()["changes"]

    assert [change for change in changes if change["area"] == "PERMISSION"] == [
        {
            "area": "PERMISSION",
            "change": "ADDED",
            "path": ["steps", "p", "action", "permission"],
            "before": None,
            "after": "flows.admin",
        }
    ]


def test_diff_with_a_live_version_that_this_release_cannot_read(client, flow, draft):
    live = publish_draft(flow)
    unreadable = {**live.definition, "of_an_old_release": 1}
    FlowVersion.objects.filter(pk=draft.pk).update(definition=unreadable)
    service.create_draft(flow, SIMPLE)

    response = _call(client, "get", "diff/")

    assert response.status_code == 200
    assert response.json()["changes"] == [
        {
            "area": "FLOW",
            "change": "REMOVED",
            "path": ["of_an_old_release"],
            "before": 1,
            "after": None,
        }
    ]


@pytest.mark.parametrize(
    ("_case", "prepare", "status", "error"),
    [
        (
            "not_a_definition",
            lambda flow: service.create_draft(flow, {"steps": {}}),
            400,
            {
                "code": FlowErrorCode.INVALID_DEFINITION,
                "message": "The definition is not valid.",
                "errors": ["start: Field required"],
            },
        ),
        (
            "only_a_published_version",
            _published,
            404,
            {"code": FlowErrorCode.NOT_FOUND, "message": "There is no draft to compare."},
        ),
    ],
)
def test_refused_diff(client, flow, _case, prepare, status, error):
    prepare(flow)

    response = _call(client, "get", "diff/")

    assert (response.status_code, response.json()) == (status, {"error": error})


@pytest.mark.parametrize(
    ("_case", "token", "scope_resolver", "status"),
    [
        ("nobody", None, "acme_scope", 401),
        ("may_only_run", "viewer", "acme_scope", 403),
        ("composer", "composer", "acme_scope", 200),
        ("author", "staff", "acme_scope", 200),
        ("approver", "approver", "acme_scope", 200),
        ("author_of_another_scope", "staff", "other_scope", 404),
    ],
)
def test_who_may_see_the_diff(client, draft, settings, _case, token, scope_resolver, status):
    settings.RULE_ENGINE_SCOPE_RESOLVER = f"tests.hooks.{scope_resolver}"

    response = _call(client, "get", "diff/", token=token)

    assert response.status_code == status
    assert ("changes" in response.json()) is (status == 200)
    assert ("error" in response.json()) is (status != 200)


# ------------------------------------------------------------- publishing with approval off


@pytest.mark.usefixtures("approval_off")
def test_publishing_a_submission_directly_keeps_what_was_frozen(client, flow, submitted):
    response = _call(client, "post", "publish/")

    version = FlowVersion.objects.get()
    flow.refresh_from_db()
    assert response.status_code == 200
    assert (version.status, flow.active_version_id) == (VersionStatus.PUBLISHED, version.pk)
    assert version.definition == submitted.definition
    assert version.definition_hash == submitted.definition_hash
    assert (version.submitted_by_id, version.submitted_at) == (BEN.id, submitted.submitted_at)


@pytest.fixture
def after_it_was_read(monkeypatch):
    """Let something happen after ``publish/`` has read the draft and before it locks the flow."""

    def go(happens):
        read = lifecycle.newest_open

        def newest_open(flow):
            found = read(flow)
            monkeypatch.setattr(lifecycle, "newest_open", read)
            happens()
            return found

        monkeypatch.setattr(lifecycle, "newest_open", newest_open)

    return go


@pytest.mark.usefixtures("approval_off")
@pytest.mark.parametrize("state", ["draft", "submitted"])
def test_edit_right_before_the_publication_is_not_lost(
    request, client, flow, after_it_was_read, state
):
    request.getfixturevalue(state)
    stored = []

    def edit():
        service.save_draft(flow, OTHER, principal=CARA)
        stored.extend(_stored())

    after_it_was_read(edit)

    response = _call(client, "post", "publish/")

    assert response.status_code == 409
    assert response.json()["error"] == {
        "code": FlowErrorCode.VERSION_CHANGED,
        "message": "Version 1 was changed meanwhile. Read it again.",
    }
    assert _stored() == stored
    assert _result(FlowVersion.objects.get()) == "other"


@pytest.mark.usefixtures("approval_off")
def test_submission_right_before_the_publication_is_kept(client, flow, draft, after_it_was_read):
    """It holds the same content, so there is no reason to refuse."""
    after_it_was_read(lambda: lifecycle.submit(flow, principal=BEN))

    response = _call(client, "post", "publish/")

    version = FlowVersion.objects.get()
    assert (response.status_code, version.status) == (200, VersionStatus.PUBLISHED)
    assert version.submitted_by_id == BEN.id
    assert response.json()["version"]["submitted_at"] == version.submitted_at.isoformat()
    assert version.definition_hash == canonical_hash(version.definition)


@pytest.mark.usefixtures("approval_off")
@pytest.mark.parametrize("read_as", ["draft", "submitted"])
def test_object_that_was_read_before_an_edit_is_not_published(request, flow, read_as):
    old = request.getfixturevalue(read_as)
    service.save_draft(flow, OTHER, principal=CARA)
    before = _stored()

    with pytest.raises(VersionChanged, match="^Version 1 was changed meanwhile. Read it again.$"):
        service.publish_version(old)

    assert _stored() == before


@pytest.mark.usefixtures("approval_off")
def test_submission_keeps_the_behaviour_and_the_rules_it_was_checked_with(flow, monkeypatch):
    """Only from ``SAFE_UNDO`` on must an action say how it is undone."""
    reserve = {"type": "action", "action": "test.reserve", "with": {"sku": "a", "quantity": 1}}
    definition = {"start": "r", "steps": {"r": {**reserve, "next": "e"}, **SIMPLE["steps"]}}
    checked_with = versions.SAFE_UNDO - 1
    monkeypatch.setattr(versions, "LATEST", checked_with)
    service.create_draft(flow, definition, principal=ANNA)
    submitted = lifecycle.submit(flow, principal=hooks.STAFF)
    monkeypatch.setattr(versions, "LATEST", versions.SAFE_UNDO)

    assert service.publish_version(submitted).semantics_version == checked_with


@pytest.mark.usefixtures("approval_off")
def test_version_set_back_to_a_draft_is_published_with_the_hash_of_its_new_content(flow, draft):
    service.publish_version(draft)
    FlowVersion.objects.filter(pk=draft.pk).update(status=VersionStatus.DRAFT)
    lifecycle.submit(flow, principal=BEN)
    edited = service.save_draft(flow, OTHER, principal=BEN)
    assert edited.definition_hash == ""

    service.publish_version(edited, acknowledge_breaking=True)

    version = FlowVersion.objects.get()
    assert (version.status, _result(version)) == (VersionStatus.PUBLISHED, "other")
    assert version.definition_hash == canonical_hash(version.definition)


def test_status_can_only_move_along_the_lifecycle(submitted):
    with pytest.raises(ValueError, match="^A version cannot go from SUBMITTED to ARCHIVED.$"):
        lifecycle.move(submitted, VersionStatus.ARCHIVED)

    assert submitted.status == VersionStatus.SUBMITTED


# --------------------------------------------------------------------------- two at once


def _in_threads(*functions):
    barrier = threading.Barrier(len(functions))

    def call(function):
        try:
            barrier.wait(timeout=10)
            return function()
        finally:
            connections.close_all()

    with ThreadPoolExecutor(max_workers=len(functions)) as pool:
        return [future.result(timeout=30) for future in [pool.submit(call, f) for f in functions]]


def _outcome(number):
    return {"start": "e", "steps": {"e": {"type": "end", "outcome": f"o{number}"}}}


@pytest.mark.django_db(transaction=True)
def test_edit_and_submit_at_the_same_moment_never_freeze_something_else(scope):
    flow = service.create_flow(scope, SLUG)
    service.create_draft(flow, _outcome(0), principal=ANNA)

    for number in range(1, 51):
        _in_threads(
            lambda number=number: service.save_draft(flow, _outcome(number), principal=ANNA),
            lambda: lifecycle.submit(flow, principal=BEN),
        )

        version = FlowVersion.objects.get()
        # Both orders are fine: the edit was submitted, or it cancelled the submission.
        assert _result(version) == f"o{number}"
        is_submitted = version.status == VersionStatus.SUBMITTED
        assert version.definition_hash == (
            canonical_hash(version.definition) if is_submitted else ""
        )
        last = FlowChangeEvent.objects.latest("pk")
        assert last.action == (FlowChangeAction.SUBMIT if is_submitted else FlowChangeAction.EDIT)
        assert last.hash_after == canonical_hash(version.definition)
        if is_submitted:
            service.save_draft(flow, _outcome(0), principal=ANNA)


@pytest.mark.django_db(transaction=True)
def test_submission_waits_for_an_open_edit_and_freezes_its_result(scope):
    flow = service.create_flow(scope, SLUG)
    service.create_draft(flow, SIMPLE, principal=ANNA)

    with ThreadPoolExecutor(max_workers=1) as pool:
        with transaction.atomic():
            service.save_draft(flow, OTHER, principal=CARA)
            submission = pool.submit(in_own_connection, lambda: _submit(flow))
            wait_until_blocked()
        version = submission.result(timeout=30)

    assert version.status == VersionStatus.SUBMITTED
    assert _result(version) == "other"
    assert version.definition_hash == canonical_hash(FlowVersion.objects.get().definition)
    assert lifecycle.editors(version) == _people(ANNA, CARA)


def _submit(flow):
    return lifecycle.submit(flow, principal=BEN)


@pytest.mark.django_db(transaction=True)
def test_only_one_of_two_submissions_is_made(scope):
    flow = service.create_flow(scope, SLUG)
    service.create_draft(flow, SIMPLE, principal=ANNA)

    def submit(principal):
        try:
            return lifecycle.submit(flow, principal=principal).submitted_by_id
        except AlreadySubmitted:
            return None

    results = _in_threads(lambda: submit(BEN), lambda: submit(CARA))

    winner = FlowVersion.objects.get().submitted_by_id
    assert sorted(results, key=str) == sorted([None, winner], key=str)
    assert FlowChangeEvent.objects.get(action=FlowChangeAction.SUBMIT).actor_id == winner


# ------------------------------------------------------------------------------ migration


@pytest.mark.django_db(transaction=True)
def test_migration_takes_known_editors_from_the_history_and_back_ends_submissions(scope):
    flow = service.create_flow(scope, SLUG)
    service.create_draft(flow, SIMPLE, principal=ANNA)
    published = publish_draft(flow)
    service.create_draft(flow, SIMPLE, principal=ANNA)
    service.save_draft(flow, OTHER, principal=BEN)
    service.save_draft(flow, SIMPLE, principal=BEN)
    submitted = lifecycle.submit(flow, principal=CARA)

    try:
        migrate_to("0020_audit_anchor_indexes")
        with connection.cursor() as cursor:
            cursor.execute(
                "SELECT number, status, definition_hash FROM rule_engine_flowversion"
                " ORDER BY number"
            )
            assert cursor.fetchall() == [
                (1, VersionStatus.PUBLISHED, published.definition_hash),
                (2, VersionStatus.DRAFT, ""),
            ]
    finally:
        migrate_to_latest()

    assert lifecycle.editors(submitted) == _people(ANNA, BEN)
    assert FlowDraftEditor.objects.filter(version=published).exists() is False


@pytest.mark.django_db(transaction=True)
def test_worker_of_the_previous_release_can_still_write_a_draft(flow):
    with connection.cursor() as cursor:
        cursor.execute(
            "INSERT INTO rule_engine_flowversion (flow_id, number, status, definition,"
            " definition_hash, manifest, layout, contract_major, requires_async,"
            " semantics_version, created_at)"
            " VALUES (%s, 1, 'DRAFT', '{}', '', '{}', '{}', 1, false, 1, now())",
            [flow.pk],
        )

    version = FlowVersion.objects.get()
    assert (version.submitted_at, version.submitted_by_kind, version.submitted_by_id) == (
        None,
        "",
        "",
    )


def test_errors_of_the_service_are_engine_errors(flow):
    with pytest.raises(FlowNotFound):
        lifecycle.submit(flow, principal=BEN)
    service.create_draft(flow, INVALID)
    with pytest.raises(InvalidDefinition) as caught:
        lifecycle.submit(flow, principal=BEN)
    assert caught.value.errors == INVALID_ERRORS
