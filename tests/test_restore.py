"""One operator disables or enables a flow, or restores a version (AD-23, ADR 0045 point 8)."""

import json

import pytest

from flow_common.errors import (
    ApprovalRequired,
    ContractMismatch,
    FlowErrorCode,
    FlowInactive,
    PermissionDenied,
)
from flow_common.principal import Principal
from flow_core.authoring import lifecycle
from flow_core.execution import service
from flow_core.models import (
    ApprovalBasis,
    Flow,
    FlowApproval,
    FlowChangeAction,
    FlowChangeEvent,
    FlowDraftEditor,
    FlowRun,
    FlowVersion,
    KeyState,
    RunStatus,
    VersionStatus,
)

from . import hooks
from .flows import keyed_flow
from .hooks import APPROVER, OPERATOR, STAFF
from .second_person import publish
from .threads import crew

SLUG = "order"
REASON = "Version 2 charges twice."
SECOND_OPERATOR = Principal(kind="user", id="10", permissions=OPERATOR.permissions)
ORDER = {"order_id": "7"}
PATHS = ["disable/", "enable/", "restore/"]


def _content(name, fields=()):
    """Without ``fields``, two of them differ in one variable, which is no change of contract."""
    return {
        "input": {"fields": [{"name": field, "type": "string"} for field in fields]},
        "start": "c",
        "steps": {
            "c": {"type": "compute", "set": {name: "1"}, "next": "e"},
            "e": {"type": "end", "outcome": "ok"},
        },
    }


def _post(client, path, data, token="operator"):
    return client.post(
        f"/flows/flows/{SLUG}/{path}",
        data=json.dumps(data),
        content_type="application/json",
        headers={"Authorization": f"Bearer {token}"} if token else {},
    )


def _restore(client, number, **data):
    return _post(client, "restore/", {"version": number, "reason": REASON, **data})


def _stored():
    return [
        list(model.objects.order_by("pk").values())
        for model in (Flow, FlowVersion, FlowDraftEditor, FlowApproval, FlowChangeEvent)
    ]


def _refused(response, status, code, message, before):
    assert response.status_code == status
    assert response.json() == {"error": {"code": code.value, "message": message}}
    assert _stored() == before


def _live():
    return Flow.objects.get().active_version.number


def _set_basis(version, basis):
    """Only an approved version names a person."""
    is_approved = basis == ApprovalBasis.APPROVED
    FlowApproval.objects.filter(version=version).update(
        basis=basis,
        approved_by_kind=APPROVER.kind if is_approved else "",
        approved_by_id=APPROVER.id if is_approved else "",
    )


@pytest.fixture
def flow(db, scope):
    """Version 2 is live and version 1 was live before. The history is empty."""
    flow = service.create_flow(scope, SLUG)
    publish(flow, _content("first"))
    publish(flow, _content("second"))
    FlowChangeEvent.objects.all().delete()
    return flow


@pytest.fixture
def first(flow):
    return flow.versions.get(number=1)


# --------------------------------------------------------------------------- what they do


def test_disabled_flow_refuses_new_runs_until_it_is_enabled(client, flow, start):
    disabled = _post(client, "disable/", {"reason": REASON})

    assert (disabled.status_code, disabled.json()["flow"]["enabled"]) == (200, False)
    with pytest.raises(FlowInactive, match=f"^Flow is not active: {SLUG}$"):
        start(flow)
    assert FlowRun.objects.exists() is False

    enabled = _post(client, "enable/", {"reason": "Fixed."})

    assert (enabled.status_code, enabled.json()["flow"]["enabled"]) == (200, True)
    assert start(flow).status == RunStatus.SUCCEEDED
    events = FlowChangeEvent.objects.order_by("pk")
    assert list(events.values_list("action", "actor_kind", "actor_id", "reason")) == [
        (FlowChangeAction.DISABLE, OPERATOR.kind, OPERATOR.id, REASON),
        (FlowChangeAction.ENABLE, OPERATOR.kind, OPERATOR.id, "Fixed."),
    ]


def test_new_runs_use_the_restored_version(client, flow, first, start):
    second = flow.versions.get(number=2)
    record = FlowApproval.objects.filter(version=first).values().get()

    response = _restore(client, first.number)

    first.refresh_from_db()
    second.refresh_from_db()
    assert response.status_code == 200
    assert response.json()["version"]["number"] == first.number
    assert response.json()["version"]["status"] == VersionStatus.PUBLISHED
    assert (first.status, second.status) == (VersionStatus.PUBLISHED, VersionStatus.ARCHIVED)
    assert start(flow).version_id == first.pk
    assert FlowApproval.objects.filter(version=first).values().get() == record
    event = FlowChangeEvent.objects.get()
    assert (event.action, event.version_id) == (FlowChangeAction.RESTORE, first.pk)
    assert (event.actor_kind, event.actor_id) == (OPERATOR.kind, OPERATOR.id)
    assert event.reason == REASON
    assert (event.hash_before, event.hash_after) == (first.definition_hash,) * 2


def test_restoring_does_not_enable_a_disabled_flow(client, flow, first):
    service.set_enabled(flow, False)

    assert _restore(client, first.number).status_code == 200

    assert (Flow.objects.get().enabled, _live()) == (False, first.number)


# ------------------------------------------------------------------------------- who may

MAY = [
    ("nobody", None, "acme_scope", 401),
    ("may_only_run", "viewer", "acme_scope", 403),
    ("composer", "composer", "acme_scope", 403),
    ("author", "staff", "acme_scope", 403),
    ("approver", "approver", "acme_scope", 403),
    ("author_and_approver", "author-and-approver", "acme_scope", 403),
    ("auditor", "auditor", "acme_scope", 403),
    ("operator_of_another_scope", "operator", "other_scope", 404),
    ("operator", "operator", "acme_scope", 200),
]


@pytest.mark.parametrize("path", PATHS)
@pytest.mark.parametrize(("_case", "token", "scope_resolver", "status"), MAY)
def test_who_may(client, flow, settings, path, _case, token, scope_resolver, status):
    if path == "enable/":
        service.set_enabled(flow, False)
    settings.RULE_ENGINE_SCOPE_RESOLVER = f"tests.hooks.{scope_resolver}"
    before = _stored()

    response = _post(client, path, {"version": 1, "reason": REASON}, token)

    assert response.status_code == status
    assert ("error" in response.json()) is (status != 200)
    assert (_stored() == before) is (status != 200)


@pytest.mark.parametrize(
    ("_case", "principal", "message"),
    [
        ("without_the_permission", STAFF, "Permission denied."),
        (
            "without_an_id",
            Principal(kind="user", id="", permissions=OPERATOR.permissions),
            "To disable, enable or restore a flow, a principal needs an id.",
        ),
    ],
)
def test_service_asks_who_restores_too(flow, _case, principal, message):
    before = _stored()

    with pytest.raises(PermissionDenied) as caught:
        lifecycle.restore(flow, 1, REASON, principal=principal)

    assert caught.value.message == message
    assert _stored() == before


@pytest.mark.parametrize("path", ["disable/", "enable/"])
def test_operator_without_an_id_is_refused(client, flow, monkeypatch, path):
    nameless = Principal(kind="user", id="", permissions=OPERATOR.permissions)
    monkeypatch.setitem(hooks.TOKENS, "operator", nameless)
    service.set_enabled(flow, path == "disable/")
    before = _stored()

    response = _post(client, path, {"reason": REASON})

    message = "To disable, enable or restore a flow, a principal needs an id."
    _refused(response, 403, FlowErrorCode.FORBIDDEN, message, before)


# ---------------------------------------------------------------------------- what is asked


@pytest.mark.parametrize("path", PATHS)
@pytest.mark.parametrize(
    ("_case", "data"),
    [
        ("omitted", {}),
        ("null", {"reason": None}),
        ("empty", {"reason": ""}),
        ("blank", {"reason": " \n"}),
    ],
)
def test_reason_is_required(client, flow, path, _case, data):
    if path == "enable/":
        service.set_enabled(flow, False)
    before = _stored()

    response = _post(client, path, {"version": 1, **data})

    assert response.status_code == 400
    assert response.json()["error"]["code"] == FlowErrorCode.INVALID_INPUT.value
    assert response.json()["error"]["errors"] == [
        {"field": "reason", "message": "This field is required."}
    ]
    assert _stored() == before


@pytest.mark.parametrize("path", PATHS)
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
def test_reason_must_be_a_text_that_can_be_stored(client, flow, path, _case, reason):
    if path == "enable/":
        service.set_enabled(flow, False)
    before = _stored()

    response = _post(client, path, {"version": 1, "reason": reason})

    assert response.status_code == 400
    assert response.json()["error"]["code"] == FlowErrorCode.INVALID_INPUT.value
    assert response.json()["error"]["errors"] == [
        {"field": "reason", "message": "This must be a text without NUL or broken characters."}
    ]
    assert _stored() == before


@pytest.mark.parametrize("value", [None, "1", True, 1.0, [1]])
def test_version_must_be_a_number(client, flow, value):
    before = _stored()

    response = _restore(client, value)

    assert response.status_code == 400
    assert response.json()["error"]["errors"] == [
        {"field": "version", "message": "This must be the number of a version."}
    ]
    assert _stored() == before


# ------------------------------------------------------------------- what can be restored


def _submit(flow):
    return lifecycle.submit(flow, principal=STAFF)


def _reject(flow):
    _submit(flow)
    return lifecycle.reject(flow, REASON, principal=APPROVER)


@pytest.mark.parametrize("require_approval", [True, False])
@pytest.mark.parametrize(
    ("_case", "prepare"),
    [("draft", lambda flow: None), ("submitted", _submit), ("rejected", _reject)],
)
def test_version_that_is_not_published_cannot_be_restored(
    client, flow, settings, _case, prepare, require_approval
):
    settings.RULE_ENGINE_REQUIRE_APPROVAL = require_approval
    service.create_draft(flow, _content("third"), principal=STAFF)
    prepare(flow)
    before = _stored()

    response = _restore(client, 3)

    message = "Version 3 is not published. Only a version that was live before can be restored."
    _refused(response, 409, FlowErrorCode.NOT_RESTORABLE, message, before)
    assert _live() == 2


@pytest.mark.parametrize("number", [3, 0, -1, 10**30])
def test_unknown_version_is_not_found(client, flow, number):
    before = _stored()

    response = _restore(client, number)

    _refused(response, 404, FlowErrorCode.NOT_FOUND, f"The flow has no version {number}.", before)


def test_version_of_another_flow_is_not_found(client, flow, scope):
    other = service.create_flow(scope, "other")
    for name in ("a", "b", "c"):
        publish(other, _content(name))
    before = _stored()

    assert _restore(client, 3).status_code == 404

    assert _stored() == before


NOT_APPROVED = (
    "Version 1 has no approval that counts now. Save its definition as a new draft and submit it."
)
COUNTS = [
    (ApprovalBasis.APPROVED, True, True),
    (ApprovalBasis.BEFORE_APPROVAL, True, True),
    (ApprovalBasis.APPROVAL_OFF, True, False),
    (ApprovalBasis.APPROVED, False, True),
    (ApprovalBasis.BEFORE_APPROVAL, False, True),
    (ApprovalBasis.APPROVAL_OFF, False, True),
]


@pytest.mark.parametrize(("basis", "require_approval", "counts"), COUNTS)
def test_which_approvals_count_for_a_restore(
    client, flow, first, settings, basis, require_approval, counts
):
    settings.RULE_ENGINE_REQUIRE_APPROVAL = require_approval
    _set_basis(first, basis)
    before = _stored()

    response = _restore(client, first.number)

    if counts:
        assert (response.status_code, _live()) == (200, first.number)
    else:
        _refused(response, 409, FlowErrorCode.APPROVAL_REQUIRED, NOT_APPROVED, before)


@pytest.mark.parametrize(("basis", "require_approval", "counts"), COUNTS)
def test_same_approvals_count_when_it_is_published_again(
    flow, first, settings, basis, require_approval, counts
):
    settings.RULE_ENGINE_REQUIRE_APPROVAL = require_approval
    _set_basis(first, basis)
    before = _stored()

    if counts:
        service.publish_version(first, principal=STAFF)
        assert _live() == first.number
        assert FlowApproval.objects.get(version=first).basis == basis
    else:
        with pytest.raises(ApprovalRequired) as caught:
            service.publish_version(first, principal=STAFF)
        assert caught.value.message == NOT_APPROVED
        assert _stored() == before


@pytest.mark.parametrize("require_approval", [True, False])
@pytest.mark.parametrize(
    ("_case", "break_it"),
    [
        ("no_record", lambda records: records.delete()),
        ("record_of_another_hash", lambda records: records.update(definition_hash="ab" * 32)),
    ],
)
def test_version_without_a_record_for_its_hash_cannot_be_restored(
    client, flow, first, settings, _case, break_it, require_approval
):
    settings.RULE_ENGINE_REQUIRE_APPROVAL = require_approval
    break_it(FlowApproval.objects.filter(version=first))
    before = _stored()

    response = _restore(client, first.number)

    _refused(response, 409, FlowErrorCode.APPROVAL_REQUIRED, NOT_APPROVED, before)


@pytest.mark.parametrize("value", [None, False, "true", 1])
def test_older_contract_must_be_acknowledged(client, flow, value):
    publish(flow, _content("third", fields=["a"]))
    publish(flow, _content("fourth"), acknowledge_breaking=True)
    publish(flow, _content("fifth", fields=["a"]))
    before = _stored()

    refused = _restore(client, 4, acknowledge_breaking=value)

    assert refused.status_code == 409
    assert refused.json()["error"] == {
        "code": "BREAKING_CHANGE",
        "message": "The change breaks the current contract.",
        "changes": ["input field removed: a"],
    }
    assert _stored() == before
    accepted = _restore(client, 4, acknowledge_breaking=True)
    assert accepted.status_code == 200
    assert _live() == 4


@pytest.fixture
def two_contracts(flow):
    """Versions 1 to 3 have contract 1. Version 4 is live and has contract 2."""
    publish(flow, _content("third", fields=["a"]))
    return publish(flow, _content("fourth"), acknowledge_breaking=True)


def _majors():
    return list(FlowVersion.objects.order_by("number").values_list("contract_major", flat=True))


def test_restored_version_has_its_old_contract_number(client, flow, two_contracts, start):
    """Callers that send the number they know work again, and those of the newer one do not."""
    assert _majors() == [1, 1, 1, 2]

    restored = _restore(client, 3, acknowledge_breaking=True)

    assert restored.json()["version"]["contract_major"] == 1
    assert _majors() == [1, 1, 1, 2]
    assert start(flow, {"a": "x"}, contract_major=1).version.number == 3
    with pytest.raises(ContractMismatch, match="^Flow contract is major 1, caller expects 2$"):
        start(flow, {"a": "x"}, contract_major=2)

    _restore(client, 4, acknowledge_breaking=True)

    assert _majors() == [1, 1, 1, 2]
    assert start(flow, contract_major=2).version.number == 4


def test_number_of_a_contract_is_never_used_for_another_one(client, flow, two_contracts):
    _restore(client, 3, acknowledge_breaking=True)

    same = publish(flow, _content("fifth", fields=["a"]))
    other = publish(flow, _content("sixth", fields=["b"]), acknowledge_breaking=True)

    assert (same.contract_major, other.contract_major) == (1, 3)


def test_version_published_again_in_python_has_its_old_contract_number(flow, two_contracts):
    old = flow.versions.get(number=3)

    assert service.publish_version(old, acknowledge_breaking=True).contract_major == 1


def test_version_whose_contract_this_release_reads_differently_is_numbered_like_a_new_one(
    client, flow, two_contracts
):
    third = flow.versions.filter(number=3)
    manifest = third.get().manifest
    third.update(manifest={**manifest, "outcomes": [*manifest["outcomes"], "was_there"]})

    restored = _restore(client, 3, acknowledge_breaking=True)

    # It breaks nothing that callers of the live contract use.
    assert restored.json()["version"]["contract_major"] == two_contracts.contract_major == 2


def test_version_that_became_invalid_is_not_restored(client, scope, connector):
    call = {
        "type": "request",
        "connector": connector.name,
        "kind": "rest",
        "method": "GET",
        "path": "/api/x",
        "next": "c",
    }
    flow = service.create_flow(scope, SLUG)
    publish(flow, {"start": "call", "steps": {"call": call, **_content("first")["steps"]}})
    publish(flow, _content("second"))
    connector.delete()
    before = _stored()

    response = _restore(client, 1)

    assert (response.status_code, response.json()["error"]["code"]) == (422, "PUBLISH_INVALID")
    assert _stored() == before


# -------------------------------------------------------------------------- asked twice


@pytest.mark.parametrize("path", PATHS)
def test_second_request_changes_nothing(client, flow, path):
    if path == "enable/":
        service.set_enabled(flow, False)
    FlowChangeEvent.objects.all().delete()
    data = {"version": 1, "reason": REASON}
    done = _post(client, path, data)
    before = _stored()

    again = _post(client, path, {**data, "reason": "Again."})

    assert (done.status_code, again.status_code) == (200, 200)
    assert again.json() == done.json()
    assert _stored() == before
    assert FlowChangeEvent.objects.get().reason == REASON


def test_live_version_is_restored_already_whatever_allowed_it(client, flow):
    """Nothing goes live, so nothing has to be approved."""
    _set_basis(flow.versions.get(number=2), ApprovalBasis.APPROVAL_OFF)
    before = _stored()

    assert _restore(client, 2).status_code == 200

    assert _stored() == before


# ---------------------------------------------------------------------------- open runs


@pytest.fixture
def busy(scope, start, settle):
    """Version 2 is live. One run of it works on an order, and the next one waits for that."""
    flow = service.create_flow(scope, SLUG, run_permission="flows.run")
    publish(flow, keyed_flow("queue"))
    publish(flow, keyed_flow("queue"))
    holder, waiting = start(flow, ORDER), start(flow, ORDER)
    settle()
    waiting.refresh_from_db()
    assert (waiting.status, waiting.key_state) == (RunStatus.QUEUED, KeyState.WAITING)
    return flow, holder, waiting


@pytest.mark.parametrize("path", ["disable/", "restore/"])
def test_open_and_waiting_runs_finish_on_their_version(
    client, busy, scope, principal, settle, path
):
    flow, *runs = busy
    second = flow.versions.get(number=2)

    assert _post(client, path, {"version": 1, "reason": REASON}).status_code == 200

    for run in runs:
        service.send_signal(scope, run.pk, "go", {}, principal=principal)
        settle()
        run.refresh_from_db()
        assert (run.status, run.version_id) == (RunStatus.SUCCEEDED, second.pk)


# -------------------------------------------------------------------------- two at once


@pytest.mark.django_db(transaction=True)
def test_two_restores_at_once_happen_one_after_the_other(flow):
    publish(flow, _content("third"))

    def restore(number, principal=OPERATOR):
        return lifecycle.restore(flow, number, REASON, principal=principal)

    with crew(2) as at_once:
        for _ in range(20):
            restore(3)
            FlowChangeEvent.objects.all().delete()

            at_once(lambda: restore(1), lambda: restore(2, SECOND_OPERATOR))

            events = list(
                FlowChangeEvent.objects.order_by("pk").values_list("version_number", "actor_id")
            )
            assert sorted(events) == [(1, OPERATOR.id), (2, SECOND_OPERATOR.id)]
            published = FlowVersion.objects.get(status=VersionStatus.PUBLISHED)
            assert published.number == _live() == events[-1][0]


@pytest.mark.django_db(transaction=True)
def test_two_restores_of_one_version_at_once_are_one(flow):
    def restore(number, principal=OPERATOR):
        return lifecycle.restore(flow, number, REASON, principal=principal).number

    with crew(2) as at_once:
        for _ in range(20):
            restore(2)
            FlowChangeEvent.objects.all().delete()

            assert at_once(lambda: restore(1), lambda: restore(1, SECOND_OPERATOR)) == [1, 1]

            assert FlowChangeEvent.objects.get().version_number == _live() == 1
