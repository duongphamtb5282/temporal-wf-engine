"""Every change to a flow leaves one event: who, when, and the hash before and after (AD-27)."""

import json
import threading
from concurrent.futures import ThreadPoolExecutor

import pytest
from django.contrib.auth.models import User
from django.db import IntegrityError, connection, connections, transaction
from django.db.migrations.executor import MigrationExecutor
from django.db.models import ProtectedError

from rule_engine import clock
from rule_engine.engine import service
from rule_engine.errors import (
    BreakingChangeError,
    ImmutableVersionError,
    PublishError,
)
from rule_engine.models import (
    ControlAction,
    Flow,
    FlowAudit,
    FlowChangeAction,
    FlowChangeEvent,
    FlowControlEvent,
    FlowRun,
    FlowVersion,
    RunStatus,
)
from rule_engine.principal import SYSTEM, Principal

from . import hooks
from .migrations_helper import (
    APP,
    migrate_to_latest,
    table_files,
    tables_as_of,
    wait_for_a_blocked_change,
)

AUTHOR = Principal(kind="app", id="42")
OPERATOR = Principal(kind="user", id="3", permissions=frozenset({"rule_engine.operate"}))
REASON = "the shop is closed"
SIMPLE = {"start": "e", "steps": {"e": {"type": "end", "outcome": "ok"}}}
OTHER = {"start": "e", "steps": {"e": {"type": "end", "outcome": "other"}}}
WITH_INPUT = {"input": {"fields": [{"name": "a", "type": "string"}]}, **SIMPLE}
WAITING = {
    "start": "wait",
    "steps": {
        "wait": {
            "type": "await_signal",
            "signal": "approval",
            "payload": {"fields": []},
            "send_permission": "",
            "next": "e",
        },
        "e": {"type": "end", "outcome": "ok"},
    },
}
BEFORE = "0011_sealed_audit_trail"
MIGRATION = "0012_change_history"
CONTROL_TABLE = "rule_engine_flowcontrolevent"

# One person changes everything here, so that each change is one event.
pytestmark = pytest.mark.usefixtures("approval_off")


def _definition_hash(definition):
    return service._canonical_hash(definition)


def _settings_hash(*, name="", description="", enabled=True, run_permission=""):
    return service._canonical_hash(
        {
            "name": name,
            "description": description,
            "enabled": enabled,
            "run_permission": run_permission,
        }
    )


@pytest.fixture
def flow(db, scope):
    """A flow with one draft and an empty history."""
    flow = service.create_flow(scope, "order")
    service.create_draft(flow, SIMPLE)
    FlowChangeEvent.objects.all().delete()
    return flow


@pytest.fixture
def draft(flow):
    return flow.versions.get()


@pytest.fixture
def published(draft):
    service.publish_version(draft)
    FlowChangeEvent.objects.all().delete()
    return draft


def _stored():
    return list(Flow.objects.values()), list(FlowVersion.objects.values())


def _hashes(events):
    return [(event.action, event.hash_before, event.hash_after) for event in events]


# ------------------------------------------------------------------------- one event for each change


def _create(flow):
    return service.create_flow("acme", "second", name="Second", principal=AUTHOR)


def _edit(flow):
    service.save_draft(flow, OTHER, principal=AUTHOR)


def _new_draft(flow):
    service.create_draft(flow, OTHER, principal=AUTHOR)


def _publish(flow):
    service.publish_version(flow.versions.get(), principal=AUTHOR)


def _enable(flow):
    Flow.objects.filter(pk=flow.pk).update(enabled=False)
    service.set_enabled(flow, True, principal=AUTHOR, reason=REASON)


def _disable(flow):
    service.set_enabled(flow, False, principal=AUTHOR, reason=REASON)


def _permission(flow):
    service.save_settings(flow, run_permission="orders.run", principal=AUTHOR, reason=REASON)


PUBLISHED_SIMPLE = {
    "input": {"fields": []},
    "output": {},
    "steps": {"e": {"type": "end", "outcome": "ok"}},
    "start": "e",
}


@pytest.mark.parametrize(
    ("_case", "change", "action", "number", "before", "after", "reason"),
    [
        ("create", _create, "CREATE", None, "", _settings_hash(name="Second"), ""),
        ("edit", _edit, "EDIT", 1, _definition_hash(SIMPLE), _definition_hash(OTHER), ""),
        ("new_draft", _new_draft, "EDIT", 2, "", _definition_hash(OTHER), ""),
        (
            "publish",
            _publish,
            "PUBLISH",
            1,
            _definition_hash(SIMPLE),
            None,
            "Published while approval was off",
        ),
        (
            "enable",
            _enable,
            "ENABLE",
            None,
            _settings_hash(enabled=False),
            _settings_hash(),
            REASON,
        ),
        (
            "disable",
            _disable,
            "DISABLE",
            None,
            _settings_hash(),
            _settings_hash(enabled=False),
            REASON,
        ),
        (
            "run_permission",
            _permission,
            "SETTINGS",
            None,
            _settings_hash(),
            _settings_hash(run_permission="orders.run"),
            REASON,
        ),
    ],
)
def test_change_writes_one_event(
    flow, time_travel, _case, change, action, number, before, after, reason
):
    time_travel(60)

    changed = change(flow) or flow

    event = FlowChangeEvent.objects.get()
    version = changed.versions.filter(number=number).first()
    if after is None:
        after = version.definition_hash
        assert len(after) == 64
    assert event.action == FlowChangeAction[action]
    assert (event.actor_kind, event.actor_id) == (AUTHOR.kind, AUTHOR.id)
    assert event.created_at == clock.now()
    assert (event.hash_before, event.hash_after) == (before, after)
    assert (event.scope, event.flow_id, event.flow_slug) == ("acme", changed.pk, changed.slug)
    assert event.version_number == number
    assert event.version_id == (version.pk if version else None)
    assert event.reason == reason


def test_events_of_a_version_form_a_chain_up_to_the_hash_in_the_trail(flow, principal):
    service.save_draft(flow, OTHER)
    service.save_draft(flow, WITH_INPUT)
    version = service.publish_version(flow.versions.get())
    service.start_run("acme", flow.slug, {}, principal=principal)

    first, second, publish = FlowChangeEvent.objects.order_by("pk")

    assert _hashes([first, second, publish]) == [
        ("EDIT", _definition_hash(SIMPLE), _definition_hash(OTHER)),
        ("EDIT", _definition_hash(OTHER), _definition_hash(WITH_INPUT)),
        ("PUBLISH", _definition_hash(WITH_INPUT), version.definition_hash),
    ]
    assert bytes(FlowAudit.objects.get().version_hash).hex() == publish.hash_after


def test_going_back_to_an_older_version_is_recorded(flow, published):
    old = published
    service.publish_version(service.create_draft(flow, SIMPLE))
    FlowChangeEvent.objects.all().delete()

    service.publish_version(FlowVersion.objects.get(pk=old.pk), principal=AUTHOR)

    event = FlowChangeEvent.objects.get()
    assert (event.action, event.version_id) == (FlowChangeAction.PUBLISH, old.pk)
    assert event.hash_before == event.hash_after == old.definition_hash


def test_change_of_the_layout_only_is_an_edit_of_the_same_definition(flow):
    service.save_draft(flow, SIMPLE, {"zoom": 2}, principal=AUTHOR)

    assert _hashes([FlowChangeEvent.objects.get()]) == [
        ("EDIT", _definition_hash(SIMPLE), _definition_hash(SIMPLE))
    ]
    assert flow.versions.get().layout == {"zoom": 2}


def test_host_code_without_a_principal_keeps_working(db):
    flow = service.create_flow("acme", "order")
    service.publish_version(service.create_draft(flow, SIMPLE))
    service.save_draft(flow, OTHER)
    service.set_enabled(flow, False)
    service.save_settings(flow, name="Order")

    assert SYSTEM.kind == "system"
    assert list(
        FlowChangeEvent.objects.order_by("pk").values_list("action", "actor_kind", "actor_id")
    ) == [
        (action, SYSTEM.kind, SYSTEM.id)
        for action in ("CREATE", "EDIT", "PUBLISH", "EDIT", "DISABLE", "SETTINGS")
    ]


# --------------------------------------------------------------------- no change, no event


def _invalid(flow):
    draft = service.save_draft(flow, {"start": "e", "steps": {}})
    return lambda: service.publish_version(draft)


def _breaking(flow):
    service.publish_version(service.create_draft(flow, WITH_INPUT))
    draft = service.create_draft(flow, SIMPLE)
    return lambda: service.publish_version(draft)


def _duplicate(flow):
    return lambda: service.create_flow(flow.scope, flow.slug)


def _edit_published(flow):
    version = service.publish_version(flow.versions.get())
    return lambda: service.edit_draft(version, version.definition, {"zoom": 2})


@pytest.mark.parametrize(
    ("prepare", "error"),
    [
        (_invalid, PublishError),
        (_breaking, BreakingChangeError),
        (_duplicate, IntegrityError),
        (_edit_published, ImmutableVersionError),
    ],
)
def test_refused_change_leaves_no_event(flow, prepare, error):
    change = prepare(flow)
    FlowChangeEvent.objects.all().delete()
    before = _stored()

    with pytest.raises(error):
        change()

    assert FlowChangeEvent.objects.exists() is False
    assert _stored() == before


@pytest.mark.parametrize("change", [_create, _edit, _new_draft, _publish, _disable, _permission])
def test_change_that_is_rolled_back_leaves_no_event(flow, change):
    before = _stored()

    with pytest.raises(RuntimeError), transaction.atomic():
        change(flow)
        assert FlowChangeEvent.objects.count() == 1
        raise RuntimeError

    assert FlowChangeEvent.objects.exists() is False
    assert _stored() == before


@pytest.mark.parametrize("change", [_create, _edit, _new_draft, _publish, _disable, _permission])
def test_change_is_not_made_when_its_event_cannot_be_written(flow, monkeypatch, change):
    before = _stored()

    def fail(**values):
        raise RuntimeError("disk full")

    monkeypatch.setattr(FlowChangeEvent.objects, "create", fail)
    with pytest.raises(RuntimeError, match="disk full"):
        change(flow)

    assert _stored() == before


def _publish_again(flow):
    # A second publisher that read the draft before the first one was done.
    first, second = flow.versions.get(), flow.versions.get()
    service.publish_version(first)
    FlowChangeEvent.objects.all().delete()
    before = FlowVersion.objects.values().get()
    service.publish_version(second)
    assert FlowVersion.objects.values().get() == before


@pytest.mark.parametrize(
    ("_case", "change"),
    [
        ("same_draft", lambda flow: service.save_draft(flow, dict(SIMPLE), {})),
        ("already_enabled", lambda flow: service.set_enabled(flow, True)),
        ("same_settings", lambda flow: service.save_settings(flow, name="", run_permission="")),
        ("published_twice", _publish_again),
    ],
)
def test_change_that_changes_nothing_leaves_no_event(flow, _case, change):
    change(flow)

    assert FlowChangeEvent.objects.exists() is False


def test_true_and_one_are_different_values(flow):
    """They are equal in Python, but not in the definition."""
    service.save_draft(flow, {"flag": 1})
    service.save_draft(flow, {"flag": True})

    assert FlowChangeEvent.objects.count() == 2


def test_number_that_postgres_stores_in_another_form_does_not_break_the_chain(flow):
    service.save_draft(flow, {"limit": 1e16})
    service.save_draft(flow, {"limit": 1e16})
    service.save_draft(flow, OTHER)

    first, second = FlowChangeEvent.objects.order_by("pk")
    assert second.hash_before == first.hash_after
    assert second.hash_after == _definition_hash(OTHER)


def test_event_holds_only_hashes(flow):
    marker = "MARKER-7f3a"
    definition = {"start": "e", "steps": {"e": {"type": "end", "outcome": marker}}}

    service.save_draft(flow, definition, {"note": marker}, principal=AUTHOR)
    service.save_settings(flow, name=marker, description=marker, run_permission=marker)

    assert FlowChangeEvent.objects.count() == 2
    with connection.cursor() as cursor:
        cursor.execute("SELECT string_agg(e::text, ' ') FROM rule_engine_flowchangeevent e")
        assert marker not in cursor.fetchone()[0]


# --------------------------------------------------------------------------- two at once


def _in_threads(functions):
    def call(function):
        try:
            return function()
        finally:
            connections.close_all()

    with ThreadPoolExecutor(max_workers=8) as pool:
        return [future.result(timeout=60) for future in [pool.submit(call, f) for f in functions]]


def _definition(number):
    return {"start": "e", "steps": {"e": {"type": "end", "outcome": f"o{number}"}}}


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize("has_draft", [True, False])
def test_edits_at_the_same_moment_form_one_chain(scope, has_draft):
    flow = service.create_flow(scope, "order")
    if has_draft:
        service.create_draft(flow, SIMPLE)

    _in_threads(
        [
            lambda number=number: service.save_draft(flow, _definition(number))
            for number in range(24)
        ]
    )

    events = list(FlowChangeEvent.objects.filter(action="EDIT").order_by("pk"))
    assert len(events) == 24 + has_draft
    assert events[0].hash_before == ""
    assert [event.hash_before for event in events[1:]] == [
        event.hash_after for event in events[:-1]
    ]
    assert events[-1].hash_after == _definition_hash(flow.versions.get().definition)


@pytest.mark.django_db(transaction=True)
def test_settings_changed_at_the_same_moment_form_one_chain(scope):
    flow = service.create_flow(scope, "order")

    _in_threads(
        [lambda n=n: service.save_settings(flow, name=f"n{n}") for n in range(12)]
        + [lambda n=n: service.set_enabled(flow, bool(n % 2)) for n in range(12)]
    )

    events = list(FlowChangeEvent.objects.order_by("pk"))
    flow.refresh_from_db()
    assert [event.hash_before for event in events[1:]] == [
        event.hash_after for event in events[:-1]
    ]
    assert events[-1].hash_after == _settings_hash(name=flow.name, enabled=flow.enabled)


@pytest.mark.django_db(transaction=True)
def test_edit_does_not_hold_up_a_run_that_starts(make_flow, start):
    """A new run locks the key of its flow. An open edit must not make it wait."""
    flow = make_flow(SIMPLE)

    with transaction.atomic():
        service.save_draft(flow, OTHER)
        (status,) = _in_threads([lambda: _start_impatiently(start, flow)])

    assert status == RunStatus.SUCCEEDED


def _start_impatiently(start, flow):
    with connection.cursor() as cursor:
        cursor.execute("SET lock_timeout = '2s'")
    return start(flow).status


# ---------------------------------------------------------------------------- the JSON API


def _call(client, method, path, data):
    return getattr(client, method)(
        f"/flows/{path}",
        data=json.dumps(data),
        content_type="application/json",
        headers={"Authorization": "Bearer staff"},
    )


def test_api_records_the_caller(client, db):
    assert _call(client, "post", "flows/", {"slug": "order"}).status_code == 201
    for definition in (SIMPLE, OTHER):
        assert (
            _call(client, "put", "flows/order/draft/", {"definition": definition}).status_code
            == 200
        )
    assert _call(client, "post", "flows/order/publish/", {}).status_code == 200

    events = list(FlowChangeEvent.objects.order_by("pk"))
    version = FlowVersion.objects.get()
    assert _hashes(events) == [
        ("CREATE", "", _settings_hash()),
        ("EDIT", "", _definition_hash(SIMPLE)),
        ("EDIT", _definition_hash(SIMPLE), _definition_hash(OTHER)),
        ("PUBLISH", _definition_hash(OTHER), version.definition_hash),
    ]
    assert {(event.actor_kind, event.actor_id) for event in events} == {
        (hooks.STAFF.kind, hooks.STAFF.id)
    }


# ------------------------------------------------------------------------------ the admin


ADMIN = "/admin/rule_engine"


@pytest.fixture
def admin_user(db):
    return User.objects.create_superuser("root")


@pytest.fixture
def admin(client, admin_user):
    client.force_login(admin_user)
    return client


def _recorded():
    return list(FlowChangeEvent.objects.order_by("pk").values_list("action", "actor_id"))


def _fields(admin, path):
    """What the form lets the user change."""
    return set(admin.get(f"{ADMIN}/{path}").context["adminform"].form.fields)


def test_admin_records_who_created_a_flow(admin, admin_user):
    values = {"scope": "acme", "slug": "order", "run_permission": "orders.run"}

    response = admin.post(f"{ADMIN}/flow/add/", values)  # "enabled" is not ticked

    assert response.status_code == 302
    flow = Flow.objects.get()
    assert (flow.enabled, flow.run_permission) == (False, "orders.run")
    events = list(FlowChangeEvent.objects.order_by("pk"))
    created = _settings_hash(run_permission="orders.run")
    assert _hashes(events) == [
        ("CREATE", "", created),
        ("DISABLE", created, _settings_hash(run_permission="orders.run", enabled=False)),
    ]
    assert {(event.actor_kind, event.actor_id) for event in events} == {
        ("user", str(admin_user.pk))
    }


def test_admin_records_who_changed_a_flow(flow, admin, admin_user):
    path = f"flow/{flow.pk}/change/"

    response = admin.post(f"{ADMIN}/{path}", {"name": "Order", "run_permission": "orders.run"})

    assert response.status_code == 302
    stored = Flow.objects.get()
    assert (stored.name, stored.run_permission, stored.enabled) == ("Order", "orders.run", False)
    assert _recorded() == [("SETTINGS", str(admin_user.pk)), ("DISABLE", str(admin_user.pk))]
    assert _fields(admin, path) == {"name", "description", "enabled", "run_permission"}


def test_admin_records_who_wrote_a_draft(flow, draft, admin, admin_user):
    path = f"flowversion/{draft.pk}/change/"

    changed = admin.post(f"{ADMIN}/{path}", {"definition": json.dumps(OTHER), "layout": "{}"})
    added = admin.post(
        f"{ADMIN}/flowversion/add/",
        {"flow": flow.pk, "definition": json.dumps(SIMPLE), "layout": "{}"},
    )

    assert (changed.status_code, added.status_code) == (302, 302)
    assert _hashes(FlowChangeEvent.objects.order_by("pk")) == [
        ("EDIT", _definition_hash(SIMPLE), _definition_hash(OTHER)),
        ("EDIT", "", _definition_hash(SIMPLE)),
    ]
    assert _recorded() == [("EDIT", str(admin_user.pk))] * 2
    assert list(flow.versions.order_by("number").values_list("number", "definition")) == [
        (1, OTHER),
        (2, SIMPLE),
    ]
    assert _fields(admin, path) == {"definition", "layout"}


def test_admin_cannot_change_a_published_version(published, admin):
    before = _stored()

    response = admin.post(
        f"{ADMIN}/flowversion/{published.pk}/change/",
        {"definition": json.dumps(OTHER), "layout": "{}"},
    )

    assert response.status_code == 403
    assert _stored() == before
    assert FlowChangeEvent.objects.exists() is False


@pytest.mark.parametrize("model", ["flow", "flowversion"])
def test_admin_cannot_delete_what_the_audit_names(flow, draft, admin, model):
    pk = {"flow": flow.pk, "flowversion": draft.pk}[model]

    one = admin.post(f"{ADMIN}/{model}/{pk}/delete/", {"post": "yes"})
    admin.post(
        f"{ADMIN}/{model}/",
        {"action": "delete_selected", "_selected_action": [pk], "post": "yes"},
    )

    assert one.status_code == 403
    assert (Flow.objects.count(), FlowVersion.objects.count()) == (1, 1)


# ----------------------------------------------------------------- what outlives a run or a flow


def test_control_event_outlives_its_run(make_flow, start, scope):
    run = start(make_flow(WAITING))
    service.cancel_run(scope, run.pk, principal=OPERATOR, reason=REASON)
    pk = run.pk

    FlowRun.objects.get(pk=pk).delete()

    event = FlowControlEvent.objects.get()
    assert (event.run_id, event.action, event.reason) == (pk, ControlAction.CANCEL, REASON)
    assert (event.actor_kind, event.actor_id) == (OPERATOR.kind, OPERATOR.id)


def test_flow_with_a_version_cannot_be_deleted(make_flow, start):
    flow = make_flow(SIMPLE)
    run = start(flow)
    run.delete()  # a finished run is purged after some days
    history = list(FlowChangeEvent.objects.values())
    version = FlowVersion.objects.values().get()
    assert FlowAudit.objects.get().version_id == version["id"]

    with pytest.raises(ProtectedError):
        flow.delete()
    with pytest.raises(ProtectedError):
        Flow.objects.all().delete()

    assert FlowVersion.objects.values().get() == version
    assert Flow.objects.get().active_version_id == version["id"]
    assert list(FlowChangeEvent.objects.values()) == history
    assert [event["action"] for event in history] == ["CREATE", "EDIT", "SUBMIT", "PUBLISH"]


def test_database_refuses_to_delete_a_flow_with_a_version(flow):
    with pytest.raises(IntegrityError), transaction.atomic(), connection.cursor() as cursor:
        cursor.execute("DELETE FROM rule_engine_flow WHERE id = %s", [flow.pk])
        cursor.execute("SET CONSTRAINTS ALL IMMEDIATE")

    assert flow.versions.count() == 1


def test_history_outlives_a_flow_that_never_had_a_version(db):
    flow = service.create_flow("acme", "order")
    pk = flow.pk

    flow.delete()

    event = FlowChangeEvent.objects.get()
    assert (event.flow_id, event.flow_slug) == (pk, "order")


# ------------------------------------------------------------------------------- migration


def _constraints(table=CONTROL_TABLE):
    with connection.cursor() as cursor:
        found = connection.introspection.get_constraints(cursor, table)
    return {
        "foreign_keys": [c["foreign_key"] for c in found.values() if c["foreign_key"]],
        "indexes": sorted(c["columns"] for c in found.values() if not c["foreign_key"]),
    }


def _models_of(name):
    state = MigrationExecutor(connection).loader.project_state((APP, name))
    return state.apps


@pytest.fixture
def cancelled_run(make_flow, start, scope):
    run = start(make_flow(WAITING))
    service.cancel_run(scope, run.pk, principal=OPERATOR, reason=REASON)
    return run


@pytest.mark.django_db(transaction=True)
def test_migration_keeps_the_control_events_and_does_not_rewrite_them(cancelled_run):
    pk = cancelled_run.pk
    columns = [
        f.attname for f in _models_of(BEFORE).get_model(APP, "FlowControlEvent")._meta.fields
    ]
    with tables_as_of(BEFORE):
        before = FlowControlEvent.objects.values(*columns).get()
        files = table_files(CONTROL_TABLE)
        assert _constraints() == {
            "foreign_keys": [("rule_engine_flowrun", "id")],
            "indexes": [["id"], ["run_id"], ["run_id", "created_at"]],
        }

    assert FlowControlEvent.objects.values(*columns).get() == before
    assert (before["run_id"], before["action"], before["actor_id"]) == (
        pk,
        ControlAction.CANCEL,
        OPERATOR.id,
    )
    assert table_files(CONTROL_TABLE) == files
    assert _constraints() == {
        "foreign_keys": [],
        "indexes": [["id"], ["run_id", "created_at"], ["transaction_id"]],
    }


@pytest.mark.django_db(transaction=True)
def test_worker_of_the_previous_release_can_still_cancel(cancelled_run):
    old = _models_of(BEFORE).get_model(APP, "FlowControlEvent")

    old.objects.create(run_id=cancelled_run.pk, action="CANCEL", status_before="WAITING")

    assert FlowControlEvent.objects.filter(run_id=cancelled_run.pk).count() == 2
    assert old.objects.filter(run__pk=cancelled_run.pk).count() == 2


@pytest.mark.django_db(transaction=True)
def test_going_back_keeps_the_events_of_deleted_runs(cancelled_run):
    pk = cancelled_run.pk
    cancelled_run.delete()

    with tables_as_of(BEFORE):
        old = _models_of(BEFORE).get_model(APP, "FlowControlEvent")
        assert old.objects.get().run_id == pk
        with pytest.raises(IntegrityError):
            old.objects.create(
                run_id="00000000-0000-0000-0000-000000000000",
                action="CANCEL",
                status_before="WAITING",
            )

    assert FlowControlEvent.objects.get().run_id == pk


@pytest.mark.django_db(transaction=True)
def test_migration_does_not_deadlock_with_a_cancel(cancelled_run):
    """A cancel locks the run and then writes its event."""
    other = connection.copy()
    errors = []

    def migrate():
        try:
            migrate_to_latest()
        except Exception as error:  # noqa: BLE001 - handed to the test
            errors.append(error)
        finally:
            connection.close()

    try:
        with tables_as_of(BEFORE):
            migration = threading.Thread(target=migrate)
            with other.cursor() as cursor:
                cursor.execute("BEGIN")
                cursor.execute(
                    "UPDATE rule_engine_flowrun SET outcome = 'x' WHERE id = %s",
                    [cancelled_run.pk],
                )
                migration.start()
                wait_for_a_blocked_change(cursor)
                cursor.execute(
                    f"INSERT INTO {CONTROL_TABLE} (run_id, action, actor_kind, actor_id, reason,"
                    " status_before, trace_id, created_at)"
                    " VALUES (%s, 'CANCEL', '', '', '', 'WAITING', '', now())",
                    [cancelled_run.pk],
                )
                cursor.execute("COMMIT")
            migration.join(timeout=20)
    finally:
        other.close()

    assert errors == []
    assert FlowControlEvent.objects.filter(run_id=cancelled_run.pk).count() == 2
