"""A version that goes live without an approval gets a BEFORE_APPROVAL record, and the command checks them (ADR 0045)."""

import pytest
from django.core.management import CommandError, call_command
from django.db import IntegrityError, connection, transaction

from flow_common.hashing import canonical_hash
from flow_core.execution import service
from flow_core.models import (
    ApprovalBasis,
    FlowApproval,
    FlowVersion,
    VersionStatus,
)

SIMPLE = {"start": "e", "steps": {"e": {"type": "end", "outcome": "ok"}}}


def _publish(flow):
    """Straight in the database, past every check of the engine, as a script or an old process might."""
    draft = service.create_draft(flow, SIMPLE)
    with connection.cursor() as cursor:
        _publish_by_sql(cursor, flow, draft)
    draft.refresh_from_db()
    return draft


@pytest.fixture
def new_flow(db, scope):
    def create(slug, *, versions=1, draft=False, enabled=True):
        flow = service.create_flow(scope, slug)
        for _ in range(versions):
            _publish(flow)
        if draft:
            service.create_draft(flow, SIMPLE)
        service.set_enabled(flow, enabled)
        flow.refresh_from_db()
        return flow

    return create


def _records():
    """What is recorded for each version, by its primary key."""
    rows = FlowApproval.objects.order_by("version_id")
    return list(rows.values_list("version_id", "definition_hash", "basis"))


def _expected(versions):
    return sorted(
        (version.pk, version.definition_hash, ApprovalBasis.BEFORE_APPROVAL) for version in versions
    )


def _publish_by_sql(cursor, flow, version):
    """The statements of ``publish_version`` there. It knows nothing of approvals."""
    cursor.execute(
        "UPDATE flow_core_flowversion SET status = 'ARCHIVED' WHERE id ="
        " (SELECT active_version_id FROM flow_core_flow WHERE id = %s)",
        [flow.pk],
    )
    cursor.execute(
        "UPDATE flow_core_flowversion SET status = 'PUBLISHED', definition_hash = %s,"
        " published_at = now() WHERE id = %s",
        [canonical_hash(version.definition), version.pk],
    )
    cursor.execute(
        "UPDATE flow_core_flow SET active_version_id = %s WHERE id = %s", [version.pk, flow.pk]
    )


# ------------------------------------------------------------- published straight in the database


@pytest.mark.django_db(transaction=True)
def test_version_that_goes_live_in_sql_gets_a_record(new_flow):
    flow = new_flow("order", draft=True)
    draft = flow.versions.get(status=VersionStatus.DRAFT)

    with connection.cursor() as cursor:
        _publish_by_sql(cursor, flow, draft)

    draft.refresh_from_db()
    assert _records() == _expected([flow.active_version, draft])


# ------------------------------------------------------------------ records of versions that go live


def test_publishing_leaves_one_record_and_an_edit_none(new_flow):
    flow = new_flow("order", draft=True)
    assert _records() == _expected([flow.active_version])

    old = flow.active_version
    new = _publish(flow)
    service.publish_version(FlowVersion.objects.get(pk=old.pk))

    assert _records() == _expected([old, new])


def test_new_content_of_a_version_that_was_set_back_replaces_its_record(new_flow):
    flow = new_flow("order")
    version = flow.active_version
    FlowVersion.objects.filter(pk=version.pk).update(status=VersionStatus.DRAFT)
    other = {"start": "e", "steps": {"e": {"type": "end", "outcome": "other"}}}
    draft = service.save_draft(flow, other)

    with connection.cursor() as cursor:
        _publish_by_sql(cursor, flow, draft)
    published = FlowVersion.objects.get()

    assert published.pk == version.pk
    assert published.definition_hash != version.definition_hash
    assert _records() == _expected([published])


def test_record_without_a_hash_is_refused(new_flow):
    before = _records_of(new_flow("order"))

    with pytest.raises(IntegrityError), transaction.atomic():
        FlowApproval.objects.update(definition_hash="")

    assert _records() == before


def _records_of(flow):
    return _expected(flow.versions.all())


# --------------------------------------------------------------------------- checking afterwards


def test_command_is_content_when_every_live_version_has_a_record(new_flow, capsys):
    new_flow("order", versions=2, draft=True)
    new_flow("never-live", versions=0, draft=True)

    call_command("flow_check_approvals")

    assert capsys.readouterr().out == "Every live flow version has an approval record.\n"


@pytest.mark.parametrize(
    ("_case", "break_it"),
    [
        ("no_record", lambda version: FlowApproval.objects.filter(version=version).delete()),
        (
            "other_hash",
            lambda version: FlowVersion.objects.filter(pk=version.pk).update(
                definition_hash="cd" * 32
            ),
        ),
    ],
)
def test_command_names_a_live_version_without_a_matching_record(new_flow, _case, break_it):
    new_flow("fine")
    break_it(new_flow("order", versions=2, enabled=False).active_version)

    with pytest.raises(CommandError, match="^No approval record: acme/order version 2$"):
        call_command("flow_check_approvals")
