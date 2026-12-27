"""Versions that were live before approval was required keep running (ADR 0045, T21)."""

import importlib
import threading

import pytest
from django.core.management import CommandError, call_command
from django.db import IntegrityError, connection, transaction

from flow_common.errors import FlowInactive
from flow_common.hashing import canonical_hash
from flow_common.principal import Principal
from flow_core.authoring import lifecycle
from flow_core.execution import service
from flow_core.models import (
    ApprovalBasis,
    Flow,
    FlowApproval,
    FlowVersion,
    RunStatus,
    VersionStatus,
)

from .migrations_helper import migrate_to, migrate_to_latest, tables_as_of

BEFORE = "0021_submissions"
TABLE_ONLY = "0022_flow_approval"
BEFORE_SEMANTICS_VERSION = "0006_connector_require_auth"
SIMPLE = {"start": "e", "steps": {"e": {"type": "end", "outcome": "ok"}}}
ANNA = Principal(kind="user", id="anna")

migration = importlib.import_module("flow_core.migrations.0023_approve_existing_versions")


def _publish(flow):
    """As the previous release did, so the versions are those that these migrations find."""
    draft = service.create_draft(flow, SIMPLE)
    with connection.cursor() as cursor:
        _publish_like_the_previous_release(cursor, flow, draft)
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


def _flows_and_versions():
    return list(Flow.objects.order_by("pk").values()), list(
        FlowVersion.objects.order_by("pk").values()
    )


def _records():
    """What is recorded for each version, by its primary key."""
    rows = FlowApproval.objects.order_by("version_id")
    return list(rows.values_list("version_id", "definition_hash", "basis"))


def _expected(versions):
    return sorted(
        (version.pk, version.definition_hash, ApprovalBasis.BEFORE_APPROVAL) for version in versions
    )


def _publish_like_the_previous_release(cursor, flow, version):
    """The statements of ``publish_version`` there. It knows nothing of approvals."""
    cursor.execute(
        "UPDATE rule_engine_flowversion SET status = 'ARCHIVED' WHERE id ="
        " (SELECT active_version_id FROM rule_engine_flow WHERE id = %s)",
        [flow.pk],
    )
    cursor.execute(
        "UPDATE rule_engine_flowversion SET status = 'PUBLISHED', definition_hash = %s,"
        " published_at = now() WHERE id = %s",
        [canonical_hash(version.definition), version.pk],
    )
    cursor.execute(
        "UPDATE rule_engine_flow SET active_version_id = %s WHERE id = %s", [version.pk, flow.pk]
    )


# ------------------------------------------------------------------------------- the records


@pytest.mark.django_db(transaction=True)
def test_every_version_that_is_or_was_live_is_marked_as_existing(new_flow):
    new_flow("replaced", versions=3, draft=True)
    new_flow("disabled", enabled=False)
    submitted = new_flow("submitted", draft=True)
    lifecycle.submit(submitted, principal=ANNA)
    new_flow("never-live", versions=0, draft=True)

    with tables_as_of(BEFORE):
        pass

    were_live = FlowVersion.objects.filter(published_at__isnull=False)
    not_live = FlowVersion.objects.filter(published_at__isnull=True)
    assert [version.status for version in were_live.order_by("pk")] == [
        VersionStatus.ARCHIVED,
        VersionStatus.ARCHIVED,
        VersionStatus.PUBLISHED,
        VersionStatus.PUBLISHED,
        VersionStatus.PUBLISHED,
    ]
    assert not_live.count() == 3
    assert _records() == _expected(were_live)


@pytest.mark.django_db(transaction=True)
def test_live_version_that_was_set_back_to_a_draft_is_covered(new_flow):
    version = new_flow("order").active_version
    FlowVersion.objects.filter(pk=version.pk).update(status=VersionStatus.DRAFT)

    with tables_as_of(BEFORE):
        pass

    assert _records() == _expected([version])


@pytest.mark.django_db(transaction=True)
def test_every_flow_still_starts_and_nothing_else_changes(new_flow, start, monkeypatch):
    monkeypatch.setattr(migration, "BATCH_SIZE", 25)
    for number in range(60):
        new_flow(
            f"flow-{number}",
            versions=1 + number % 3,
            draft=number % 4 == 0,
            enabled=number % 5 != 0,
        )
    # As they were before the column existed.
    FlowVersion.objects.update(semantics_version=1)
    before = _flows_and_versions()

    with tables_as_of(BEFORE_SEMANTICS_VERSION):
        assert FlowVersion.objects.filter(published_at__isnull=False).values("pk").count() == 120

    assert _flows_and_versions() == before
    assert _records() == _expected(FlowVersion.objects.filter(published_at__isnull=False))
    assert lifecycle.live_without_approval().exists() is False
    started = refused = 0
    for flow in Flow.objects.select_related("active_version"):
        if flow.enabled:
            run = start(flow)
            assert (run.status, run.version_id) == (RunStatus.SUCCEEDED, flow.active_version_id)
            started += 1
        else:
            with pytest.raises(FlowInactive):
                start(flow)
            service.set_enabled(flow, True)
            assert start(flow).status == RunStatus.SUCCEEDED
            refused += 1
    assert (started, refused) == (48, 12)


# ------------------------------------------------------------------------ stopping and again


@pytest.mark.django_db(transaction=True)
def test_migration_that_was_stopped_goes_on_where_it_was(new_flow, monkeypatch):
    new_flow("order", versions=5)
    approve = migration._approve
    batches = []

    def stop_after_the_first(apps, alias, batch):
        if batches:
            raise KeyboardInterrupt
        batches.append(batch)
        approve(apps, alias, batch)

    try:
        migrate_to(BEFORE)
        monkeypatch.setattr(migration, "BATCH_SIZE", 2)
        monkeypatch.setattr(migration, "_approve", stop_after_the_first)
        with pytest.raises(KeyboardInterrupt):
            migrate_to_latest()
        first = _records()
        monkeypatch.setattr(migration, "_approve", approve)
    finally:
        migrate_to_latest()

    versions = list(FlowVersion.objects.order_by("pk"))
    assert first == _expected(versions[:2])
    assert _records() == _expected(versions)


@pytest.mark.django_db(transaction=True)
def test_running_it_again_adds_and_changes_nothing(new_flow):
    new_flow("order", versions=3)
    before = list(FlowApproval.objects.order_by("pk").values())
    assert len(before) == 3

    with tables_as_of(TABLE_ONLY):
        pass

    assert list(FlowApproval.objects.order_by("pk").values()) == before


@pytest.mark.django_db(transaction=True)
def test_migration_stops_and_names_a_live_version_without_a_hash(new_flow):
    good, bad = new_flow("good"), new_flow("bad", versions=2)
    # Written now, because the models do not fit the tables of that time.
    replacement = service.create_draft(bad, SIMPLE)
    try:
        migrate_to(BEFORE)
        FlowVersion.objects.filter(pk=bad.active_version_id).update(definition_hash="")
        with pytest.raises(RuntimeError) as caught:
            migrate_to_latest()
        recorded = _records()

        with connection.cursor() as cursor:  # what the message says
            _publish_like_the_previous_release(cursor, bad, replacement)
    finally:
        migrate_to_latest()

    archived = bad.versions.get(number=1)
    assert str(caught.value) == (
        "1 live flow version(s) have no approval record, because they have no hash or another"
        " one than was recorded: acme/bad version 2. Save the definition of each as a new draft"
        " and publish it, then run migrate again."
    )
    assert recorded == _expected([good.active_version, archived])
    assert _records() == _expected([good.active_version, archived, bad.versions.get(number=3)])


# ------------------------------------------------------------------ published during the deploy


@pytest.mark.django_db(transaction=True)
def test_version_that_the_previous_release_publishes_after_the_migration_is_covered(new_flow):
    flow = new_flow("order", draft=True)
    draft = flow.versions.get(status=VersionStatus.DRAFT)

    with connection.cursor() as cursor:
        _publish_like_the_previous_release(cursor, flow, draft)

    draft.refresh_from_db()
    assert _records() == _expected([flow.active_version, draft])


@pytest.mark.django_db(transaction=True)
def test_version_that_is_published_between_the_two_migrations_has_one_record(new_flow):
    flow = new_flow("order", draft=True)
    draft = flow.versions.get(status=VersionStatus.DRAFT)
    try:
        migrate_to(BEFORE)
        migrate_to(TABLE_ONLY)
        with connection.cursor() as cursor:
            _publish_like_the_previous_release(cursor, flow, draft)
    finally:
        migrate_to_latest()

    draft.refresh_from_db()
    assert _records() == _expected([flow.active_version, draft])


@pytest.mark.django_db(transaction=True)
def test_publication_that_is_open_when_the_migration_starts_is_covered(new_flow):
    flow = new_flow("order", draft=True)
    draft = flow.versions.get(status=VersionStatus.DRAFT)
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
            thread = threading.Thread(target=migrate)
            with other.cursor() as cursor:
                cursor.execute("BEGIN")
                cursor.execute(
                    "UPDATE rule_engine_flowversion SET status = status WHERE id = %s", [draft.pk]
                )
                thread.start()
                _wait_for_the_table_lock(cursor)
                _publish_like_the_previous_release(cursor, flow, draft)
                cursor.execute("COMMIT")
            thread.join(timeout=20)
    finally:
        other.close()

    assert errors == []
    draft.refresh_from_db()
    assert _records() == _expected([flow.active_version, draft])


def _wait_for_the_table_lock(cursor):
    pause = threading.Event()
    for _ in range(500):
        cursor.execute(
            "SELECT count(*) FROM pg_locks WHERE NOT granted AND relation = %s::regclass",
            ["rule_engine_flowversion"],
        )
        if cursor.fetchone()[0]:
            return
        pause.wait(0.01)
    raise AssertionError("the migration did not wait for the publication")


# ------------------------------------------------------------------------- until approval exists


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
        _publish_like_the_previous_release(cursor, flow, draft)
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

    call_command("rule_engine_check_approvals")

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
        call_command("rule_engine_check_approvals")
