"""Every version that is or was live gets an approval record, marked as published before approval
was required. No version, hash or flow is changed.

Each batch is saved on its own, so no lock is held for long, and running the migration again goes
on where it stopped. What is published meanwhile is recorded by the trigger of the migration
before this one."""

from django.db import migrations
from django.db.models import Exists, OuterRef, Q
from django.utils import timezone

BATCH_SIZE = 1000
NAMED_IN_ERROR = 20


def approve_existing_versions(apps, schema_editor):
    alias = schema_editor.connection.alias
    last = 0
    while batch := _next_batch(apps, alias, last):
        _approve(apps, alias, batch)
        last = batch[-1][0]
    _refuse_unapproved_live_versions(apps, alias)


def _next_batch(apps, alias, after):
    """Pairs of id and hash. A version that was set back to a draft can still be live."""
    Flow = apps.get_model("rule_engine", "Flow")
    FlowVersion = apps.get_model("rule_engine", "FlowVersion")
    FlowApproval = apps.get_model("rule_engine", "FlowApproval")
    is_live = Exists(Flow.objects.filter(active_version_id=OuterRef("pk")))
    has_record = Exists(FlowApproval.objects.filter(version_id=OuterRef("pk")))
    return list(
        FlowVersion.objects.using(alias)
        .filter(Q(status__in=("PUBLISHED", "ARCHIVED")) | is_live, ~has_record, pk__gt=after)
        .exclude(definition_hash="")
        .order_by("pk")
        .values_list("pk", "definition_hash")[:BATCH_SIZE]
    )


def _approve(apps, alias, batch):
    FlowApproval = apps.get_model("rule_engine", "FlowApproval")
    now = timezone.now()
    FlowApproval.objects.using(alias).bulk_create(
        [
            FlowApproval(
                version_id=pk, definition_hash=hash_, basis="BEFORE_APPROVAL", created_at=now
            )
            for pk, hash_ in batch
        ],
        ignore_conflicts=True,
    )


def _refuse_unapproved_live_versions(apps, alias):
    """The same question as ``lifecycle.live_without_approval``, which may change later."""
    Flow = apps.get_model("rule_engine", "Flow")
    FlowApproval = apps.get_model("rule_engine", "FlowApproval")
    approval = FlowApproval.objects.filter(
        version_id=OuterRef("active_version_id"),
        definition_hash=OuterRef("active_version__definition_hash"),
    )
    missing = (
        Flow.objects.using(alias)
        .filter(~Exists(approval), active_version__isnull=False)
        .order_by("scope", "slug")
        .values_list("scope", "slug", "active_version__number")
    )
    count = missing.count()
    if count:
        names = [f"{scope}/{slug} version {n}" for scope, slug, n in missing[:NAMED_IN_ERROR]]
        raise RuntimeError(
            f"{count} live flow version(s) have no approval record, because they have no hash"
            f" or another one than was recorded: {', '.join(names)}. Save the definition of each"
            " as a new draft and publish it, then run migrate again."
        )


class Migration(migrations.Migration):
    atomic = False

    dependencies = [("rule_engine", "0022_flow_approval")]

    operations = [
        migrations.RunPython(approve_existing_versions, migrations.RunPython.noop),
    ]
