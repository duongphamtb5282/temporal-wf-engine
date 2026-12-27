from django.db import migrations, models

# As in 0021, which did this once. Workers of the previous release have written edits since then,
# and they write them only into the history. ``lifecycle.editors`` asks the history too, for what
# they write from now on. This copy stays when the history is gone.
KNOWN_EDITORS = """
INSERT INTO rule_engine_flowdrafteditor (version_id, editor_kind, editor_id)
SELECT event.version_id, event.actor_kind, event.actor_id
FROM rule_engine_flowchangeevent event
JOIN rule_engine_flowversion version ON version.id = event.version_id
WHERE event.action = 'EDIT' AND version.status IN ('DRAFT', 'SUBMITTED')
GROUP BY event.version_id, event.actor_kind, event.actor_id
ORDER BY min(event.id)
ON CONFLICT DO NOTHING;
"""

# Without the columns nobody knows who approved, and no record may say so without a name.
FORGET_APPROVERS = """
SET LOCAL lock_timeout = '5s';
UPDATE rule_engine_flowapproval SET basis = 'BEFORE_APPROVAL' WHERE basis <> 'BEFORE_APPROVAL';
"""


class Migration(migrations.Migration):

    dependencies = [
        ('rule_engine', '0023_approve_existing_versions'),
    ]

    operations = [
        migrations.RunSQL(KNOWN_EDITORS, migrations.RunSQL.noop),
        # Every publication writes an approval record, so give up rather than hold them up.
        migrations.RunSQL("SET LOCAL lock_timeout = '5s';", migrations.RunSQL.noop),
        migrations.AddField(
            model_name='flowapproval',
            name='approved_by_id',
            field=models.CharField(blank=True, db_default='', default='', max_length=100),
        ),
        migrations.AddField(
            model_name='flowapproval',
            name='approved_by_kind',
            field=models.CharField(blank=True, db_default='', default='', max_length=20),
        ),
        migrations.AlterField(
            model_name='flowapproval',
            name='basis',
            field=models.CharField(choices=[('BEFORE_APPROVAL', 'Published before approval was required'), ('APPROVED', 'Approved by a second person'), ('APPROVAL_OFF', 'Published while approval was off')], max_length=20),
        ),
        migrations.AlterField(
            model_name='flowchangeevent',
            name='action',
            field=models.CharField(choices=[('CREATE', 'Create'), ('EDIT', 'Edit'), ('SUBMIT', 'Submit'), ('REJECT', 'Reject'), ('PUBLISH', 'Publish'), ('ENABLE', 'Enable'), ('DISABLE', 'Disable'), ('SETTINGS', 'Settings')], max_length=20),
        ),
        migrations.RunSQL(migrations.RunSQL.noop, FORGET_APPROVERS),
        migrations.AddConstraint(
            model_name='flowapproval',
            constraint=models.CheckConstraint(condition=models.Q(models.Q(('basis', 'APPROVED'), models.Q(('approved_by_id', ''), _negated=True)), models.Q(models.Q(('basis', 'APPROVED'), _negated=True), ('approved_by_id', '')), _connector='OR'), name='flowapproval_names_approver'),
        ),
    ]
