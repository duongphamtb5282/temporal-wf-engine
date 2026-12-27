from django.db import migrations, models
import django.db.models.deletion

# Who edited the drafts that exist now, as far as the change history knows.
KNOWN_EDITORS = """
INSERT INTO rule_engine_flowdrafteditor (version_id, editor_kind, editor_id)
SELECT event.version_id, event.actor_kind, event.actor_id
FROM rule_engine_flowchangeevent event
JOIN rule_engine_flowversion version ON version.id = event.version_id
WHERE event.action = 'EDIT' AND version.status = 'DRAFT'
GROUP BY event.version_id, event.actor_kind, event.actor_id
ORDER BY min(event.id);
"""

# The previous release does not know the status.
END_SUBMISSIONS = """
SET LOCAL lock_timeout = '5s';
UPDATE rule_engine_flowversion SET status = 'DRAFT', definition_hash = ''
WHERE status = 'SUBMITTED';
"""


class Migration(migrations.Migration):

    dependencies = [
        ('rule_engine', '0020_audit_anchor_indexes'),
    ]

    operations = [
        migrations.AlterField(
            model_name='flowchangeevent',
            name='action',
            field=models.CharField(choices=[('CREATE', 'Create'), ('EDIT', 'Edit'), ('SUBMIT', 'Submit'), ('PUBLISH', 'Publish'), ('ENABLE', 'Enable'), ('DISABLE', 'Disable'), ('SETTINGS', 'Settings')], max_length=20),
        ),
        migrations.AlterField(
            model_name='flowversion',
            name='status',
            field=models.CharField(choices=[('DRAFT', 'Draft'), ('SUBMITTED', 'Submitted'), ('PUBLISHED', 'Published'), ('ARCHIVED', 'Archived')], default='DRAFT', max_length=10),
        ),
        migrations.CreateModel(
            name='FlowDraftEditor',
            fields=[
                ('id', models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name='ID')),
                ('editor_kind', models.CharField(max_length=20)),
                ('editor_id', models.CharField(blank=True, max_length=100)),
                ('version', models.ForeignKey(on_delete=django.db.models.deletion.CASCADE, related_name='editors', to='rule_engine.flowversion')),
            ],
            options={
                'constraints': [models.UniqueConstraint(fields=('version', 'editor_kind', 'editor_id'), name='flowdrafteditor_once')],
            },
        ),
        migrations.RunSQL(KNOWN_EDITORS, migrations.RunSQL.noop),
        # The new columns and the foreign key need a lock on the versions. Give up rather than
        # hold up the flows. They come last, so the lock is held for a moment only.
        migrations.RunSQL("SET LOCAL lock_timeout = '5s';", migrations.RunSQL.noop),
        migrations.AddField(
            model_name='flowversion',
            name='submitted_by_kind',
            field=models.CharField(blank=True, db_default='', default='', max_length=20),
        ),
        migrations.AddField(
            model_name='flowversion',
            name='submitted_by_id',
            field=models.CharField(blank=True, db_default='', default='', max_length=100),
        ),
        migrations.AddField(
            model_name='flowversion',
            name='submitted_at',
            field=models.DateTimeField(blank=True, null=True),
        ),
        migrations.RunSQL(migrations.RunSQL.noop, END_SUBMISSIONS),
    ]
