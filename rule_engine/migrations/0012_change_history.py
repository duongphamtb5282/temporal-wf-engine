from django.db import migrations, models
import django.db.models.deletion

RUNS = "rule_engine_flowrun"
EVENTS = "rule_engine_flowcontrolevent"


def _constraints(schema_editor):
    """Django puts a hash in the names of a foreign key and its index, so they are looked up."""
    connection = schema_editor.connection
    with connection.cursor() as cursor:
        return connection.introspection.get_constraints(cursor, EVENTS)


def unlink_from_runs(apps, schema_editor):
    """The column stays as it is. Only the foreign key and the index that came with it go."""
    for name, constraint in _constraints(schema_editor).items():
        if constraint["foreign_key"]:
            schema_editor.execute(f'ALTER TABLE {EVENTS} DROP CONSTRAINT "{name}"')
        elif constraint["index"] and constraint["columns"] == ["run_id"]:
            schema_editor.execute(f'DROP INDEX "{name}"')


# Events of runs that are gone stay, so the old rows are not checked (NOT VALID).
LINK_TO_RUNS = f"""
CREATE INDEX rule_engine_flowcontrolevent_run_id ON {EVENTS} (run_id);
ALTER TABLE {EVENTS} ADD CONSTRAINT rule_engine_flowcontrolevent_run_id_fk
    FOREIGN KEY (run_id) REFERENCES {RUNS} (id) DEFERRABLE INITIALLY DEFERRED NOT VALID;
"""


class Migration(migrations.Migration):

    dependencies = [
        ('rule_engine', '0011_sealed_audit_trail'),
    ]

    operations = [
        migrations.CreateModel(
            name='FlowChangeEvent',
            fields=[
                ('id', models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name='ID')),
                ('scope', models.CharField(max_length=100)),
                ('flow_id', models.BigIntegerField()),
                ('flow_slug', models.CharField(max_length=100)),
                ('version_id', models.BigIntegerField(null=True)),
                ('version_number', models.PositiveIntegerField(null=True)),
                ('action', models.CharField(choices=[('CREATE', 'Create'), ('EDIT', 'Edit'), ('PUBLISH', 'Publish'), ('ENABLE', 'Enable'), ('DISABLE', 'Disable'), ('SETTINGS', 'Settings')], max_length=20)),
                ('hash_before', models.CharField(blank=True, max_length=64)),
                ('hash_after', models.CharField(max_length=64)),
                ('actor_kind', models.CharField(max_length=20)),
                ('actor_id', models.CharField(blank=True, max_length=100)),
                ('reason', models.CharField(blank=True, max_length=500)),
                ('created_at', models.DateTimeField()),
            ],
        ),
        # Nothing changes in the database: the foreign key there has always refused this.
        migrations.AlterField(
            model_name='flowversion',
            name='flow',
            field=models.ForeignKey(on_delete=django.db.models.deletion.PROTECT, related_name='versions', to='rule_engine.flow'),
        ),
        # Dropping the foreign key needs a lock on both tables. Give up rather than hold up the
        # flows. The runs come first, like in a cancel, so that the two cannot deadlock. This
        # comes last, so the locks are held for a moment only.
        migrations.RunSQL(
            f"SET LOCAL lock_timeout = '5s'; LOCK TABLE {RUNS}, {EVENTS};", migrations.RunSQL.noop
        ),
        migrations.SeparateDatabaseAndState(
            database_operations=[
                migrations.RunPython(unlink_from_runs, migrations.RunPython.noop),
                migrations.RunSQL(migrations.RunSQL.noop, LINK_TO_RUNS),
            ],
            state_operations=[
                migrations.RemoveIndex(
                    model_name='flowcontrolevent',
                    name='flowcontrol_run_created',
                ),
                migrations.RemoveField(
                    model_name='flowcontrolevent',
                    name='run',
                ),
                migrations.AddField(
                    model_name='flowcontrolevent',
                    name='run_id',
                    field=models.UUIDField(),
                    preserve_default=False,
                ),
                migrations.AddIndex(
                    model_name='flowcontrolevent',
                    index=models.Index(fields=['run_id', 'created_at'], name='flowcontrol_run_created'),
                ),
            ],
        ),
    ]
