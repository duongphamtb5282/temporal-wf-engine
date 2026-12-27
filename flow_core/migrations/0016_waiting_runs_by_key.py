from django.db import migrations, models


class Migration(migrations.Migration):
    """Built while the flows run, which Postgres does not allow in a transaction."""

    atomic = False

    dependencies = [
        ('rule_engine', '0015_runs_wait_for_a_key'),
    ]

    operations = [
        migrations.SeparateDatabaseAndState(
            database_operations=[
                # A build that failed leaves an index that is not valid. Then start again.
                migrations.RunSQL(
                    "DROP INDEX CONCURRENTLY IF EXISTS flowrun_key_waiting;",
                    migrations.RunSQL.noop,
                ),
                migrations.RunSQL(
                    "CREATE INDEX CONCURRENTLY flowrun_key_waiting ON rule_engine_flowrun "
                    "(flow_id, correlation_key, key_position) WHERE key_state = 'WAITING';",
                    "DROP INDEX CONCURRENTLY IF EXISTS flowrun_key_waiting;",
                ),
            ],
            state_operations=[
                migrations.AddIndex(
                    model_name='flowrun',
                    index=models.Index(
                        condition=models.Q(('key_state', 'WAITING')),
                        fields=['flow', 'correlation_key', 'key_position'],
                        name='flowrun_key_waiting',
                    ),
                ),
            ],
        ),
    ]
