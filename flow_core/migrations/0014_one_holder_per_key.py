from django.db import migrations, models


class Migration(migrations.Migration):
    """Built while the flows run, which Postgres does not allow in a transaction."""

    atomic = False

    dependencies = [
        ('rule_engine', '0013_key_state'),
    ]

    operations = [
        migrations.SeparateDatabaseAndState(
            database_operations=[
                # A build that failed leaves an index that is not valid. Then start again.
                migrations.RunSQL(
                    "DROP INDEX CONCURRENTLY IF EXISTS flowrun_key_holder;",
                    migrations.RunSQL.noop,
                ),
                migrations.RunSQL(
                    "CREATE UNIQUE INDEX CONCURRENTLY flowrun_key_holder ON rule_engine_flowrun "
                    "(flow_id, correlation_key) WHERE key_state = 'HOLDING';",
                    "DROP INDEX CONCURRENTLY IF EXISTS flowrun_key_holder;",
                ),
            ],
            state_operations=[
                migrations.AddConstraint(
                    model_name='flowrun',
                    constraint=models.UniqueConstraint(
                        condition=models.Q(('key_state', 'HOLDING')),
                        fields=('flow', 'correlation_key'),
                        name='flowrun_key_holder',
                    ),
                ),
            ],
        ),
    ]
