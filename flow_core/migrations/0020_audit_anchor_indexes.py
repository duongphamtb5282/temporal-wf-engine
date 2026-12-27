from django.db import migrations, models, transaction

AUDIT = "rule_engine_flowaudit"
AUDIT_INDEX = "flowaudit_transaction"
# Partitions without their part of the index
MISSING = f"""
SELECT c.relname FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid
WHERE i.inhparent = '{AUDIT}'::regclass AND NOT EXISTS (
    SELECT 1 FROM pg_index x JOIN pg_inherits p ON p.inhrelid = x.indexrelid
    WHERE x.indrelid = c.oid AND p.inhparent = '{AUDIT_INDEX}'::regclass)
ORDER BY c.relname
"""


def index_the_partitions(apps, schema_editor):
    """Postgres cannot build an index on a partitioned table while it is used, but it can on each
    partition. The index of the table counts as soon as all partitions have theirs. After a
    failure this goes on where it stopped."""
    connection = schema_editor.connection
    with connection.cursor() as cursor:
        with transaction.atomic(using=connection.alias):
            cursor.execute("SET LOCAL lock_timeout = '5s'")
            cursor.execute(
                f"CREATE INDEX IF NOT EXISTS {AUDIT_INDEX} ON ONLY {AUDIT} (transaction_id)"
            )
        cursor.execute(MISSING)
        for (partition,) in cursor.fetchall():
            index = f"{partition}_transaction"
            cursor.execute(f"DROP INDEX CONCURRENTLY IF EXISTS {index}")
            cursor.execute(f"CREATE INDEX CONCURRENTLY {index} ON {partition} (transaction_id)")
            cursor.execute(f"ALTER INDEX {AUDIT_INDEX} ATTACH PARTITION {index}")


def drop_the_index(apps, schema_editor):
    """This one cannot be done while the table is used. It takes a moment."""
    with transaction.atomic(using=schema_editor.connection.alias):
        schema_editor.execute("SET LOCAL lock_timeout = '5s'")
        schema_editor.execute(f"DROP INDEX IF EXISTS {AUDIT_INDEX}")


def _index(model, table, name, fields):
    drop = f"DROP INDEX CONCURRENTLY IF EXISTS {name};"
    return migrations.SeparateDatabaseAndState(
        database_operations=[
            # A build that failed leaves an index that is not valid. Then start again.
            migrations.RunSQL(drop, migrations.RunSQL.noop),
            migrations.RunSQL(
                f"CREATE INDEX CONCURRENTLY {name} ON {table} ({', '.join(fields)});", drop
            ),
        ],
        state_operations=[
            migrations.AddIndex(model_name=model, index=models.Index(fields=fields, name=name)),
        ],
    )


class Migration(migrations.Migration):
    """Built while the flows run, which Postgres does not allow in a transaction."""

    atomic = False

    dependencies = [
        ('rule_engine', '0019_audit_anchors'),
    ]

    operations = [
        _index(
            'flowcontrolevent', 'rule_engine_flowcontrolevent',
            'flowcontrol_transaction', ['transaction_id'],
        ),
        _index(
            'flowchangeevent', 'rule_engine_flowchangeevent',
            'flowchange_transaction', ['transaction_id'],
        ),
        _index(
            'flowchangeevent', 'rule_engine_flowchangeevent',
            'flowchange_scope_flow', ['scope', 'flow_slug', 'id'],
        ),
        migrations.SeparateDatabaseAndState(
            database_operations=[migrations.RunPython(index_the_partitions, drop_the_index)],
            state_operations=[
                migrations.AddIndex(
                    model_name='flowaudit',
                    index=models.Index(fields=['transaction_id'], name=AUDIT_INDEX),
                ),
            ],
        ),
    ]
