from django.db import migrations, models


def _index(columns, condition, index):
    drop = f"DROP INDEX CONCURRENTLY IF EXISTS {index.name};"
    return migrations.RunSQL(
        sql=[
            # A build that failed leaves an index that is not valid. Then start again.
            drop,
            f"CREATE INDEX CONCURRENTLY {index.name} ON rule_engine_flowrun ({columns})"
            f" WHERE {condition};",
        ],
        reverse_sql=drop,
        state_operations=[migrations.AddIndex(model_name="flowrun", index=index)],
    )


class Migration(migrations.Migration):
    """Due work of the Postgres runner, without the runs that wait for another runtime.

    The indexes that these take the place of stay for now. Workers of the previous release ask
    without the runtime, so they cannot use the new ones, and would read the whole table every few
    seconds until the rolling deploy ends. The next release can drop them.

    Built while the flows run, which Postgres does not allow in a transaction."""

    atomic = False

    dependencies = [("rule_engine", "0032_receipt_of_each_kind")]

    operations = [
        _index(
            "resume_at ASC NULLS FIRST",
            "runtime = 'postgres'"
            " AND status IN ('PENDING', 'WAITING', 'FORKED', 'COMPENSATING')",
            models.Index(
                models.OrderBy(models.F("resume_at"), nulls_first=True),
                condition=models.Q(
                    ("runtime", "postgres"),
                    ("status__in", ("PENDING", "WAITING", "FORKED", "COMPENSATING")),
                ),
                name="flowrun_postgres_resume",
            ),
        ),
        _index(
            "deadline_at",
            "runtime = 'postgres' AND status IN ('WAITING', 'FORKED')",
            models.Index(
                condition=models.Q(("runtime", "postgres"), ("status__in", ("WAITING", "FORKED"))),
                fields=["deadline_at"],
                name="flowrun_postgres_deadline",
            ),
        ),
        _index(
            "heartbeat_at",
            "resume_at IS NULL AND runtime = 'postgres' AND status IN ('RUNNING', 'COMPENSATING')",
            models.Index(
                condition=models.Q(
                    ("resume_at__isnull", True),
                    ("runtime", "postgres"),
                    ("status__in", ("RUNNING", "COMPENSATING")),
                ),
                fields=["heartbeat_at"],
                name="flowrun_postgres_heartbeat",
            ),
        ),
    ]
