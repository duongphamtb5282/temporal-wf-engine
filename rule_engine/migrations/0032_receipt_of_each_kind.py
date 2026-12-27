from django.db import migrations, models

TABLE = "rule_engine_stepreceipt"
OLD = "stepreceipt_run_branch_step_attempt"
NEW = "stepreceipt_run_branch_step_kind_attempt"


def _replace(old, new, columns):
    """At every moment one of the two holds. A failure leaves the old one, and at most an index that
    the next try builds again."""
    return [
        f"DROP INDEX CONCURRENTLY IF EXISTS {new};",
        f"CREATE UNIQUE INDEX CONCURRENTLY {new} ON {TABLE} ({columns});",
        "SET lock_timeout = '5s';",
        f"ALTER TABLE {TABLE} DROP CONSTRAINT {old},"
        f" ADD CONSTRAINT {new} UNIQUE USING INDEX {new};",
        "RESET lock_timeout;",
    ]


class Migration(migrations.Migration):
    """An attempt of a step and an attempt to undo it can both have a receipt.

    Workers of the previous release write only receipts of steps, which get the kind ``FORWARD``
    from the database. So the new constraint holds for them exactly what the old one did.

    The index is built while the flows run, which Postgres does not allow in a transaction."""

    atomic = False

    dependencies = [("rule_engine", "0031_runtime_outage")]

    operations = [
        migrations.RunSQL(
            sql=_replace(OLD, NEW, "run_id, branch_key, step_key, kind, attempt"),
            # Without the column, the receipt of an undo would look like one of the step itself.
            reverse_sql=[
                f"DELETE FROM {TABLE} WHERE kind <> 'FORWARD';",
                *_replace(NEW, OLD, "run_id, branch_key, step_key, attempt"),
            ],
            state_operations=[
                migrations.RemoveConstraint(model_name="stepreceipt", name=OLD),
                migrations.AddConstraint(
                    model_name="stepreceipt",
                    constraint=models.UniqueConstraint(
                        fields=("run", "branch_key", "step_key", "kind", "attempt"), name=NEW
                    ),
                ),
            ],
        ),
    ]
